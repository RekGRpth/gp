/* -------------------------------------------------------------------------
 *
 * motion.c
 *		Rows of a query from every segment of the cluster
 *
 * A query that joins tables of different colocation groups needs the rows
 * of some of them to move, so that every row meets its partners on one
 * segment.  The movement goes the pull way: every segment, as it runs the
 * query, asks every segment — itself among them — for rows.  A fragment is
 * sent as a serialized PlannedStmt, never as SQL text, and the answer is a
 * stream of binary tuples.  An inner join
 * either asks for the rows that the hash of the join key places on it, however
 * many tables move, or broadcasts a whole table when there is no such key.  An
 * outer join of two tables broadcasts a whole side instead, keeping rows with
 * null keys and rows without a partner.
 *
 * An aggregate whose grouping columns do not cover the distribution key moves
 * its rows the same way, but hashes those grouping columns: every group lands
 * on one segment, which computes the whole aggregate.  An INSERT ... SELECT
 * hashes its source rows by the distribution key of the target table, so
 * every segment inserts only the rows that belong to it.
 *
 * The coordinator leaves gp.peer_query in the query as the description of
 * the rows to move.  Its planner hook replaces that function by GpMotion,
 * a CustomScan with the same serialized fragment and answer columns.  The
 * function remains as a wrapper for compatibility, but a fragment contains
 * the motion node itself rather than a FunctionScan.
 *
 * The addresses of the segments are not kept here: they are asked of the
 * coordinator at every call, so a cluster that changed stays correct.  The
 * segment the rows are for is told to the others by a setting of the
 * connection, for the query itself is one for all of them.  Every segment
 * answers as the user that runs the query, in a READ ONLY transaction that
 * imports the snapshot exported for this statement on that segment.  The lock
 * of the distributed snapshot, held by the coordinator from before the exports
 * to after the last row, keeps all segments on one state of the cluster.
 *
 * Copyright (c) 2026, Georgy Shelkovy
 * Licensed under the PostgreSQL License, see LICENSE
 *
 * IDENTIFICATION
 *		contrib/gp/motion.c
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"

#include <fcntl.h>
#include <math.h>
#include <signal.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "catalog/pg_type_d.h"
#include "access/htup_details.h"
#include "executor/executor.h"
#include "executor/tstoreReceiver.h"
#include "fmgr.h"
#include "funcapi.h"
#include "libpq-fe.h"
#include "libpq/libpq-be-fe-helpers.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/pathnodes.h"
#include "nodes/supportnodes.h"
#include "nodes/value.h"
#include "optimizer/cost.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "optimizer/restrictinfo.h"
#include "access/table.h"
#include "parser/parse_func.h"
#include "storage/fd.h"
#include "storage/lmgr.h"
#include "utils/builtins.h"
#include "utils/injection_point.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"
#include "utils/wait_event.h"

#include "gp.h"

/* The cost of the trip to the segments, before the first row */
#define GP_MOTION_STARTUP_COST 100.0

/* A row from the segments costs more than one of a table */
#define GP_MOTION_ROW_COST_FACTOR 10.0

/* The wait event of the connections of the motion */
static uint32 gp_motion_wait_event = 0;
static set_rel_pathlist_hook_type prev_set_rel_pathlist = NULL;

typedef struct GpMotionState
{
	CustomScanState css;
	char	   *serialized;
	Tuplestorestate *store;		/* all rows, once read */
} GpMotionState;

static Node *gp_motion_create_state(CustomScan *cscan);
static Plan *gp_motion_plan(PlannerInfo *root, RelOptInfo *rel,
							CustomPath *best_path, List *tlist,
							List *clauses, List *custom_plans);

static const CustomScanMethods gp_motion_plan_methods = {
	.CustomName = "GpMotion",
	.CreateCustomScanState = gp_motion_create_state,
};

static uint32
gp_motion_event(void)
{
	if (gp_motion_wait_event == 0)
		gp_motion_wait_event = WaitEventExtensionNew("GpMotion");
	return gp_motion_wait_event;
}

/*
 * Read the fragment of every peer in a session of its own: the call of
 * gp.fragment_exec carries the same serialized plan the workers answered,
 * and the peer executes it in an ordinary session, which the snapshots of
 * the statement were attached to.  A failure of one peer cancels what the
 * others still run and fails the pull
 */
static void
gp_motion_fetch_libpq(Tuplestorestate *store, TupleDesc tupdesc,
					  const char *serialized, GpSnapshots *snapshots,
					  GpSegment *wanted, int nsegments,
					  const char *db, const char *user)
{
	const char *keywords[6 + GP_NET_OPTIONS + 1] = {"host", "port", "dbname",
	"user", "application_name", "client_encoding"};
	FmgrInfo   *recvfns;
	Oid		   *ioparam;
	PGconn	  **conns;
	bool	   *local;
	bool	   *read;
	bool	   *fired;
	char	   *setup = NULL;
	char		port[12];
	int			requester;
	int			nread;
	StringInfoData sql;
	MemoryContext rowcxt;
	TupleTableSlot *loadslot;
	PGresult   *res;
	bool		done = false;
	int			natts = tupdesc->natts;

	if (nsegments == 0)
		ereport(ERROR,
				errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				errmsg("the cluster has no segments"));

	/*
	 * The columns of the answer, as the peer's parser needs them for a
	 * function that returns record
	 */
	initStringInfo(&sql);
	appendStringInfoString(&sql,
						   "SELECT * FROM gp.fragment_exec($1) AS f(");
	for (int i = 0; i < natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);

		appendStringInfo(&sql, "%s%s %s", i > 0 ? ", " : "",
						 gp_fragment_col_name(tupdesc, i),
						 format_type_extended(att->atttypid, att->atttypmod,
											  FORMAT_TYPE_TYPEMOD_GIVEN |
											  FORMAT_TYPE_ALLOW_INVALID));
	}
	appendStringInfoString(&sql, ")");

	recvfns = palloc0_array(FmgrInfo, natts);
	ioparam = palloc_array(Oid, natts);
	for (int i = 0; i < natts; i++)
	{
		Oid			recvfn;

		if (TupleDescAttr(tupdesc, i)->attisdropped)
			continue;
		getTypeBinaryInputInfo(TupleDescAttr(tupdesc, i)->atttypid,
							   &recvfn, &ioparam[i]);
		fmgr_info(recvfn, &recvfns[i]);
	}

	conns = palloc0_array(PGconn *, nsegments);
	local = palloc0_array(bool, nsegments);
	/*
	 * A session opens with who the rows are for: the filter of a
	 * redistribution reads the setting, the way the workers of the
	 * interconnect read it from their request.  The snapshots of the
	 * statement ride in the same transaction
	 */
	/*
	 * The fragments of one statement are read-only, the way the dispatched
	 * queries are: an immutable function that hides a write must not write
	 */
	/*
	 * A session that runs the fragment of another segment relays its own
	 * pulls for that segment: the setting carries the asker, so the filters
	 * that rode into the plans of the pull read the asker on the sources,
	 * not the relaying segment.  A session of its own computation keeps its
	 * own number, and so does one whose setting says no segment: the number
	 * of the coordinator, the default of the setting, stands for no asker
	 * among the segments
	 */
	{
		const char *setting = GetConfigOption("gp.requester_segment", true,
											  false);

		requester = setting != NULL ? atoi(setting) : 0;
	}
	requester = requester > 0 && requester != gp_segment_id ?
		requester : gp_segment_id;
	if (snapshots != NULL)
		setup = psprintf("BEGIN READ ONLY; SET gp.requester_segment = %d; %s",
						 requester,
						 psprintf("SELECT gp.attach_statement_snapshots('%s')",
								  gp_snapshots_serialize(snapshots)));
	else
		setup = psprintf("SET default_transaction_read_only = on; "
						 "SET gp.requester_segment = %d", requester);

	PG_TRY();
	{
		for (int i = 0; i < nsegments; i++)
		{
			const char *values[6 + GP_NET_OPTIONS];

			snprintf(port, sizeof(port), "%d", wanted[i].port);
			values[0] = wanted[i].host;
			values[1] = port;
			values[2] = db;
			values[3] = user;
			values[4] = "gp motion";
			values[5] = GetDatabaseEncodingName();
			keywords[gp_net_options(keywords, values, 6)] = NULL;
			conns[i] = libpqsrv_connect_params(keywords, values, true,
											   gp_motion_event());
			if (PQstatus(conns[i]) != CONNECTION_OK)
			{
				char	   *err = pchomp(PQerrorMessage(conns[i]));

				ereport(ERROR,
						errcode(ERRCODE_CONNECTION_FAILURE),
						errmsg("could not connect to segment %d at %s:%d",
							   wanted[i].segment_id, wanted[i].host,
							   wanted[i].port),
						errdetail("%s", err));
			}
			{
				local[i] = snapshots != NULL;
				if (!PQsendQuery(conns[i], setup))
					ereport(ERROR,
							errcode(ERRCODE_CONNECTION_FAILURE),
							errmsg("lost the connection to segment %d at %s:%d",
								   wanted[i].segment_id, wanted[i].host,
								   wanted[i].port),
							errdetail_internal("%s",
											   pchomp(PQerrorMessage(conns[i]))));
				while ((res = libpqsrv_get_result(conns[i],
												  gp_motion_event())) != NULL)
				{
					if (PQresultStatus(res) != PGRES_COMMAND_OK &&
						PQresultStatus(res) != PGRES_TUPLES_OK)
						ereport(ERROR,
								errcode(ERRCODE_CONNECTION_FAILURE),
								errmsg("could not set the session of segment %d up",
									   wanted[i].segment_id),
								errdetail_internal("%s",
												   pchomp(PQresultErrorMessage(res))));
					PQclear(res);
				}
			}
			if (!PQsendQueryParams(conns[i], sql.data, 1,
								   NULL, &serialized, NULL, NULL, 1) ||
				!PQsetSingleRowMode(conns[i]))
				ereport(ERROR,
						errcode(ERRCODE_CONNECTION_FAILURE),
						errmsg("lost the connection to segment %d at %s:%d",
							   wanted[i].segment_id, wanted[i].host,
							   wanted[i].port),
						errdetail_internal("%s",
										   pchomp(PQerrorMessage(conns[i]))));
		}

		rowcxt = AllocSetContextCreate(CurrentMemoryContext, "motion row",
									   ALLOCSET_DEFAULT_SIZES);
		loadslot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsVirtual);
		read = palloc0_array(bool, nsegments);
		fired = palloc0_array(bool, nsegments);
		nread = 0;
		while (nread < nsegments)
		{
			/*
			 * The rows of the peers, whichever connection has one ready: the
			 * pulls of the peers keep streaming all the same, the way the
			 * dispatch reads the segments, so no peer stalls on a socket
			 * full of rows while the pull reads another
			 */
			for (int i = 0; i < nsegments; i++)
			{
				MemoryContext oldcontext;

				if (read[i])
					continue;
				while (!PQisBusy(conns[i]))
				{
					CHECK_FOR_INTERRUPTS();
					res = PQgetResult(conns[i]);
					if (res == NULL)
					{
						/* All results of the peer are read */
						if (PQstatus(conns[i]) == CONNECTION_BAD)
							ereport(ERROR,
									errcode(ERRCODE_CONNECTION_FAILURE),
									errmsg("lost the connection to segment %d at %s:%d",
										   wanted[i].segment_id, wanted[i].host,
										   wanted[i].port),
									errdetail_internal("%s",
													   pchomp(PQerrorMessage(conns[i]))));
						read[i] = true;
						nread++;
						break;
					}
					if (PQresultStatus(res) == PGRES_TUPLES_OK)
					{
						PQclear(res);
						continue;
					}
					if (PQresultStatus(res) != PGRES_SINGLE_TUPLE)
						ereport(ERROR,
								errcode(ERRCODE_CONNECTION_FAILURE),
								errmsg("segment %d returned an error",
									   wanted[i].segment_id),
								errdetail_internal("%s",
												   pchomp(PQresultErrorMessage(res))));
					ExecClearTuple(loadslot);
					oldcontext = MemoryContextSwitchTo(rowcxt);
					for (int a = 0; a < natts; a++)
					{
						StringInfoData buf;

						loadslot->tts_isnull[a] = true;
						loadslot->tts_values[a] = (Datum) 0;
						if (PQgetisnull(res, 0, a))
							continue;

						/* libpq ends every value with a zero byte, as the receive functions expect */
						buf.data = PQgetvalue(res, 0, a);
						buf.len = PQgetlength(res, 0, a);
						buf.maxlen = buf.len + 1;
						buf.cursor = 0;
						loadslot->tts_values[a] = ReceiveFunctionCall(&recvfns[a],
																	 &buf,
																	 ioparam[a],
																	 TupleDescAttr(tupdesc, a)->atttypmod);
						loadslot->tts_isnull[a] = false;
					}
					ExecStoreVirtualTuple(loadslot);
					tuplestore_puttupleslot(store, loadslot);
					MemoryContextSwitchTo(oldcontext);
					MemoryContextReset(rowcxt);
					PQclear(res);
				}
			}

			if (nread < nsegments)
			{
				gp_connections_wait(wanted, conns, read, fired, nsegments,
									gp_motion_event());

				/*
				 * The peers the wait read hold their results in libpq now:
				 * fetch them at once, for the wait holds nothing more until
				 * one of the peers streams again
				 */
				for (int i = 0; i < nsegments; i++)
				{
					MemoryContext oldcontext;

					if (!fired[i] || read[i])
						continue;
					while (!PQisBusy(conns[i]))
					{
						CHECK_FOR_INTERRUPTS();
						res = PQgetResult(conns[i]);
						if (res == NULL)
						{
							/* All results of the peer are read */
							if (PQstatus(conns[i]) == CONNECTION_BAD)
								ereport(ERROR,
										errcode(ERRCODE_CONNECTION_FAILURE),
										errmsg("lost the connection to segment %d at %s:%d",
											   wanted[i].segment_id, wanted[i].host,
											   wanted[i].port),
										errdetail_internal("%s",
														   pchomp(PQerrorMessage(conns[i]))));
							read[i] = true;
							nread++;
							break;
						}
						if (PQresultStatus(res) == PGRES_TUPLES_OK)
						{
							PQclear(res);
							continue;
						}
						if (PQresultStatus(res) != PGRES_SINGLE_TUPLE)
							ereport(ERROR,
									errcode(ERRCODE_CONNECTION_FAILURE),
									errmsg("segment %d returned an error",
										   wanted[i].segment_id),
									errdetail_internal("%s",
													   pchomp(PQresultErrorMessage(res))));
						ExecClearTuple(loadslot);
						oldcontext = MemoryContextSwitchTo(rowcxt);
						for (int a = 0; a < natts; a++)
						{
							StringInfoData buf;

							loadslot->tts_isnull[a] = true;
							loadslot->tts_values[a] = (Datum) 0;
							if (PQgetisnull(res, 0, a))
								continue;

							/* libpq ends every value with a zero byte, as the receive functions expect */
							buf.data = PQgetvalue(res, 0, a);
							buf.len = PQgetlength(res, 0, a);
							buf.maxlen = buf.len + 1;
							buf.cursor = 0;
							loadslot->tts_values[a] = ReceiveFunctionCall(&recvfns[a],
																		 &buf,
																		 ioparam[a],
																		 TupleDescAttr(tupdesc, a)->atttypmod);
							loadslot->tts_isnull[a] = false;
						}
						ExecStoreVirtualTuple(loadslot);
						tuplestore_puttupleslot(store, loadslot);
						MemoryContextSwitchTo(oldcontext);
						MemoryContextReset(rowcxt);
						PQclear(res);
					}
				}
			}
		}
		ExecDropSingleTupleTableSlot(loadslot);
		MemoryContextDelete(rowcxt);
		done = true;
	}
	PG_FINALLY();
	{
		for (int i = 0; i < nsegments; i++)
		{
			PGconn	   *conn = conns[i];

			if (conn == NULL)
				continue;
			/*
			 * The peer keeps its fragment query busy and reads no socket:
			 * a connection closed under it goes unnoticed, and the peer
			 * answers the heavy fragment to nobody for the minutes it
			 * takes.  Cancel the query of the peer first, the way the
			 * query of the dispatch ends.  The cancel of libpq reports no
			 * error of its own
			 */
			if (!done)
				(void) libpqsrv_cancel(conn,
									   TimestampTzPlusSeconds(GetCurrentTimestamp(),
															  GP_CANCEL_TIMEOUT));
			if (local[i])
			{
				if (PQsendQuery(conn, "COMMIT"))
					while ((res = libpqsrv_get_result(conn,
													  gp_motion_event())) != NULL)
						PQclear(res);
			}
			libpqsrv_disconnect(conn);
			conns[i] = NULL;
		}
	}
	PG_END_TRY();
}

/*
 * The spool of the answers of the definitions.  A definition without the
 * columns its rows move by answers the same rows to every reader of one
 * statement: the fragment carries the key of its answer — the identity of
 * the statement and the canonical SQL of the definition — and the first
 * execution of the definition on a segment spools its answer in a file
 * under the data directory, which the later executions of one definition
 * of one statement read instead of computing.  The files are plain POSIX
 * files: the layer of the virtual file descriptors shares its numbers
 * with the spill files of the tuplestores, whose lifecycles do not
 * coincide with the ones of the spool.
 */

#define GP_DEF_SPOOL_MAGIC "GPD2"
#define GP_DEF_SPOOL_MAXTUP (1 << 28)	/* a row of an answer is never this big */
#define GP_DEF_SPOOL_PEER ""			/* the answer of one segment */
#define GP_DEF_SPOOL_PULL ".pull"		/* the answer a puller gathered from
										 * every segment */
#define GP_DEF_SPOOL_TTL 600	/* an answer lives past its statement this
								 * long */
#define GP_DEF_SPOOL_MAX_BYTES (32UL << 20) /* an answer over this is not
											 * worth spooling */
#define GP_DEF_SPOOL_WAIT_MS 15000	/* how long a reader waits for the writer
									 * of an answer */
#define GP_DEF_SPOOL_BUFSZ 65536

typedef struct GpSpoolRead
{
	int			fd;
	char	   *buf;
	Size		len;
	Size		pos;
	bool		eof;
	bool		error;
}			GpSpoolRead;

static void gp_def_spool_ensure(void);
static bool gp_def_spool_read(Tuplestorestate *store, TupleDesc tupdesc,
							  const char *key, const char *suffix);
static bool gp_def_spool_claim(const char *key, const char *suffix);
static bool gp_def_spool_wait_read(Tuplestorestate *store, TupleDesc tupdesc,
								   const char *key, const char *suffix);
static bool gp_def_spool_write(Tuplestorestate *store, TupleDesc tupdesc,
							   const char *key, const char *suffix);
static void gp_def_spool_release(const char *key, const char *suffix);

/* Ask every segment, this one included, for the rows of the fragment */
static void
gp_motion_fetch_run(Tuplestorestate *store, TupleDesc tupdesc,
					const char *serialized, const char *db)
{
	const char *coord_keywords[3 + GP_NET_OPTIONS + 1] = {"dbname", "dbname",
	"application_name"};
	const char *coord_values[3 + GP_NET_OPTIONS];
	GpSnapshots *snapshots = gp_fragment_snapshots();
	PGconn	   *conn;
	PGresult   *segments;

	/* The addresses of the segments of the cluster, asked of the
	 * coordinator */
	coord_values[0] = gp_coordinator_conninfo();
	coord_values[0] = gp_coordinator_conninfo();
	coord_values[1] = gp_database;
	coord_values[2] = "gp motion";
	coord_keywords[gp_net_options(coord_keywords, coord_values, 3)] = NULL;
	conn = libpqsrv_connect_params(coord_keywords, coord_values, true,
								   gp_motion_event());
	if (PQstatus(conn) != CONNECTION_OK)
	{
		char	   *err = pchomp(PQerrorMessage(conn));

		libpqsrv_disconnect(conn);
		ereport(ERROR,
				errcode(ERRCODE_CONNECTION_FAILURE),
				errmsg("could not ask the coordinator for the segments"),
				errdetail("%s", err));
	}
	/*
	 * The registry is the only address of a broker: there is no rule to
	 * fall back to.  A segment registers itself a moment before its broker
	 * reports its port, so that moment is waited out the way an
	 * unreachable broker is, not failed at once
	 */
	segments = NULL;
	for (int attempt = 0;; attempt++)
	{
		bool		reported = true;

		if (segments != NULL)
			PQclear(segments);
		segments = libpqsrv_exec_params(conn,
										"SELECT segment_id, host, port FROM gp.cluster_segments()",
										0, NULL, NULL, NULL, NULL, 0,
										gp_motion_event());
		if (PQresultStatus(segments) != PGRES_TUPLES_OK)
		{
			char	   *err = pchomp(PQresultErrorMessage(segments));

			PQclear(segments);
			libpqsrv_disconnect(conn);
			ereport(ERROR,
					errcode(ERRCODE_CONNECTION_FAILURE),
					errmsg("could not read the segments of the cluster"),
					errdetail("%s", err));
		}

		if (reported || attempt >= 59)
			break;
		CHECK_FOR_INTERRUPTS();
		pg_usleep(100000);
	}

	/* Tests stop a parent before its children share the statement snapshots */
	if (snapshots != NULL)
		INJECTION_POINT("gp-interconnect-parent", NULL);

	{
		int			nsegments = PQntuples(segments);
		GpSegment  *wanted = palloc0_array(GpSegment, nsegments);

		for (int i = 0; i < nsegments; i++)
		{
			wanted[i].segment_id = atoi(PQgetvalue(segments, i, 0));
			strlcpy(wanted[i].host, PQgetvalue(segments, i, 1),
					sizeof(wanted[i].host));
			wanted[i].port = atoi(PQgetvalue(segments, i, 2));

		}
		gp_motion_fetch_libpq(store, tupdesc, serialized, snapshots,
							  wanted, nsegments, db,
							  GetUserNameFromId(GetUserId(), false));
	}

	PQclear(segments);
	libpqsrv_disconnect(conn);
}

/*
 * Ask every segment, this one included, for the rows of the fragment.
 * A fragment that carries the key of a spooled definition answers the
 * same rows to every puller of one statement: the first puller of one
 * definition on a segment pulls the rows of every peer and spools them
 * under the key, and the later pullers of one definition read the file
 * instead of pulling half a million rows over the wire again
 */
static void
gp_motion_fetch(Tuplestorestate *store, TupleDesc tupdesc,
				const char *serialized)
{
	char		key[17] = "";
	bool		claimed = false;
	char	   *db;

	if (gp_def_spool && strlen(serialized) > 23 &&
		strncmp(serialized, "gpdef:", 6) == 0 && serialized[22] == ':' &&
		strspn(serialized + 6, "0123456789abcdef") == 16)
		strlcpy(key, serialized + 6, sizeof(key));

	if (gp_def_spool && key[0] != '\0')
	{
		gp_def_spool_ensure();
		if (gp_def_spool_read(store, tupdesc, key, GP_DEF_SPOOL_PULL))
			return;
		claimed = gp_def_spool_claim(key, GP_DEF_SPOOL_PULL);
		if (!claimed && gp_def_spool_wait_read(store, tupdesc, key,
											   GP_DEF_SPOOL_PULL))
			return;
	}

	db = get_database_name(MyDatabaseId);
	PG_TRY();
	{
		gp_motion_fetch_run(store, tupdesc, serialized, db);
		if (claimed)
			(void) gp_def_spool_write(store, tupdesc, key, GP_DEF_SPOOL_PULL);
	}
	PG_FINALLY();
	{
		if (claimed)
			gp_def_spool_release(key, GP_DEF_SPOOL_PULL);
	}
	PG_END_TRY();
	pfree(db);
}

static TupleTableSlot *
gp_motion_next(ScanState *ss)
{
	GpMotionState *state = (GpMotionState *) ss;
	TupleTableSlot *slot = ss->ss_ScanTupleSlot;

	if (state->store == NULL)
	{
		MemoryContext oldcontext;

		if (gp_role != GP_ROLE_SEGMENT)
			ereport(ERROR,
					errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					errmsg("GpMotion runs on a segment only"));

		oldcontext = MemoryContextSwitchTo(ss->ps.state->es_query_cxt);
		state->store = tuplestore_begin_heap(true, false, work_mem);
		gp_motion_fetch(state->store, ss->ss_ScanTupleSlot->tts_tupleDescriptor,
						state->serialized);
		MemoryContextSwitchTo(oldcontext);
	}

	/* At the end the slot is empty, which is what ExecScan() looks for */
	(void) tuplestore_gettupleslot(state->store, true, false, slot);
	return slot;
}

static bool
gp_motion_recheck(ScanState *ss, TupleTableSlot *slot)
{
	return true;
}

static TupleTableSlot *
gp_motion_exec(CustomScanState *node)
{
	return ExecScan(&node->ss, gp_motion_next, gp_motion_recheck);
}

static void
gp_motion_begin(CustomScanState *node, EState *estate, int eflags)
{
	GpMotionState *state = (GpMotionState *) node;
	CustomScan *cscan = (CustomScan *) node->ss.ps.plan;

	state->serialized = strVal(linitial(cscan->custom_private));
}

static void
gp_motion_end(CustomScanState *node)
{
	GpMotionState *state = (GpMotionState *) node;

	if (state->store != NULL)
		tuplestore_end(state->store);
	state->store = NULL;
}

/* The rows are all here, so a rescan reads them again from the store */
static void
gp_motion_rescan(CustomScanState *node)
{
	GpMotionState *state = (GpMotionState *) node;

	if (state->store != NULL)
		tuplestore_rescan(state->store);
	ExecScanReScan(&node->ss);
}

static const CustomExecMethods gp_motion_exec_methods = {
	.CustomName = "GpMotion",
	.BeginCustomScan = gp_motion_begin,
	.ExecCustomScan = gp_motion_exec,
	.EndCustomScan = gp_motion_end,
	.ReScanCustomScan = gp_motion_rescan,
};

static Node *
gp_motion_create_state(CustomScan *cscan)
{
	GpMotionState *state = (GpMotionState *) newNode(sizeof(GpMotionState),
													 T_CustomScanState);

	state->css.flags = cscan->flags;
	state->css.methods = &gp_motion_exec_methods;
	/* A tuplestore hands out minimal tuples */
	state->css.slotOps = &TTSOpsMinimalTuple;
	return (Node *) state;
}

/* Make the plan of the path; setrefs maps its answer onto INDEX_VAR */
static Plan *
gp_motion_plan(PlannerInfo *root, RelOptInfo *rel, CustomPath *best_path,
			   List *tlist, List *clauses, List *custom_plans)
{
	CustomScan *cscan = makeNode(CustomScan);
	RangeTblEntry *rte = root->simple_rte_array[rel->relid];
	List	   *scan_tlist = NIL;

	/* The source returns every column of the table, not only the columns
	 * that the plan above this one needs */
	if (rte->rtekind == RTE_RELATION)
	{
		Relation	relation = table_open(rte->relid, AccessShareLock);
		TupleDesc	tupdesc = RelationGetDescr(relation);

		for (int i = 0; i < tupdesc->natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, i);
			Var		   *var = makeVar(rel->relid, i + 1,
									 att->atttypid, att->atttypmod,
									 att->attcollation, 0);

			scan_tlist = lappend(scan_tlist,
								 makeTargetEntry((Expr *) var, i + 1,
												 pstrdup(NameStr(att->attname)),
												 false));
		}
		table_close(relation, AccessShareLock);
	}
	else
	{
		RangeTblFunction *rtf = linitial(rte->functions);

		for (int i = 0; i < rtf->funccolcount; i++)
		{
			Var		   *var = makeVar(rel->relid, i + 1,
									 list_nth_oid(rtf->funccoltypes, i),
									 list_nth_int(rtf->funccoltypmods, i),
									 list_nth_oid(rtf->funccolcollations, i), 0);
			const char *name = strVal(list_nth(rtf->funccolnames, i));

			scan_tlist = lappend(scan_tlist,
								 makeTargetEntry((Expr *) var, i + 1,
												 pstrdup(name), false));
		}
	}

	cscan->scan.plan.targetlist = tlist;
	cscan->scan.plan.qual = extract_actual_clauses(clauses, false);
	cscan->scan.scanrelid = 0;
	cscan->flags = best_path->flags;
	cscan->custom_scan_tlist = scan_tlist;
	cscan->custom_private = best_path->custom_private;
	cscan->methods = &gp_motion_plan_methods;
	return &cscan->scan.plan;
}

static const CustomPathMethods gp_motion_path_methods = {
	.CustomName = "GpMotion",
	.PlanCustomPath = gp_motion_plan,
};

/* The serialized argument of the planner's gp.peer_query marker */
static char *
gp_motion_serialized(RangeTblEntry *rte)
{
	RangeTblFunction *rtf;
	FuncExpr   *func;
	Const	   *arg;
	Oid			argtype = TEXTOID;
	Oid			peer_query_oid;

	if (rte->rtekind != RTE_FUNCTION || rte->funcordinality ||
		list_length(rte->functions) != 1)
		return NULL;
	rtf = linitial(rte->functions);
	if (!IsA(rtf->funcexpr, FuncExpr))
		return NULL;
	func = (FuncExpr *) rtf->funcexpr;
	peer_query_oid = LookupFuncName(list_make2(makeString("gp"),
											 makeString("peer_query")),
									1, &argtype, true);
	if (!OidIsValid(peer_query_oid) || func->funcid != peer_query_oid ||
		list_length(func->args) != 1)
		return NULL;
	arg = (Const *) linitial(func->args);
	if (!IsA(arg, Const) || arg->consttype != TEXTOID || arg->constisnull)
		return NULL;
	return TextDatumGetCString(arg->constvalue);
}

/*
 * The marker of a motion over a real table of the query: the planner
 * reads the fragment and the estimate from the call and answers the
 * table with the pull of the motion, so the function never runs
 */
PG_FUNCTION_INFO_V1(gp_motion_scan);

Datum
gp_motion_scan(PG_FUNCTION_ARGS)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("gp.motion_scan runs in the planner only")));
	PG_RETURN_BOOL(false);
}

/*
 * The markers of the motions among the restrictions of a table of the
 * query: the column of a marker binds it to the table, the text is the
 * serialized fragment of the motion, and the number is the estimate of
 * its rows.  Every marker of the table goes away — it is no filter of
 * the rows — and the fragment of the first comes back
 */
static char *
gp_motion_marked(RelOptInfo *rel, int *estimate)
{
	Oid			argtypes[3] = {ANYELEMENTOID, TEXTOID, INT4OID};
	Oid			motion_scan_oid;
	char	   *serialized = NULL;
	List	   *kept = NIL;
	ListCell   *lc;

	motion_scan_oid = LookupFuncName(list_make2(makeString("gp"),
												makeString("motion_scan")),
									 3, argtypes, true);
	if (!OidIsValid(motion_scan_oid))
		return NULL;
	foreach(lc, rel->baserestrictinfo)
	{
		RestrictInfo *rinfo = lfirst(lc);
		FuncExpr   *func;
		Const	   *arg;
		Const	   *est;

		if (!IsA(rinfo->clause, FuncExpr) ||
			((FuncExpr *) rinfo->clause)->funcid != motion_scan_oid ||
			list_length(((FuncExpr *) rinfo->clause)->args) != 3)
		{
			kept = lappend(kept, rinfo);
			continue;
		}
		func = (FuncExpr *) rinfo->clause;
		arg = (Const *) lsecond(func->args);
		est = (Const *) lthird(func->args);
		if (!IsA(arg, Const) || arg->consttype != TEXTOID || arg->constisnull ||
			!IsA(est, Const) || est->consttype != INT4OID || est->constisnull)
		{
			kept = lappend(kept, rinfo);
			continue;
		}
		if (serialized == NULL)
		{
			serialized = TextDatumGetCString(arg->constvalue);
			*estimate = DatumGetInt32(est->constvalue);
		}
	}
	if (serialized != NULL)
		rel->baserestrictinfo = kept;
	return serialized;
}

/* Replace the function marker by a real motion path in a fragment */
static void
gp_motion_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, Index rti,
						   RangeTblEntry *rte)
{
	CustomPath *cpath;
	char	   *serialized;

	if (prev_set_rel_pathlist)
		prev_set_rel_pathlist(root, rel, rti, rte);

	if (gp_local_routing)
		return;

	if (!IsUnderPostmaster || rel->reloptkind != RELOPT_BASEREL)
		return;
	if (rte->rtekind == RTE_RELATION)
	{
		int			estimate = 0;

		serialized = gp_motion_marked(rel, &estimate);
		if (serialized == NULL)
			return;

		/*
		 * The rows the motion pulls replace the local share, and the
		 * statistics of the local rows — a share the hash of the key
		 * chose without looking at the values — describe them
		 */
		if (estimate > 0)
		{
			if (rel->tuples > 0)
				rel->pages = (int) ceil(rel->pages * estimate / rel->tuples);
			rel->tuples = estimate;
		}
		set_baserel_size_estimates(root, rel);
	}
	else
	{
		serialized = gp_motion_serialized(rte);
		if (serialized == NULL)
			return;
	}

	rel->pathlist = NIL;
	rel->partial_pathlist = NIL;

	cpath = makeNode(CustomPath);
	cpath->path.pathtype = T_CustomScan;
	cpath->path.parent = rel;
	cpath->path.pathtarget = rel->reltarget;
	cpath->path.param_info = NULL;
	cpath->path.parallel_aware = false;
	cpath->path.parallel_safe = false;
	cpath->path.parallel_workers = 0;
	cpath->path.rows = rel->rows;
	cpath->path.startup_cost = GP_MOTION_STARTUP_COST +
		rel->baserestrictcost.startup;
	cpath->path.total_cost = cpath->path.startup_cost +
		rel->tuples * cpu_tuple_cost * GP_MOTION_ROW_COST_FACTOR +
		rel->baserestrictcost.per_tuple * rel->tuples;
	cpath->path.pathkeys = NIL;
	cpath->flags = 0;
	cpath->custom_paths = NIL;
	cpath->custom_private = list_make1(makeString(serialized));
	cpath->methods = &gp_motion_path_methods;

	add_path(rel, &cpath->path);
}

/*
 * The SQL wrapper remains available, but the planner turns its calls in a
 * fragment into GpMotion instead of executing a FunctionScan
 */
PG_FUNCTION_INFO_V1(gp_peer_query);

Datum
gp_peer_query(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Tuplestorestate *store;
	TupleDesc	tupdesc;
	char	   *sql;
	MemoryContext oldcontext;

	/* The planner of the coordinator writes the calls; none runs by hand */
	if (gp_role != GP_ROLE_SEGMENT)
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("gp.peer_query runs on a segment only"));

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) ||
		!(rsinfo->allowedModes & SFRM_Materialize))
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("set-valued function called in context that cannot accept a set"));
	if (rsinfo->expectedDesc == NULL)
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("gp.peer_query needs the columns of its answer"));
	if (PG_ARGISNULL(0))
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("the query of the rows is required"));

	/* The result must survive the per-tuple context of the function call */
	oldcontext = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	tupdesc = CreateTupleDescCopy(rsinfo->expectedDesc);
	store = tuplestore_begin_heap(true, false, work_mem);
	MemoryContextSwitchTo(oldcontext);
	sql = text_to_cstring(PG_GETARG_TEXT_PP(0));
	gp_motion_fetch(store, tupdesc, sql);

	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = store;
	rsinfo->setDesc = tupdesc;

	return (Datum) 0;
}

/*
 * Execute the serialized fragment of a query in this session and answer its
 * rows.  The pull of a motion asks every peer for its fragment with this
 * call, in a session of its own: the guards are the ones the workers kept, and the executor checks
 * the permissions of the caller as for any query
 */
/*
 * The rows the motion of a redistributed join pulls to a segment: the
 * planner of the coordinator writes the estimate into the call of
 * gp.peer_query, and the planner of the segment reads it here instead of
 * guessing by the default of a set-returning function
 */
PG_FUNCTION_INFO_V1(gp_peer_query_rows);

Datum
gp_peer_query_rows(PG_FUNCTION_ARGS)
{
	Node	   *rawreq = (Node *) PG_GETARG_POINTER(0);

	if (IsA(rawreq, SupportRequestRows))
	{
		SupportRequestRows *req = (SupportRequestRows *) rawreq;

		if (IsA(req->node, FuncExpr))
		{
			List	   *args = ((FuncExpr *) req->node)->args;

			if (list_length(args) == 2 && IsA(lsecond(args), Const))
			{
				Const	   *est = (Const *) lsecond(args);

				if (!est->constisnull && est->consttype == INT4OID &&
					DatumGetInt32(est->constvalue) > 0)
				{
					req->rows = (double) DatumGetInt32(est->constvalue);
					PG_RETURN_POINTER(req);
				}
			}
		}
	}

	/* The planner falls back to the prorows of the function */
	return (Datum) 0;
}


/* The path of a file of the spool */
static void
gp_def_spool_path(const char *key, const char *suffix, char *path)
{
	snprintf(path, MAXPGPATH, "%s/gp_def_spool/%s%s", DataDir, key,
			 suffix != NULL ? suffix : "");
}

/* Make room for n bytes at the read position; false at the end of the file */
static bool
gp_def_spool_need(GpSpoolRead * r, Size n)
{
	ssize_t		nw;

	if (r->len - r->pos >= n)
		return true;
	if (r->pos > 0)
	{
		memmove(r->buf, r->buf + r->pos, r->len - r->pos);
		r->len -= r->pos;
		r->pos = 0;
	}
	if (n > GP_DEF_SPOOL_BUFSZ)
		return false;
	while (r->len < n)
	{
		nw = read(r->fd, r->buf + r->len, GP_DEF_SPOOL_BUFSZ - r->len);
		if (nw < 0)
		{
			r->error = true;
			return false;
		}
		if (nw == 0)
		{
			r->eof = true;
			return false;
		}
		r->len += (Size) nw;
	}
	return true;
}

static bool
gp_def_spool_int32(GpSpoolRead * r, int32 *v)
{
	if (!gp_def_spool_need(r, 4))
		return false;
	memcpy(v, r->buf + r->pos, 4);
	r->pos += 4;
	return true;
}

/* Read n bytes whole, whatever chunks they arrive in */
static bool
gp_def_spool_exact(GpSpoolRead *r, void *dst, Size n)
{
	while (n > 0)
	{
		Size		take;
		ssize_t		nw;

		if (r->len == r->pos)
		{
			if (r->eof || r->error)
				return false;
			nw = read(r->fd, r->buf, GP_DEF_SPOOL_BUFSZ);
			if (nw <= 0)
			{
				r->eof = true;
				r->error = nw < 0;
				return false;
			}
			r->len = (Size) nw;
			r->pos = 0;
		}
		take = Min(n, r->len - r->pos);
		memcpy(dst, r->buf + r->pos, take);
		dst = (char *) dst + take;
		r->pos += take;
		n -= take;
	}
	return true;
}

static void
gp_def_spool_put_int32(StringInfo buf, int32 v)
{
	appendBinaryStringInfo(buf, (const char *) &v, 4);
}

/* Write the buffer whole; the write of a spool file does not stop halfway */
static bool
gp_def_spool_flush(int fd, StringInfo buf)
{
	Size		done = 0;

	while (done < buf->len)
	{
		ssize_t		n = write(fd, buf->data + done, buf->len - done);

		if (n <= 0)
			return false;
		done += (Size) n;
	}
	resetStringInfo(buf);
	return true;
}

/* The path of the claim of one answer */
static void
gp_def_spool_claim_path(const char *key, const char *suffix, char *path)
{
	gp_def_spool_path(key, suffix, path);
	strlcat(path, ".claim", MAXPGPATH);
}

/*
 * The holder of a claim is alive or dead: the claim names the process of
 * its holder, and a dead one has left its claim behind
 */
static bool
gp_def_spool_holder_dead(const char *key, const char *suffix)
{
	char		path[MAXPGPATH];
	char		buf[32];
	int			fd;
	int			pid = 0;
	ssize_t		n;

	gp_def_spool_claim_path(key, suffix, path);
	fd = open(path, O_RDONLY | PG_BINARY, 0);
	if (fd < 0)
		return true;			/* the claim is gone: nobody holds it */
	n = read(fd, buf, sizeof(buf) - 1);
	close(fd);
	if (n <= 0)
		return false;
	buf[n] = '\0';
	pid = atoi(buf);
	if (pid <= 0)
		return false;
	return kill(pid, 0) != 0 && errno == ESRCH;
}

/* Claim the computation of one answer, or find it claimed by the living */
static bool
gp_def_spool_claim(const char *key, const char *suffix)
{
	char		path[MAXPGPATH];
	char		buf[32];
	int			fd;
	int			len;

	gp_def_spool_claim_path(key, suffix, path);
	fd = open(path, O_WRONLY | O_CREAT | O_EXCL | PG_BINARY, 0600);
	if (fd < 0)
		return false;
	len = snprintf(buf, sizeof(buf), "%d", MyProcPid);
	if (write(fd, buf, len) != len)
	{
		close(fd);
		unlink(path);
		return false;
	}
	close(fd);
	return true;
}

/* Give the claim back: one unlink, and only of the claim this process holds */
static void
gp_def_spool_release(const char *key, const char *suffix)
{
	char		path[MAXPGPATH];

	gp_def_spool_claim_path(key, suffix, path);
	unlink(path);
}

/*
 * Make the directory of the spool, and once in a backend, sweep the
 * answers the statements have abandoned: the files the TTL has outlived
 * and the claims of the processes that have died
 */
static void
gp_def_spool_ensure(void)
{
	static bool swept = false;
	char		path[MAXPGPATH];
	DIR		   *dir;
	struct dirent *de;
	time_t		now = time(NULL);

	snprintf(path, sizeof(path), "%s/gp_def_spool", DataDir);
	mkdir(path, 0700);
	if (swept)
		return;
	swept = true;
	dir = AllocateDir(path);
	if (dir == NULL)
		return;
	while ((de = ReadDir(dir, path)) != NULL)
	{
		struct stat st;
		char		full[MAXPGPATH];
		size_t		namelen = strlen(de->d_name);

		snprintf(full, sizeof(full), "%s/%s", path, de->d_name);
		if (namelen > 6 && strcmp(de->d_name + namelen - 6, ".claim") == 0)
		{
			/* A claim dies with its holder */
			int			pid = 0;

			{
				char		buf[32];
				int			fd = open(full, O_RDONLY | PG_BINARY, 0);

				if (fd >= 0)
				{
					ssize_t		n = read(fd, buf, sizeof(buf) - 1);

					close(fd);
					if (n > 0)
					{
						buf[n] = '\0';
						pid = atoi(buf);
					}
				}
			}
			if (pid <= 0 || (kill(pid, 0) != 0 && errno == ESRCH))
				unlink(full);
			continue;
		}
		if (stat(full, &st) == 0 && st.st_mtime < now - GP_DEF_SPOOL_TTL)
			unlink(full);
	}
	FreeDir(dir);
}

/*
 * Read one answer into the store.  The rows are the raw minimal tuples
 * the executor formed: the copy from the file and into the store is a
 * memcpy of a formed tuple, without the receive functions or the
 * per-row allocations.  The header names the columns of the answer;
 * anything that does not match them, or a file that ends in the middle
 * of a row, leaves the answer unread: the caller computes it
 */
static bool
gp_def_spool_read(Tuplestorestate *store, TupleDesc tupdesc, const char *key,
				  const char *suffix)
{
	GpSpoolRead r;
	TupleTableSlot *slot;
	char	   *tupbuf;
	Size		tupbufsz = 0;
	char		path[MAXPGPATH];
	int32		natts = 0;
	bool		ok = false;
	int			i;

	for (i = 0; i < tupdesc->natts; i++)
		if (TupleDescAttr(tupdesc, i)->attisdropped)
			return false;

	gp_def_spool_path(key, suffix, path);
	r.fd = open(path, O_RDONLY | PG_BINARY, 0);
	if (r.fd < 0)
		return false;
	r.buf = palloc(GP_DEF_SPOOL_BUFSZ);
	r.len = r.pos = 0;
	r.eof = r.error = false;
	slot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsMinimalTuple);
	tupbuf = NULL;

	PG_TRY();
	{
		if (!gp_def_spool_need(&r, 8) ||
			memcmp(r.buf + r.pos, GP_DEF_SPOOL_MAGIC, 4) != 0)
			goto fail;
		r.pos += 4;
		memcpy(&natts, r.buf + r.pos, 4);
		r.pos += 4;
		if (natts != tupdesc->natts)
			goto fail;
		for (i = 0; i < natts; i++)
		{
			int32		typoid;
			int32		typmod;
			Form_pg_attribute att = TupleDescAttr(tupdesc, i);

			if (!gp_def_spool_int32(&r, &typoid) ||
				!gp_def_spool_int32(&r, &typmod) ||
				typoid != (int32) att->atttypid || typmod != att->atttypmod)
				goto fail;
		}

		for (;;)
		{
			int32		tlen;

			if (!gp_def_spool_int32(&r, &tlen))
			{
				if (r.eof && r.pos == r.len)
					break;		/* the clean end of the file */
				goto fail;		/* cut short, or an I/O failure */
			}
			if (tlen < (int32) sizeof(MinimalTupleData) ||
				tlen > GP_DEF_SPOOL_MAXTUP)
				goto fail;
			if ((Size) tlen > tupbufsz)
			{
				tupbufsz = Max((Size) tlen, tupbufsz * 2);
				if (tupbuf == NULL)
					tupbuf = palloc(tupbufsz);
				else
					tupbuf = repalloc(tupbuf, tupbufsz);
			}
			if (!gp_def_spool_exact(&r, tupbuf, tlen))
				goto fail;
			ExecStoreMinimalTuple((MinimalTuple) tupbuf, slot, false);
			tuplestore_puttupleslot(store, slot);
			CHECK_FOR_INTERRUPTS();
		}
		ok = true;
fail:	;
	}
	PG_CATCH();
	{
		close(r.fd);
		PG_RE_THROW();
	}
	PG_END_TRY();
	close(r.fd);
	ExecDropSingleTupleTableSlot(slot);
	if (tupbuf != NULL)
		pfree(tupbuf);
	return ok;
}

/* Wait for the answer a claim of the living is computing, or give up */
static bool
gp_def_spool_wait_read(Tuplestorestate *store, TupleDesc tupdesc,
					   const char *key, const char *suffix)
{
	TimestampTz deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),
													   GP_DEF_SPOOL_WAIT_MS);

	for (;;)
	{
		if (gp_def_spool_read(store, tupdesc, key, suffix))
			return true;
		if (gp_def_spool_holder_dead(key, suffix))
		{
			gp_def_spool_release(key, suffix);
			return false;
		}
		if (GetCurrentTimestamp() >= deadline)
			return false;
		CHECK_FOR_INTERRUPTS();
		pg_usleep(20000);
	}
}

/*
 * Spool one answer: the columns, then the rows as the raw minimal
 * tuples the store holds — the copies into the file and back to a
 * store are memcpy's of formed tuples, without the send functions or
 * the per-row allocations.  An answer past the size of the spool
 * writes nothing: the tmp file dies before it could be renamed into
 * place
 */
static bool
gp_def_spool_write(Tuplestorestate *store, TupleDesc tupdesc, const char *key,
				   const char *suffix)
{
	TupleTableSlot *slot;
	StringInfoData out;
	char		path[MAXPGPATH];
	char		tmp[MAXPGPATH];
	Size		bytes = 0;
	int			fd = -1;
	bool		ok = false;
	bool		too_big = false;
	int			i;

	for (i = 0; i < tupdesc->natts; i++)
		if (TupleDescAttr(tupdesc, i)->attisdropped)
			return false;

	gp_def_spool_path(key, suffix, path);
	snprintf(tmp, MAXPGPATH, "%s.tmp", path);
	fd = open(tmp, O_WRONLY | O_CREAT | O_EXCL | PG_BINARY, 0600);
	if (fd < 0)
		return false;

	slot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsMinimalTuple);
	initStringInfo(&out);

	PG_TRY();
	{
		appendBinaryStringInfo(&out, GP_DEF_SPOOL_MAGIC, 4);
		gp_def_spool_put_int32(&out, tupdesc->natts);
		for (i = 0; i < tupdesc->natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, i);

			gp_def_spool_put_int32(&out, (int32) att->atttypid);
			gp_def_spool_put_int32(&out, att->atttypmod);
		}
		bytes = out.len;

		while (tuplestore_gettupleslot(store, true, false, slot))
		{
			MinimalTuple mtup = ((MinimalTupleTableSlot *) slot)->mintuple;
			int			tlen = (int) mtup->t_len;

			gp_def_spool_put_int32(&out, tlen);
			appendBinaryStringInfo(&out, (char *) mtup, tlen);
			bytes += 4 + tlen;
			if (out.len >= GP_DEF_SPOOL_BUFSZ / 2)
			{
				if (!gp_def_spool_flush(fd, &out))
					goto fail;
			}
			if (bytes > GP_DEF_SPOOL_MAX_BYTES)
			{
				too_big = true;
				break;
			}
			CHECK_FOR_INTERRUPTS();

			/*
			 * The slot may hold a tuple the tuplestore read from a spill
			 * file: it is freed here, before the next row reads one into
			 * the same block
			 */
			ExecClearTuple(slot);
		}
		if (too_big)
			goto fail;
		if (!gp_def_spool_flush(fd, &out))
			goto fail;
		ok = close(fd) == 0;
		fd = -1;
		if (ok && rename(tmp, path) != 0)
			ok = false;
		if (!ok)
			unlink(tmp);
		goto done;
fail:
		ok = false;
		if (fd >= 0)
		{
			close(fd);
			fd = -1;
		}
		unlink(tmp);
done:	;
	}
	PG_CATCH();
	{
		if (fd >= 0)
			close(fd);
		unlink(tmp);
		tuplestore_rescan(store);
		PG_RE_THROW();
	}
	PG_END_TRY();

	tuplestore_rescan(store);
	ExecDropSingleTupleTableSlot(slot);
	return ok;
}

/*
 * Read the spooled answer of a definition of the statement by its key.
 * The caller names the columns of the answer, the way a pull names them
 * for gp.fragment_exec; the file is the one the first execution of the
 * definition wrote under the data directory.  A key of another
 * statement, or a file that fails its header, answers nothing: the
 * machinery of the caller computes the definition instead
 */
PG_FUNCTION_INFO_V1(gp_spool_scan);

Datum
gp_spool_scan(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Tuplestorestate *store;
	TupleDesc	tupdesc;
	MemoryContext oldcontext;
	char	   *key;
	bool		ok;

	if (gp_role != GP_ROLE_SEGMENT)
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("gp.spool_scan runs on a segment only"));

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) ||
		!(rsinfo->allowedModes & SFRM_Materialize))
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("set-valued function called in context that cannot accept a set"));
	if (rsinfo->expectedDesc == NULL)
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("gp.spool_scan needs the columns of its answer"));
	if (PG_ARGISNULL(0))
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("the key of the spooled answer is required"));

	key = text_to_cstring(PG_GETARG_TEXT_PP(0));
	if (strlen(key) != 16 || strspn(key, "0123456789abcdef") != 16)
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("the key of the spooled answer is malformed"));

	oldcontext = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	tupdesc = CreateTupleDescCopy(rsinfo->expectedDesc);
	store = tuplestore_begin_heap(true, false, work_mem);
	MemoryContextSwitchTo(oldcontext);

	gp_def_spool_ensure();
	ok = gp_def_spool_read(store, tupdesc, key, GP_DEF_SPOOL_PEER);
	if (!ok)
		ereport(ERROR,
				errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				errmsg("no spooled answer under the key given"));

	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = store;
	rsinfo->setDesc = tupdesc;

	return (Datum) 0;
}

PG_FUNCTION_INFO_V1(gp_fragment_exec);

Datum
gp_fragment_exec(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	PlannedStmt *stmt;
	QueryDesc  *query;
	DestReceiver *dest;
	Tuplestorestate *store;
	TupleDesc	tupdesc;
	MemoryContext oldcontext;
	char	   *arg;
	char	   *key = NULL;
	char	   *serialized;
	bool		claimed = false;

	/* The pulls of the peers write the calls; none runs by hand */
	if (gp_role != GP_ROLE_SEGMENT)
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("gp.fragment_exec runs on a segment only"));

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) ||
		!(rsinfo->allowedModes & SFRM_Materialize))
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("set-valued function called in context that cannot accept a set"));
	if (rsinfo->expectedDesc == NULL)
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("gp.fragment_exec needs the columns of its answer"));
	if (PG_ARGISNULL(0))
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("the fragment is required"));

	INJECTION_POINT("gp-interconnect-fragment", NULL);

	arg = text_to_cstring(PG_GETARG_TEXT_PP(0));

	/*
	 * The fragment carries the key of the answer it answers when the
	 * definition it plans answers the same rows to every reader: the answer
	 * spools, and the repeated executions of one definition of one statement
	 * read it
	 */
	serialized = arg;
	if (strlen(arg) > 23 && strncmp(arg, "gpdef:", 6) == 0 &&
		arg[22] == ':' && strspn(arg + 6, "0123456789abcdef") == 16)
	{
		arg[22] = '\0';
		key = arg + 6;
		serialized = arg + 23;
	}

	stmt = (PlannedStmt *) stringToNode(serialized);
	if (!IsA(stmt, PlannedStmt) || stmt->commandType != CMD_SELECT)
		ereport(ERROR,
				errcode(ERRCODE_DATA_CORRUPTED),
				errmsg("an invalid plan fragment"));
	foreach_node(RangeTblEntry, rte, stmt->rtable)
	{
		if (rte->rtekind == RTE_RELATION)
			LockRelationOid(rte->relid,
							rte->rellockmode != NoLock ? rte->rellockmode : AccessShareLock);
	}

	/* The result must survive the per-tuple context of the function call */
	oldcontext = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	tupdesc = CreateTupleDescCopy(rsinfo->expectedDesc);
	store = tuplestore_begin_heap(true, false, work_mem);
	MemoryContextSwitchTo(oldcontext);

	/*
	 * The answer of the statement waits in the files of the segment: the
	 * first execution of the definition computed it and wrote it, the later
	 * ones read it
	 */
	if (key != NULL && gp_def_spool)
	{
		gp_def_spool_ensure();
		if (gp_def_spool_read(store, tupdesc, key, GP_DEF_SPOOL_PEER))
			goto spooled;
		claimed = gp_def_spool_claim(key, GP_DEF_SPOOL_PEER);
		if (!claimed && gp_def_spool_wait_read(store, tupdesc, key,
											   GP_DEF_SPOOL_PEER))
			goto spooled;
	}

	dest = CreateTuplestoreDestReceiver();
	SetTuplestoreDestReceiverParams(dest, store,
									rsinfo->econtext->ecxt_per_query_memory,
									true, NULL, NULL);
	PG_TRY();
	{
		query = CreateQueryDesc(stmt, "gp.fragment_exec", GetActiveSnapshot(),
								NULL, dest, NULL, NULL, 0);
		ExecutorStart(query, 0);
		INJECTION_POINT("gp-interconnect-reader", NULL);
		ExecutorRun(query, ForwardScanDirection, 0L);
		ExecutorFinish(query);
		ExecutorEnd(query);
		FreeQueryDesc(query);
		if (claimed)
			(void) gp_def_spool_write(store, tupdesc, key, GP_DEF_SPOOL_PEER);
	}
	PG_FINALLY();
	{
		if (claimed)
			gp_def_spool_release(key, GP_DEF_SPOOL_PEER);
	}
	PG_END_TRY();

	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = store;
	rsinfo->setDesc = tupdesc;

	return (Datum) 0;

spooled:
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = store;
	rsinfo->setDesc = tupdesc;

	return (Datum) 0;
}

/*
 * Install the executor and the planner hook: the coordinator plans the
 * fragments, and the segment plans the query of a slice, where the
 * markers of the motions of its tables stand
 */
void
gp_motion_init(void)
{
	RegisterCustomScanMethods(&gp_motion_plan_methods);
	prev_set_rel_pathlist = set_rel_pathlist_hook;
	set_rel_pathlist_hook = gp_motion_set_rel_pathlist;
}

/* Whether a plan node is a motion between the segments */
bool
gp_is_motion(Plan *plan)
{
	return IsA(plan, CustomScan) &&
		((CustomScan *) plan)->methods == &gp_motion_plan_methods;
}
