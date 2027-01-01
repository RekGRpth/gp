/* -------------------------------------------------------------------------
 *
 * dispatch.c
 *		Connections of a session of the coordinator to the segments
 *
 * A session opens a connection to a segment when it needs it first, and
 * keeps it until the session ends.  It connects to the database of the
 * session as the user that logged in, without a password: the segments
 * trust the coordinator by pg_hba.conf, certificates or a password file.
 * A connection to a segment that has left gp.segments or moved is closed,
 * and a broken one is dropped, to be opened again on the next use.
 *
 * Before a command, the segments get the settings of the session: those a
 * user may change, set for the database, the role, the client or the
 * session rather than in the configuration of the server, and the role of
 * the commands, which follows SET ROLE, SET SESSION AUTHORIZATION and
 * SECURITY DEFINER functions alike, so a segment runs a command as the
 * same user as the coordinator.  A connection remembers what it has got,
 * and gets the difference only when the settings change.
 *
 * DDL runs on the segments in transactions that follow the transaction of
 * the coordinator: the first command opens one, and the end of the
 * transaction of the coordinator ends them by two-phase commit.  Before the
 * coordinator commits, the segments prepare their transactions, and a
 * segment that cannot fails the commit; after it commits, they commit them.
 * A segment that cannot commit then keeps its transaction prepared, to be
 * committed by hand until recovery comes.  A subtransaction cannot be
 * rolled back on the segments, so a transaction that rolled back one after
 * sending DDL cannot commit.
 *
 * A command that cannot run in a transaction block runs on the segments in
 * transactions of their own, outside this scheme: see gp_dispatch_nonxact().
 *
 * Copyright (c) 2026, Georgy Shelkovy
 * Licensed under the PostgreSQL License, see LICENSE
 *
 * IDENTIFICATION
 *		contrib/gp/dispatch.c
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/parallel.h"
#include "access/xact.h"
#include "executor/executor.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "libpq-fe.h"
#include "libpq/libpq-be-fe-helpers.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "replication/message.h"
#include "storage/condition_variable.h"
#include "storage/procarray.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "storage/waiteventset.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/guc_tables.h"
#include "utils/hsearch.h"
#include "utils/injection_point.h"
#include "utils/lsyscache.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"
#include "utils/wait_event.h"

#include "gp.h"

typedef struct GpConnection
{
	int			segment_id;		/* hash key */
	char		host[GP_HOST_LEN];	/* address the connection is open to */
	int			port;
	PGconn	   *conn;
	bool		busy;			/* a command runs, its result is not read */
	bool		pinned;			/* in a read only transaction that keeps the snapshot
						 * of a statement, until the statement ends */
	bool		xact_pin;		/* in the transaction the BEGIN of the coordinator
								 * started for a transaction snapshot, where
								 * nothing has written yet */
	bool		in_xact;		/* in a transaction of the coordinator */
	bool		prepared;		/* has prepared the transaction as gid */
	char	   *settings;		/* settings sent, "name\0value\0" pairs */
	int			settings_len;	/* -1 if unknown after a rollback */
} GpConnection;

/* Connections of the session by segment_id; NULL until the first one */
static HTAB *connections = NULL;

static uint32 wait_event_connect = 0;
static uint32 wait_event_result = 0;

/* Commands sent in transactions of segments in this transaction */
static int	ndispatched = 0;

/* ndispatched at the start of each open subtransaction, innermost first */
static List *subxact_marks = NIL;

/* The segments do not have what this transaction has sent them */
static bool diverged = false;

/* Name of the prepared transactions of the segments, if any */
static char gid[64];
static bool prepared_any = false;

/* The segments a COPY goes to, from gp_copy_open() to gp_copy_close() */
static GpSegment *copy_segments = NULL;
static int	copy_nsegments = 0;

/*
 * The gate of the distributed snapshot.  The queries of the cluster take
 * their snapshots while no distributed commit runs, and a pass of the
 * recovery resolves nothing while a commit runs.  A query once held the
 * lock of the gate for its whole run, but a lock held across the wait
 * for the rows of a segment defers the interrupts of the query, for the
 * server processes none while any LWLock is held: a segment that stopped
 * answering made the statement uncancelable and froze the commits of the
 * whole cluster behind it.  The gate counts its readers instead, and the
 * exclusive side waits them out, so a query that waits for its segments
 * holds no lock and takes its cancel
 */
typedef struct GpDtxShared
{
	LWLock		lock;			/* guards the fields below, held briefly */
	int			nreaders;		/* the queries excluding commits right now */
	int			nexclusive;		/* the commits and the recovery passes inside */
	ConditionVariable cv_readers;	/* the exclusive side drains the readers */
	ConditionVariable cv_exclusive; /* the waiters of the gate */
} GpDtxShared;
static GpDtxShared *dtx_shared = NULL;
static bool dtx_held = false;
/* Whether the transaction of this backend keeps its snapshots on the
 * segments from its explicit BEGIN: a transaction with a transaction
 * snapshot, which needs the gate no more */
static bool dtx_xact_pinned = false;

/* Whether the first read of a transaction with a transaction snapshot
 * counted as a dispatch: the statements after it take the transaction for
 * one that reached the segments, the way they did when that read began
 * the transactions there */
static bool dtx_xact_counted = false;

/* The snapshot of the coordinator of a writing transaction, on the owner of
 * the transaction: the vacuum waits for it as for any registered snapshot */
static Snapshot dtx_xact_registered = NULL;

/* Whether a motion exported the snapshots of the transactions that the BEGIN
 * of the coordinator started: from then on those transactions read only, and
 * a write goes to new ones */
static bool dtx_xact_exported = false;

/*
 * Copies of the connections that the BEGIN of the coordinator started and a
 * motion made export.  PostgreSQL refuses to prepare a transaction that
 * exported a snapshot, so these transactions write nothing and live to the
 * end of the transaction of the coordinator: the motions that come later
 * import what they exported.  They live in TopMemoryContext until the end of
 * the transaction
 */
static List *dtx_xact_keepers = NIL;

/* Whether a query of this backend is inside the gate already: a query
 * inside the gate enters again without waiting, the way a second shared
 * lock of the old gate did */
static int	dtx_gate_inside = 0;

/* The wait event of the sleeps of the gate */
static uint32 dtx_gate_wait_event = 0;

/*
 * A statement that reads the segments.  Its remote scans either keep the
 * gate of the distributed snapshot to the end of the statement, or pin the
 * state of the cluster at the start and leave the gate at once
 */
typedef struct GpDtxStatement
{
	EState	   *estate;
	GpSnapshots *snapshots;
	Snapshot	coordinator;	/* the snapshot of the coordinator that goes with
								 * them; on the owner of the transaction */
	bool		pinned;			/* the connections of the session keep the snapshots,
						 * and the gate is left */
	bool		inside;			/* the gate counts this statement */
} GpDtxStatement;
static List *dtx_statements = NIL;
static ExecutorEnd_hook_type prev_executor_end = NULL;

/* How gp_connections_finish() picks the connections to talk to */
enum
{
	GP_FINISH_IN_XACT,
	GP_FINISH_PREPARED,
};

static void gp_dispatch_shmem_request(void *arg);
static void gp_dispatch_shmem_init(void *arg);

static const ShmemCallbacks gp_dispatch_shmem_callbacks = {
	.request_fn = gp_dispatch_shmem_request,
	.init_fn = gp_dispatch_shmem_init,
};

PG_FUNCTION_INFO_V1(gp_exec_on_all);

static PGresult **gp_dispatch(const GpSegment *segments, GpConnection **entries,
							  int nsegments, char **commands, const char *what);
static void gp_connection_drain(GpConnection *entry);
static int	gp_connections_ready(GpSegment **segments,
								 GpConnection ***entries, int only);
static PGresult **gp_dispatch_wait(GpConnection **entries, int nsegments,
								   char **commands);
static void	gp_settings_collect(StringInfo settings);
static const char *gp_xact_begin(void);
/* The BEGIN of a transaction of the coordinator on a segment, with the
 * statement that takes its snapshot */
static char *gp_xact_begin_str(void);
static PGconn *gp_connect_segment(const GpSegment *segment,
								  const char **message);
static void gp_xact_writers(void);
static void gp_xact_keepers_free(void);
static void gp_dispatch_check(const GpSegment *segments, GpConnection **entries,
						  int nsegments, char **commands,
						  PGresult **results, const char *what, int elevel);

static char *gp_settings_command(const GpConnection *entry,
							  StringInfo wanted);
static void	gp_settings_remember(GpConnection *entry, const StringInfo settings);
static GpConnection *gp_connection_try_open(const GpSegment *segment,
								   const char **message);
static GpConnection *gp_connection_open(const GpSegment *segment);

static void
gp_connection_close(GpConnection *entry)
{
	/* The segment rolls back what it has got in the transaction */
	if (entry->in_xact)
		diverged = true;
	libpqsrv_disconnect(entry->conn);
	if (entry->settings != NULL)
		pfree(entry->settings);
	hash_search(connections, &entry->segment_id, HASH_REMOVE, NULL);
}

/*
 * On an abort, cancel the commands still running on the segments, which
 * would go on with nobody waiting for them, and drop their connections:
 * their results are unknown.
 */
static void
gp_connections_abort(void)
{
	HASH_SEQ_STATUS status;
	GpConnection *entry;

	if (connections == NULL)
		return;

	hash_seq_init(&status, connections);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		if (!entry->busy)
			continue;
		(void) libpqsrv_cancel(entry->conn,
							   TimestampTzPlusSeconds(GetCurrentTimestamp(),
													  GP_CANCEL_TIMEOUT));
		gp_connection_close(entry);
	}
}

/*
 * End the transactions of the segments with a command: COMMIT or ROLLBACK
 * those in progress, COMMIT or ROLLBACK the ones that commit alone with
 * the coordinator, COMMIT PREPARED or ROLLBACK PREPARED the prepared
 * ones.  The transaction of the coordinator has ended already, so a
 * failure is only a warning.
 */
static bool
gp_finish_selects(const GpConnection *entry, int which)
{
	switch (which)
	{
		case GP_FINISH_IN_XACT:
			return entry->in_xact;
		case GP_FINISH_PREPARED:
			return entry->prepared;
	}
	return false;
}

static void
gp_connections_finish(const char *command, int which)
{
	HASH_SEQ_STATUS status;
	GpConnection *entry;

	if (connections == NULL)
		return;

	hash_seq_init(&status, connections);
	while ((entry = hash_seq_search(&status)) != NULL)
		if (gp_finish_selects(entry, which))
			entry->busy = PQsendQuery(entry->conn, command);

	hash_seq_init(&status, connections);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		PGresult   *res = NULL;
		char	   *sqlstate = NULL;

		if (!gp_finish_selects(entry, which))
			continue;
		if (entry->busy)
			res = libpqsrv_get_result_last(entry->conn, wait_event_result);
		entry->busy = false;
		entry->in_xact = false;
		entry->xact_pin = false;
		entry->prepared = false;

		/* Settings sent in a rolled back transaction are gone */
		if (which == GP_FINISH_IN_XACT && strcmp(command, "ROLLBACK") == 0)
			entry->settings_len = -1;

		if (res != NULL)
			sqlstate = PQresultErrorField(res, PG_DIAG_SQLSTATE);

		/* A segment that failed to prepare has nothing to roll back */
		if (which == GP_FINISH_PREPARED && sqlstate != NULL &&
			strcmp(sqlstate, "42704") == 0 &&
			strncmp(command, "ROLLBACK", 8) == 0)
		{
			PQclear(res);
			continue;
		}

		if (res == NULL || PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			ereport(WARNING,
					errcode(ERRCODE_CONNECTION_FAILURE),
					errmsg("could not run %s on segment %d at %s:%d",
						   command, entry->segment_id, entry->host,
						   entry->port),
					errdetail_internal("%s", res == NULL ?
									   pchomp(PQerrorMessage(entry->conn)) :
									   pchomp(PQresultErrorMessage(res))),
					which == GP_FINISH_PREPARED ?
					errhint("The transaction stays prepared on the segment; run %s there.",
							command) :
					0);
			if (PQstatus(entry->conn) != CONNECTION_OK)
				gp_connection_close(entry);
		}
		PQclear(res);
	}
}

/*
 * Prepare the transactions of the segments before the coordinator commits.
 * A segment that cannot fails the commit, and the abort rolls back the
 * prepared ones.
 */
/*
 * The transactions that the BEGIN of the coordinator started and nothing
 * wrote on roll back before the coordinator commits: they keep a snapshot
 * and have nothing to commit, so they need no prepare and no gate
 */
static void
gp_xact_pins_rollback(void)
{
	HASH_SEQ_STATUS status;
	GpConnection *entry;

	if (connections == NULL)
		return;

	hash_seq_init(&status, connections);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		if (!entry->in_xact || !entry->xact_pin)
			continue;
		if (PQstatus(entry->conn) != CONNECTION_OK)
		{
			entry->in_xact = false;
			continue;
		}
		entry->busy = PQsendQuery(entry->conn, "ROLLBACK");
		if (!entry->busy)
		{
			entry->in_xact = false;
			gp_connection_close(entry);
		}
	}

	hash_seq_init(&status, connections);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		PGresult   *res;

		if (!entry->in_xact || !entry->xact_pin || !entry->busy)
			continue;
		res = libpqsrv_get_result_last(entry->conn, wait_event_result);
		entry->busy = false;
		entry->in_xact = false;
		entry->xact_pin = false;

		/* The settings a rolled back transaction got are gone with it */
		entry->settings_len = -1;
		if (res == NULL || PQresultStatus(res) != PGRES_COMMAND_OK)
			gp_connection_close(entry);
		PQclear(res);
	}
}

static void
gp_connections_prepare(void)
{
	HASH_SEQ_STATUS status;
	GpConnection *entry;
	GpSegment  *segments;
	GpConnection **entries;
	char	  **commands;
	PGresult  **results;
	char	   *command;
	int			n = 0;

	if (connections == NULL)
		return;

	gp_xact_pins_rollback();
	segments = palloc_array(GpSegment, hash_get_num_entries(connections));
	entries = palloc_array(GpConnection *, hash_get_num_entries(connections));
	hash_seq_init(&status, connections);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		if (!entry->in_xact)
			continue;
		segments[n].segment_id = entry->segment_id;
		segments[n].port = entry->port;
		strlcpy(segments[n].host, entry->host, sizeof(segments[n].host));
		entries[n++] = entry;
	}
	if (n == 0)
		return;

	prepared_any = true;
	snprintf(gid, sizeof(gid), "gp_" UINT64_FORMAT,
			 U64FromFullTransactionId(GetTopFullTransactionId()));

	/*
	 * Record the prepare in the WAL before the segments see it: the record
	 * carries the xid of the transaction, and recovery moves the xid counter
	 * past every xid it reads, so the xid of a prepared transaction is never
	 * handed to another one, however the coordinator dies.  Without it, a
	 * crash between the prepare and the commit could leave the counter
	 * behind the gid, a later transaction could take the xid and commit,
	 * and the recovery, reading the clog, would then commit what the
	 * coordinator never did
	 */
	LogLogicalMessage("gp", gid, strlen(gid), true, false);

	command = psprintf("PREPARE TRANSACTION %s", quote_literal_cstr(gid));
	commands = palloc_array(char *, n);

	/*
	 * Count them all prepared: whether PREPARE succeeds or fails, a segment
	 * is not in the transaction any more, and the abort tries ROLLBACK
	 * PREPARED on each.
	 */
	for (int i = 0; i < n; i++)
	{
		commands[i] = command;
		entries[i]->in_xact = false;
		entries[i]->prepared = true;
	}

	results = gp_dispatch(segments, entries, n, commands,
						  "preparing the transaction");
	for (int i = 0; i < n; i++)
		PQclear(results[i]);
}

static void
gp_dispatch_shmem_request(void *arg)
{
	ShmemRequestStruct(.name = "gp dtx",
					   .size = sizeof(*dtx_shared),
					   .ptr = (void **) &dtx_shared,
		);
}

static void
gp_dispatch_shmem_init(void *arg)
{
	LWLockInitialize(&dtx_shared->lock, LWLockNewTrancheId("gp dtx"));
	ConditionVariableInit(&dtx_shared->cv_readers);
	ConditionVariableInit(&dtx_shared->cv_exclusive);
}

/*
 * Whether this transaction has sent commands to the segments.  An autonomous
 * connection of a motion cannot see their uncommitted effects
 */
bool
gp_dispatch_in_xact(void)
{
	return ndispatched > 0;
}

/* The wait event of the sleeps of the gate */
static uint32
gp_dtx_gate_event(void)
{
	if (dtx_gate_wait_event == 0)
		dtx_gate_wait_event = WaitEventExtensionNew("GpDtxGate");
	return dtx_gate_wait_event;
}

/*
 * The exclusive side of the gate: a commit of a distributed transaction
 * from its prepare to its commit prepared, or a pass of the recovery.
 * One exclusive side waits out the other, the way the old lock made
 * them wait, and waits the readers out; neither wait takes an
 * interrupt, for the commit is atomic
 */
void
gp_dtx_exclusive_enter(void)
{
	bool		sleeping = false;

	LWLockAcquire(&dtx_shared->lock, LW_EXCLUSIVE);
	while (dtx_shared->nexclusive > 0)
	{
		if (!sleeping)
		{
			ConditionVariablePrepareToSleep(&dtx_shared->cv_exclusive);
			sleeping = true;
		}
		LWLockRelease(&dtx_shared->lock);
		(void) ConditionVariableSleep(&dtx_shared->cv_exclusive,
									  gp_dtx_gate_event());
		LWLockAcquire(&dtx_shared->lock, LW_EXCLUSIVE);
	}
	if (sleeping)
		ConditionVariableCancelSleep();
	dtx_shared->nexclusive++;
	ConditionVariableBroadcast(&dtx_shared->cv_exclusive);
	ConditionVariablePrepareToSleep(&dtx_shared->cv_readers);
	while (dtx_shared->nreaders > 0)
	{
		LWLockRelease(&dtx_shared->lock);
		(void) ConditionVariableSleep(&dtx_shared->cv_readers,
									  gp_dtx_gate_event());
		LWLockAcquire(&dtx_shared->lock, LW_EXCLUSIVE);
	}
	LWLockRelease(&dtx_shared->lock);
	ConditionVariableCancelSleep();
}

void
gp_dtx_exclusive_exit(void)
{
	LWLockAcquire(&dtx_shared->lock, LW_EXCLUSIVE);
	Assert(dtx_shared->nexclusive > 0);
	dtx_shared->nexclusive--;
	if (dtx_shared->nexclusive == 0)
		ConditionVariableBroadcast(&dtx_shared->cv_exclusive);
	LWLockRelease(&dtx_shared->lock);
}

/*
 * The reader side of the gate: a query from its start to its end.  A
 * query of a backend inside the gate enters again without waiting, and
 * a query that arrives while the exclusive side is inside waits it out,
 * interruptibly, like the rest of its run
 */
void
gp_dtx_read_enter(void)
{
	if (dtx_gate_inside > 0)
	{
		LWLockAcquire(&dtx_shared->lock, LW_EXCLUSIVE);
		dtx_shared->nreaders++;
		LWLockRelease(&dtx_shared->lock);
	}
	else
	{
		LWLockAcquire(&dtx_shared->lock, LW_EXCLUSIVE);
		if (dtx_shared->nexclusive == 0)
		{
			dtx_shared->nreaders++;
			LWLockRelease(&dtx_shared->lock);
			dtx_gate_inside++;
			return;
		}
		ConditionVariablePrepareToSleep(&dtx_shared->cv_exclusive);
		while (dtx_shared->nexclusive > 0)
		{
			LWLockRelease(&dtx_shared->lock);
			(void) ConditionVariableSleep(&dtx_shared->cv_exclusive,
										  gp_dtx_gate_event());
			LWLockAcquire(&dtx_shared->lock, LW_EXCLUSIVE);
		}
		ConditionVariableCancelSleep();
		dtx_shared->nreaders++;
		LWLockRelease(&dtx_shared->lock);
	}
	dtx_gate_inside++;
}

void
gp_dtx_read_exit(void)
{
	Assert(dtx_gate_inside > 0);
	dtx_gate_inside--;
	LWLockAcquire(&dtx_shared->lock, LW_EXCLUSIVE);
	Assert(dtx_shared->nreaders > 0);
	dtx_shared->nreaders--;
	if (dtx_shared->nexclusive > 0 && dtx_shared->nreaders == 0)
		ConditionVariableBroadcast(&dtx_shared->cv_readers);
	LWLockRelease(&dtx_shared->lock);
}

static GpDtxStatement *
gp_dtx_statement_find(EState *estate)
{
	foreach_ptr(GpDtxStatement, statement, dtx_statements)
		if (statement->estate == estate)
			return statement;
	return NULL;
}

/* Close the holders after their readers, or when their statement goes away */
void
gp_snapshots_free(GpSnapshots *snapshots)
{
	if (snapshots == NULL)
		return;
	for (int i = 0; i < snapshots->count; i++)
	{
		if (snapshots->entries[i].holder != NULL)
			libpqsrv_disconnect(snapshots->entries[i].holder);
		if (snapshots->entries[i].name != NULL)
			pfree(snapshots->entries[i].name);
	}
	if (snapshots->entries != NULL)
		pfree(snapshots->entries);
	pfree(snapshots);
}

/*
 * The snapshot map as "segment:name" pairs separated by semicolons, for
 * gp.attach_statement_snapshots().  Names hold hexadecimal characters and
 * hyphens only, so the result needs no quoting beyond the caller's.
 */
char *
gp_snapshots_serialize(GpSnapshots *snapshots)
{
	StringInfoData buf;

	initStringInfo(&buf);
	for (int i = 0; i < snapshots->count; i++)
		appendStringInfo(&buf, "%s%d:%s",
						 i == 0 ? "" : ";",
						 snapshots->entries[i].segment_id,
						 snapshots->entries[i].name);
	return buf.data;
}

/*
 * Export one snapshot on every segment before any reader starts.  A dedicated
 * READ ONLY holder keeps each export alive without joining the transaction of
 * the dispatched connections.  The commit-exclusion lock is already held by
 * the caller, so no distributed commit can appear between these exports.
 */
static GpSnapshots *
gp_snapshots_open(void)
{
	const char *keywords[6 + GP_NET_OPTIONS + 1] = {"host", "port", "dbname",
	"user", "application_name", "client_encoding"};
	const char *values[6 + GP_NET_OPTIONS];
	GpSegment  *segments;
	GpSnapshots *snapshots;
	int			nsegments;
	MemoryContext oldcontext;

	keywords[gp_net_options(keywords, values, 6)] = NULL;
	nsegments = gp_segments_get(&segments);
	if (nsegments == 0)
		return NULL;
	if (wait_event_connect == 0)
	{
		wait_event_connect = WaitEventExtensionNew("GpConnect");
		wait_event_result = WaitEventExtensionNew("GpResult");
	}

	oldcontext = MemoryContextSwitchTo(TopMemoryContext);
	snapshots = palloc0(sizeof(*snapshots));
	snapshots->count = nsegments;
	snapshots->entries = palloc0_array(GpSnapshotEntry, nsegments);
	for (int i = 0; i < nsegments; i++)
	{
		GpSnapshotEntry *entry = &snapshots->entries[i];
		char		port[12];
		PGresult   *res;

		snprintf(port, sizeof(port), "%d", segments[i].port);
		values[0] = segments[i].host;
		values[1] = port;
		values[2] = get_database_name(MyDatabaseId);
		values[3] = GetConfigOptionResetString("session_authorization");
		values[4] = "gp snapshot";
		values[5] = GetDatabaseEncodingName();
		entry->segment_id = segments[i].segment_id;
		entry->holder = libpqsrv_connect_params(keywords, values, true,
										 wait_event_connect);
		if (entry->holder == NULL || PQstatus(entry->holder) != CONNECTION_OK)
			goto fail;
		res = libpqsrv_exec_params(entry->holder,
								   "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
								   0, NULL, NULL, NULL, NULL, 0,
								   wait_event_result);
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
		{
			PQclear(res);
			goto fail;
		}
		PQclear(res);
		res = libpqsrv_exec_params(entry->holder,
								   "SELECT pg_export_snapshot()",
								   0, NULL, NULL, NULL, NULL, 0,
								   wait_event_result);
		if (PQresultStatus(res) != PGRES_TUPLES_OK || PQntuples(res) != 1)
		{
			PQclear(res);
			goto fail;
		}
		entry->name = pstrdup(PQgetvalue(res, 0, 0));
		PQclear(res);
	}
	MemoryContextSwitchTo(oldcontext);
	return snapshots;

fail:
	MemoryContextSwitchTo(oldcontext);
	gp_snapshots_free(snapshots);
	return NULL;
}

/* The statement whose snapshots the connections of the session keep */
static GpDtxStatement *dtx_pin_owner = NULL;

/* The snapshot of the coordinator of a pin, built here and not through
 * GetLatestSnapshot(): a parallel operation forbids that one, and a query
 * with a parallel plan reads the segments in its leader all the same.  The
 * arrays of the running transactions stay with the structure from one
 * snapshot to the next, the way they do in the snapshot manager */
static SnapshotData gp_pin_snapshot = {SNAPSHOT_MVCC};

/*
 * The start of a pin: a transaction that takes its snapshot at once, for
 * the first statement of it takes one.  A statement that runs long keeps
 * the transaction open between its reads, and a timeout of an idle
 * transaction on the segment must not end it under the statement
 */
static const char *const gp_pin_begin =
	"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; "
	"SET LOCAL idle_in_transaction_session_timeout = 0; SELECT 1";

/* End the transactions the connections keep for a statement by a command */
static void
gp_pins_end(const char *command)
{
	HASH_SEQ_STATUS status;
	GpConnection *entry;

	if (connections == NULL)
		return;

	hash_seq_init(&status, connections);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		if (!entry->pinned)
			continue;

		/* A broken connection keeps no transaction: the next use replaces it */
		if (PQstatus(entry->conn) != CONNECTION_OK)
		{
			entry->pinned = false;
			continue;
		}
		entry->busy = PQsendQuery(entry->conn, command);
		if (!entry->busy)
			gp_connection_close(entry);
	}

	hash_seq_init(&status, connections);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		PGresult   *res;

		if (!entry->pinned || !entry->busy)
			continue;
		res = libpqsrv_get_result_last(entry->conn, wait_event_result);
		entry->busy = false;
		entry->pinned = false;

		/* The settings a rolled back transaction got are gone with it */
		if (strcmp(command, "ROLLBACK") == 0)
			entry->settings_len = -1;
		if (res == NULL || PQresultStatus(res) != PGRES_COMMAND_OK)
			gp_connection_close(entry);
		PQclear(res);
	}
}

/* The snapshots the connections keep, as the map the readers of a pull
 * import.  The transaction of a pin keeps its snapshot, so the export
 * names the state the statement pinned whatever a commit did since.  The
 * transactions of a transaction snapshot keep theirs as well: with xact
 * set, the map names the state of the BEGIN of the coordinator */
static GpSnapshots *
gp_pins_export(bool xact)
{
	HASH_SEQ_STATUS status;
	GpConnection *entry;
	GpConnection **entries;
	GpSegment  *segments;
	char	  **commands;
	PGresult  **results;
	GpSnapshots *snapshots;
	MemoryContext oldcontext;
	ListCell   *lc;
	int			n = 0;

	n = connections != NULL ? hash_get_num_entries(connections) : 0;
	n += list_length(dtx_xact_keepers);
	entries = palloc_array(GpConnection *, Max(n, 1));
	segments = palloc_array(GpSegment, Max(n, 1));
	commands = palloc_array(char *, Max(n, 1));
	n = 0;
	if (connections != NULL)
	{
		hash_seq_init(&status, connections);
		while ((entry = hash_seq_search(&status)) != NULL)
		{
			/* A transaction that writes exports nothing: see gp_xact_writers() */
			if (xact ? !entry->xact_pin : !entry->pinned)
				continue;
			segments[n].segment_id = entry->segment_id;
			segments[n].port = entry->port;
			strlcpy(segments[n].host, entry->host, sizeof(segments[n].host));
			entries[n] = entry;
			commands[n] = "SELECT pg_export_snapshot()";
			n++;
		}
	}
	foreach(lc, dtx_xact_keepers)
	{
		entry = lfirst(lc);
		if (PQstatus(entry->conn) != CONNECTION_OK)
			ereport(ERROR,
					errcode(ERRCODE_CONNECTION_FAILURE),
					errmsg("segment %d has lost the snapshot of the transaction",
							   entry->segment_id),
					errhint("The segment went down after the BEGIN of the transaction. Run the transaction again."));
		segments[n].segment_id = entry->segment_id;
		segments[n].port = entry->port;
		strlcpy(segments[n].host, entry->host, sizeof(segments[n].host));
		entries[n] = entry;
		commands[n] = "SELECT pg_export_snapshot()";
		n++;
	}
	if (n == 0)
		ereport(ERROR,
				errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				errmsg("%s keeps no snapshot on the segments",
					   xact ? "the transaction" : "the statement"));
	results = gp_dispatch(segments, entries, n, commands,
						  xact ? "exporting the snapshots of the transaction" :
						  "exporting the snapshots of the statement");
	if (xact)
		dtx_xact_exported = true;

	oldcontext = MemoryContextSwitchTo(TopMemoryContext);
	snapshots = palloc0(sizeof(*snapshots));
	snapshots->count = n;
	snapshots->entries = palloc0_array(GpSnapshotEntry, n);
	for (int i = 0; i < n; i++)
	{
		snapshots->entries[i].segment_id = segments[i].segment_id;
		snapshots->entries[i].name = pstrdup(PQgetvalue(results[i], 0, 0));
		PQclear(results[i]);
	}
	MemoryContextSwitchTo(oldcontext);
	return snapshots;
}

/*
 * Pin the state of the cluster for a statement, and leave the gate.  The
 * connections of the session take a snapshot on every segment while the
 * statement is a reader of the gate, and the coordinator takes one of its
 * own: no distributed commit comes between them.  From then on the
 * statement reads what it pinned, whatever the other transactions commit,
 * so it holds back neither a commit nor a statement of another session
 */
static void
gp_dtx_statement_pin(GpDtxStatement *statement)
{
	GpSegment  *segments;
	GpConnection **entries;
	char	  **commands;
	PGresult  **results;
	MemoryContext oldcontext;
	int			nsegments;
	int			n = 0;

	/*
	 * A segment that does not answer stays out of the pin: a statement that
	 * reads none of its rows goes on, and one that reads them fails where
	 * it connects to it
	 */
	nsegments = gp_segments_get(&segments);
	entries = palloc_array(GpConnection *, Max(nsegments, 1));
	commands = palloc_array(char *, Max(nsegments, 1));
	for (int i = 0; i < nsegments; i++)
	{
		GpConnection *entry;
		const char *message;

		entry = gp_connection_try_open(&segments[i], &message);
		if (entry == NULL)
			continue;
		entries[n] = entry;
		commands[n] = entry->pinned ? NULL : unconstify(char *, gp_pin_begin);
		n++;
	}
	results = gp_dispatch_wait(entries, n, commands);
	for (int i = 0; i < n; i++)
	{
		ExecStatusType status = results[i] != NULL ? PQresultStatus(results[i]) : PGRES_FATAL_ERROR;
		bool		ok = commands[i] == NULL ? results[i] == NULL :
		status == PGRES_COMMAND_OK || status == PGRES_TUPLES_OK;

		/*
		 * A segment whose pin failed takes no part in the statement, as one
		 * that is down
		 */
		if (!ok)
			gp_connection_close(entries[i]);
		else
			entries[i]->pinned = true;
		PQclear(results[i]);
	}

	/*
	 * The snapshot lives on the owner of the transaction: the statement
	 * ends under the owner of its portal or under none, not under the
	 * owner it began with
	 */
	oldcontext = MemoryContextSwitchTo(TopMemoryContext);
	(void) GetSnapshotData(&gp_pin_snapshot);
	statement->coordinator = RegisterSnapshotOnOwner(&gp_pin_snapshot,
													  TopTransactionResourceOwner);
	MemoryContextSwitchTo(oldcontext);
	statement->pinned = true;
	dtx_pin_owner = statement;

	gp_dtx_read_exit();
	statement->inside = false;
}

/*
 * Pin the state of the cluster for a transaction with a transaction
 * snapshot, and leave the gate to the caller.  The connections of the
 * session start a transaction of that isolation on every segment while
 * the coordinator is a reader of the gate, and the first statement of
 * each takes its snapshot.  The transactions stay open to the end of the
 * coordinator's, so every statement of the transaction reads the state of
 * the pin, and a transaction that only reads, or waits between its
 * statements, holds back no commit and no statement of another session.
 * With writing, the transactions are REPEATABLE READ whatever the level
 * of the coordinator was: a transaction of READ COMMITTED takes its
 * transaction snapshot when it first writes
 */
static void
gp_dtx_xact_pin(bool writing)
{
	GpSegment  *segments;
	GpConnection **entries;
	char	  **commands;
	char	  **settings;
	PGresult  **results;
	StringInfoData wanted;
	int			nsegments;
	int			n = 0;

	/*
	 * A segment that does not answer stays out of the pin: a statement that
	 * reads none of its rows goes on, and one that reads them fails where
	 * it connects to it
	 */
	initStringInfo(&wanted);
	gp_settings_collect(&wanted);
	nsegments = gp_segments_get(&segments);
	entries = palloc_array(GpConnection *, Max(nsegments, 1));
	commands = palloc_array(char *, Max(nsegments, 1));
	settings = palloc0_array(char *, Max(nsegments, 1));
	for (int i = 0; i < nsegments; i++)
	{
		GpConnection *entry;
		const char *message;

		entry = gp_connection_try_open(&segments[i], &message);
		if (entry == NULL)
			continue;
		entries[n] = entry;
		commands[n] = NULL;
		settings[n] = entry->in_xact ? NULL :
			gp_settings_command(entry, &wanted);
		n++;
	}

	/*
	 * The settings of the session go in commands of their own: a BEGIN that
	 * names an isolation level must come before any query of its
	 * transaction
	 */
	results = gp_dispatch_wait(entries, n, settings);
	for (int i = 0; i < n; i++)
	{
		if (settings[i] == NULL)
			continue;
		if (results[i] != NULL && PQresultStatus(results[i]) == PGRES_TUPLES_OK)
			gp_settings_remember(entries[i], &wanted);
		PQclear(results[i]);
	}

	for (int i = 0; i < n; i++)
	{
		if (entries[i]->in_xact)
			continue;
		commands[i] = writing ?
			"BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1" :
			gp_xact_begin_str();
		entries[i]->in_xact = true;
	}
	results = gp_dispatch_wait(entries, n, commands);
	for (int i = 0; i < n; i++)
	{
		ExecStatusType status = results[i] != NULL ? PQresultStatus(results[i]) : PGRES_FATAL_ERROR;
		bool		ok = commands[i] == NULL ? results[i] == NULL :
		status == PGRES_COMMAND_OK || status == PGRES_TUPLES_OK;

		/*
		 * A segment whose transaction did not start reads nothing of the
		 * transaction, as one that is down
		 */
		if (!ok)
		{
			entries[i]->in_xact = false;
			gp_connection_close(entries[i]);
		}
		else
			entries[i]->xact_pin = true;
		PQclear(results[i]);
	}

	/* The coordinator reads the state of its BEGIN from its first statement on */
	(void) GetTransactionSnapshot();
}

/*
 * The connections of the session are about to write, and a motion exported
 * the snapshots of the transactions that the BEGIN of the coordinator
 * started.  PostgreSQL refuses to prepare a transaction that exported a
 * snapshot, so those transactions read only from now on.  Each keeps its
 * export alive to the end of the transaction of the coordinator, for the
 * motions that come later, and a new transaction takes the writes of its
 * segment.  The new one gets the settings of the session and imports the
 * snapshot that the old one exported, so it reads the state of the BEGIN of
 * the coordinator as the old one does
 */
static void
gp_xact_writers(void)
{
	HASH_SEQ_STATUS status;
	GpSegment  *segments;
	GpConnection *entry;
	GpConnection **entries;
	PGconn     **fresh;
	char      **names;
	char      **commands;
	PGresult  **results;
	StringInfoData wanted;
	MemoryContext oldcontext;
	int			n;

	if (!dtx_xact_exported || dtx_xact_keepers != NIL)
		return;

	/* A segment whose transaction broke has no state of the BEGIN to give */
	n = hash_get_num_entries(connections);
	entries = palloc_array(GpConnection *, n);
	segments = palloc_array(GpSegment, n);
	commands = palloc_array(char *, n);
	n = 0;
	hash_seq_init(&status, connections);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		if (!entry->xact_pin)
			continue;
		if (PQstatus(entry->conn) != CONNECTION_OK)
			ereport(ERROR,
					errcode(ERRCODE_CONNECTION_FAILURE),
					errmsg("segment %d has lost the snapshot of the transaction",
							   entry->segment_id),
					errhint("The segment went down after the BEGIN of the transaction. Run the transaction again."));
		segments[n].segment_id = entry->segment_id;
		segments[n].port = entry->port;
		strlcpy(segments[n].host, entry->host, sizeof(segments[n].host));
		entries[n] = entry;
		commands[n] = "SELECT pg_export_snapshot()";
		n++;
	}
	if (n == 0)
	{
		dtx_xact_exported = false;
		return;
	}
	results = gp_dispatch(segments, entries, n, commands,
						  "exporting the snapshots of the transaction");
	names = palloc_array(char *, n);
	for (int i = 0; i < n; i++)
	{
		names[i] = pstrdup(PQgetvalue(results[i], 0, 0));
		PQclear(results[i]);
	}

	fresh = palloc0_array(PGconn *, n);
	for (int i = 0; i < n; i++)
	{
		const char *message;

		fresh[i] = gp_connect_segment(&segments[i], &message);
		if (fresh[i] == NULL)
		{
			for (int j = 0; j < i; j++)
				libpqsrv_disconnect(fresh[j]);
			ereport(ERROR,
						errcode(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
						errmsg("could not connect to segment %d at %s:%d",
								   segments[i].segment_id, segments[i].host,
								   segments[i].port),
						errdetail_internal("%s", message));
		}
	}

	/*
	 * From here the old transactions live in the list of the keepers, which
	 * the end of the transaction closes, an abort included
	 */
	oldcontext = MemoryContextSwitchTo(TopMemoryContext);
	for (int i = 0; i < n; i++)
	{
		GpConnection *keeper = palloc_object(GpConnection);

		*keeper = *entries[i];
		keeper->busy = false;
		dtx_xact_keepers = lappend(dtx_xact_keepers, keeper);

		entries[i]->conn = fresh[i];
		entries[i]->settings = NULL;
		entries[i]->settings_len = 0;
	}
	MemoryContextSwitchTo(oldcontext);

	/* The settings go before the BEGIN, which must start the transaction */
	initStringInfo(&wanted);
	gp_settings_collect(&wanted);
	for (int i = 0; i < n; i++)
		commands[i] = gp_settings_command(entries[i], &wanted);
	results = gp_dispatch_wait(entries, n, commands);
	for (int i = 0; i < n; i++)
	{
		if (commands[i] != NULL && results[i] != NULL &&
			PQresultStatus(results[i]) == PGRES_TUPLES_OK)
			gp_settings_remember(entries[i], &wanted);
		PQclear(results[i]);
	}

	for (int i = 0; i < n; i++)
	{
		entries[i]->in_xact = true;
		entries[i]->xact_pin = false;
		commands[i] = psprintf("%s; SET TRANSACTION SNAPSHOT %s",
							   gp_xact_begin(),
							   quote_literal_cstr(names[i]));
	}
	results = gp_dispatch_wait(entries, n, commands);
	gp_dispatch_check(segments, entries, n, commands, results,
					  "importing the snapshot of the transaction", ERROR);
	for (int i = 0; i < n; i++)
		PQclear(results[i]);
}

/*
 * The transactions that a motion made export end with the transaction of the
 * coordinator.  They read only, so they roll back whatever it did
 */
static void
gp_xact_keepers_free(void)
{
	ListCell   *lc;

	foreach(lc, dtx_xact_keepers)
	{
		GpConnection *keeper = lfirst(lc);
		PGresult   *res = NULL;

		if (PQstatus(keeper->conn) == CONNECTION_OK &&
			PQsendQuery(keeper->conn, "ROLLBACK"))
			res = libpqsrv_get_result_last(keeper->conn, wait_event_result);
		PQclear(res);
		libpqsrv_disconnect(keeper->conn);
		if (keeper->settings != NULL)
			pfree(keeper->settings);
		pfree(keeper);
	}
	list_free(dtx_xact_keepers);
	dtx_xact_keepers = NIL;
	dtx_xact_exported = false;
}

/*
 * A statement that writes to the segments needs their connections out of
 * the transactions of the pin.  The statement that pinned goes back into
 * the gate for the reads it still makes: they come from a state at or
 * after the one it pinned, under the gate as before this pin
 */
static void
gp_pins_yield(void)
{
	GpDtxStatement *statement = dtx_pin_owner;

	if (statement == NULL)
		return;
	gp_pins_end("COMMIT");
	dtx_pin_owner = NULL;
	if (statement->coordinator != NULL)
	{
		UnregisterSnapshotFromOwner(statement->coordinator,
									TopTransactionResourceOwner);
		statement->coordinator = NULL;
	}
	statement->pinned = false;

	/* The exports of the pin die with its transactions */
	gp_snapshots_free(statement->snapshots);
	statement->snapshots = NULL;
	if (!statement->inside)
	{
		gp_dtx_read_enter();
		statement->inside = true;
	}
}

/* All remote scans of one statement exclude distributed commits together */
void
gp_dtx_statement_start(EState *estate)
{
	GpDtxStatement *statement;
	MemoryContext oldcontext;

	if (gp_dtx_statement_find(estate) != NULL || dtx_pin_owner != NULL)
		return;

	/*
	 * The statements of a transaction with a transaction snapshot read the
	 * transactions its BEGIN keeps: they need the gate no more than a
	 * statement that pinned
	 */
	if (!dtx_xact_pinned)
		gp_dtx_read_enter();
	oldcontext = MemoryContextSwitchTo(TopMemoryContext);
	statement = palloc0(sizeof(*statement));
	statement->estate = estate;
	statement->inside = !dtx_xact_pinned;
	dtx_statements = lappend(dtx_statements, statement);
	MemoryContextSwitchTo(oldcontext);
}

/*
 * A statement that reads the segments pins the state of the cluster where
 * it can, and leaves the gate at once.  A statement of a transaction with
 * a transaction snapshot reads the transactions that keep it, and needs
 * neither a pin nor the gate.  A statement of a transaction that reached
 * the segments before it took one, a broken segment among them, stays a
 * reader of the gate to its end.  The paths that read
 * the segments are never parallel safe, so the leader of a parallel plan
 * pins for the whole statement, and a worker reads nothing there
 */
void
gp_dtx_read_start(EState *estate)
{
	GpDtxStatement *statement;

	gp_dtx_statement_start(estate);
	statement = gp_dtx_statement_find(estate);
	if (statement != NULL && statement->inside &&
		!IsolationUsesXactSnapshot() && !gp_dispatch_in_xact() &&
		!IsParallelWorker())
		gp_dtx_statement_pin(statement);
}

/* The snapshot of the coordinator that goes with the pinned state, or NULL
 * where the statement holds the gate instead */
Snapshot
gp_dtx_statement_coordinator(void)
{
	return dtx_pin_owner != NULL ? dtx_pin_owner->coordinator : NULL;
}

/*
 * The statements that opened holders under the gate leave it once all
 * their readers read through the exports: nothing of theirs takes a
 * snapshot of its own from then on, so a commit can run.  The holders
 * stay to the end of the statement and keep the exports alive
 */
void
gp_dtx_holders_leave(void)
{
	ListCell   *lc;

	foreach(lc, dtx_statements)
	{
		GpDtxStatement *statement = lfirst(lc);

		if (statement->inside && statement->snapshots != NULL)
		{
			gp_dtx_read_exit();
			statement->inside = false;
		}
	}
}

/*
 * The snapshots of all autonomous readers of this statement, if they can
 * open.  A pinned statement exports the snapshots its connections keep,
 * and a statement of a transaction with a transaction snapshot the
 * snapshots of its BEGIN; the others open a holder on every segment
 */
GpSnapshots *
gp_dtx_statement_snapshots(EState *estate)
{
	GpDtxStatement *statement = gp_dtx_statement_find(estate);

	if (statement == NULL)
		statement = dtx_pin_owner;
	if (statement == NULL)
		return NULL;
	if (statement->snapshots == NULL)
		statement->snapshots = statement->pinned ? gp_pins_export(false) :
			dtx_xact_pinned ? gp_pins_export(true) :
			gp_snapshots_open();
	return statement->snapshots;
}

static void
gp_dtx_statement_end(EState *estate)
{
	GpDtxStatement *statement = gp_dtx_statement_find(estate);

	if (statement == NULL)
		return;
	if (statement == dtx_pin_owner)
	{
		gp_pins_end("COMMIT");
		dtx_pin_owner = NULL;
	}
	if (statement->coordinator != NULL)
		UnregisterSnapshotFromOwner(statement->coordinator,
									TopTransactionResourceOwner);
	if (statement->inside)
	{
		gp_dtx_read_exit();
		statement->inside = false;
	}
	gp_snapshots_free(statement->snapshots);
	dtx_statements = list_delete_ptr(dtx_statements, statement);
	pfree(statement);
}

/*
 * The statements that an error stopped leave the gate: the abort of the
 * transaction releases no lock of it.  The abort of a subtransaction
 * keeps the pin of the statement that goes on: its reads stay on one
 * state, and the end of that statement ends the pin
 */
static void
gp_dtx_statements_exit(bool keep_pin)
{
	ListCell   *lc;

	foreach(lc, dtx_statements)
	{
		GpDtxStatement *statement = lfirst(lc);

		if (keep_pin && statement == dtx_pin_owner)
			continue;
		if (statement->inside)
		{
			gp_dtx_read_exit();
			statement->inside = false;
		}
		if (statement->coordinator != NULL)
		{
			UnregisterSnapshotFromOwner(statement->coordinator,
										TopTransactionResourceOwner);
			statement->coordinator = NULL;
		}
	}

	/* The transactions of a pin end with the statement that asked for them */
	if (dtx_pin_owner != NULL && !keep_pin)
	{
		gp_pins_end("ROLLBACK");
		dtx_pin_owner = NULL;
	}
}

static void
gp_dtx_statements_clear(bool keep_pin)
{
	GpDtxStatement *statement;

	while (dtx_statements != NIL)
	{
		statement = linitial(dtx_statements);
		if (keep_pin && statement == dtx_pin_owner)
			break;
		gp_snapshots_free(statement->snapshots);
		dtx_statements = list_delete_ptr(dtx_statements, statement);
		pfree(statement);
	}
	if (dtx_statements == NIL)
	{
		list_free(dtx_statements);
		dtx_statements = NIL;
	}
}

/*
 * A transaction with a transaction snapshot pins the state of the cluster
 * at its explicit BEGIN and leaves the gate at once.  A transaction that
 * is not a block cannot: distributed access in one is refused below
 */
void
gp_dtx_xact_snapshot(void)
{
	if (!IsolationUsesXactSnapshot() || dtx_xact_pinned ||
		gp_role != GP_ROLE_COORDINATOR)
		return;
	gp_dtx_read_enter();
	PG_TRY();
	{
		gp_dtx_xact_pin(false);
	}
	PG_CATCH();
	{
		gp_dtx_read_exit();
		PG_RE_THROW();
	}
	PG_END_TRY();
	dtx_xact_pinned = true;
	gp_dtx_read_exit();
}

/*
 * A transaction of READ COMMITTED takes a transaction snapshot when it
 * sends its first command to the segments inside a block.  The segments
 * start a REPEATABLE READ transaction under the gate, and the coordinator
 * takes its snapshot under the same gate and turns into a transaction of
 * REPEATABLE READ from that moment: every later statement of it reads
 * that state on the segments and on the coordinator, whatever the others
 * commit, and needs the gate no more.  Before, a read after a write of
 * the transaction held the gate to its end, and a commit beside a long
 * read waited for the read.
 *
 * The snapshot manager of the server answers the snapshot of a
 * transaction of REPEATABLE READ from one structure, and takes it again
 * only in READ COMMITTED: the snapshot of the coordinator is taken here,
 * under the gate, and the level of the transaction changes after it.  The
 * statement that writes registered a copy of an older snapshot of its
 * own: it reads through that copy, the way a statement of READ COMMITTED
 * does.
 *
 * A statement outside a block is one transaction alone: it keeps the
 * snapshot of its statement.  A transaction that reached the segments
 * before keeps the way it began
 */
static void
gp_dtx_write_pin(void)
{
	MemoryContext oldcontext;

	if (dtx_xact_pinned || ndispatched > 0 || !IsTransactionBlock() ||
		IsolationUsesXactSnapshot() || gp_role != GP_ROLE_COORDINATOR)
		return;

	gp_dtx_read_enter();
	PG_TRY();
	{
		gp_dtx_xact_pin(true);

		/* The snapshot lives on the owner of the transaction */
		oldcontext = MemoryContextSwitchTo(TopMemoryContext);
		dtx_xact_registered = RegisterSnapshotOnOwner(GetTransactionSnapshot(),
													  TopTransactionResourceOwner);
		MemoryContextSwitchTo(oldcontext);
		XactIsoLevel = XACT_REPEATABLE_READ;
	}
	PG_CATCH();
	{
		gp_dtx_read_exit();
		PG_RE_THROW();
	}
	PG_END_TRY();
	dtx_xact_pinned = true;
	gp_dtx_read_exit();
}

static void
gp_dtx_xact_release(void)
{
	/* The transaction ends: its snapshot goes before the owner of it does */
	if (dtx_xact_registered != NULL)
	{
		UnregisterSnapshotFromOwner(dtx_xact_registered,
									TopTransactionResourceOwner);
		dtx_xact_registered = NULL;
	}
	dtx_xact_pinned = false;
}

static void
gp_dtx_require_xact_snapshot(void)
{
	if (IsolationUsesXactSnapshot() && !dtx_xact_pinned)
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("distributed access in a transaction with a transaction snapshot requires an explicit BEGIN"),
				errhint("Use BEGIN or START TRANSACTION before accessing distributed tables."));
}

static void
gp_dispatch_executor_end(QueryDesc *queryDesc)
{
	gp_dtx_statement_end(queryDesc->estate);
	if (prev_executor_end)
		prev_executor_end(queryDesc);
	else
		standard_ExecutorEnd(queryDesc);
}

static void
gp_connections_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
		case XACT_EVENT_PARALLEL_PRE_COMMIT:
			gp_dtx_xact_release();
			if (diverged)
				ereport(ERROR,
						errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("cannot commit a transaction whose DDL the segments have lost"),
						errdetail("A subtransaction that sent DDL to the segments was rolled back, or a connection to a segment was closed."),
						errhint("Roll back the whole transaction."));
			gp_connections_prepare();
			if (prepared_any)
			{
				/*
				 * The distributed snapshot: from the moment the gate is
				 * the exclusive one to the moment the segments all hear
				 * COMMIT PREPARED, no query may take its snapshots on
				 * the segments, or it would see the transaction on some
				 * of them only.  The gate is entered before the segments
				 * prepare, so a query that arrives while they prepare
				 * waits already
				 */
				gp_dtx_exclusive_enter();
				dtx_held = true;
				INJECTION_POINT("gp-after-prepare-transaction", NULL);
			}
			break;
		case XACT_EVENT_PRE_PREPARE:
			gp_dtx_xact_release();
			if (diverged || ndispatched > 0)
				ereport(ERROR,
						errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("cannot PREPARE a transaction that has sent DDL to the segments"));
			break;
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PARALLEL_COMMIT:
			if (prepared_any)
			{
				INJECTION_POINT("gp-before-commit-prepared", NULL);
				gp_connections_finish(psprintf("COMMIT PREPARED %s",
											   quote_literal_cstr(gid)),
									  GP_FINISH_PREPARED);
			}
			if (dtx_held)
			{
				gp_dtx_exclusive_exit();
				dtx_held = false;
			}
			break;
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
			gp_connections_abort();
			gp_connections_finish("ROLLBACK", GP_FINISH_IN_XACT);
			if (prepared_any)
				gp_connections_finish(psprintf("ROLLBACK PREPARED %s",
											   quote_literal_cstr(gid)),
									  GP_FINISH_PREPARED);
			if (dtx_held)
			{
				gp_dtx_exclusive_exit();
				dtx_held = false;
			}
			break;
		default:
			break;
	}

	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_PARALLEL_COMMIT ||
		event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT ||
		event == XACT_EVENT_PREPARE)
	{
		/* Holders live in TopMemoryContext until this explicit cleanup */
		ndispatched = 0;
		subxact_marks = NIL;
		diverged = false;
		prepared_any = false;
		copy_segments = NULL;
		copy_nsegments = 0;
		gp_dtx_statements_exit(false);
		gp_dtx_statements_clear(false);
		gp_xact_keepers_free();
		dtx_xact_pinned = false;
		dtx_xact_counted = false;
		dtx_xact_registered = NULL;
		dtx_gate_inside = 0;

	}
}

static void
gp_connections_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
								SubTransactionId parentSubid, void *arg)
{
	MemoryContext oldcontext;

	switch (event)
	{
		case SUBXACT_EVENT_START_SUB:
			oldcontext = MemoryContextSwitchTo(TopTransactionContext);
			subxact_marks = lcons_int(ndispatched, subxact_marks);
			MemoryContextSwitchTo(oldcontext);
			break;
		case SUBXACT_EVENT_COMMIT_SUB:
			if (subxact_marks != NIL)
				subxact_marks = list_delete_first(subxact_marks);
			break;
		case SUBXACT_EVENT_ABORT_SUB:
			gp_connections_abort();
			if (subxact_marks != NIL)
			{
				if (ndispatched > linitial_int(subxact_marks))
					diverged = true;
				subxact_marks = list_delete_first(subxact_marks);
			}
			/* The gates of the aborted statements: the surviving scans
			 * register again on their next call */
			gp_dtx_statements_exit(true);
			gp_dtx_statements_clear(true);
			break;
		default:
			break;
	}
}

/*
 * Follow the transactions of the coordinator; called from _PG_init()
 */
void
gp_dispatch_init(void)
{
	RegisterShmemCallbacks(&gp_dispatch_shmem_callbacks);
	RegisterXactCallback(gp_connections_xact_callback, NULL);
	RegisterSubXactCallback(gp_connections_subxact_callback, NULL);
	prev_executor_end = ExecutorEnd_hook;
	ExecutorEnd_hook = gp_dispatch_executor_end;
}

/*
 * Close the connections to segments that are not in segments any more
 */
static void
gp_connections_forget(const GpSegment *segments, int nsegments)
{
	HASH_SEQ_STATUS status;
	GpConnection *entry;

	if (connections == NULL)
		return;

	hash_seq_init(&status, connections);
	while ((entry = hash_seq_search(&status)) != NULL)
	{
		bool		known = false;

		for (int i = 0; i < nsegments && !known; i++)
			known = segments[i].segment_id == entry->segment_id;
		if (!known)
			gp_connection_close(entry);
	}
}

/* Whether a connection names an option already */
static bool
gp_net_named(const char **keywords, int n, const char *name)
{
	for (int i = 0; i < n; i++)
		if (strcmp(keywords[i], name) == 0)
			return true;
	return false;
}

/*
 * The options of the network that every connection to another node of the
 * cluster takes, appended to the keywords and the values of the
 * connection, which hold GP_NET_OPTIONS entries past their own.  A connect
 * gives up after gp.connect_timeout seconds.  A connection that stays idle
 * asks the node to answer after gp.keepalive_idle seconds, and fails when
 * three probes ten seconds apart get no answer: a node that stopped
 * answering fails a statement in a minute, where the system on its own can
 * wait hours.  An option the connection names already stays.  Returns the
 * length of the arrays, for the caller to end them
 */
int
gp_net_options(const char **keywords, const char **values, int n)
{
	static char	timeout[16];
	static char	idle[16];

	if (!gp_net_named(keywords, n, "connect_timeout"))
	{
		snprintf(timeout, sizeof(timeout), "%d", gp_connect_timeout);
		keywords[n] = "connect_timeout";
		values[n] = timeout;
		n++;
	}
	if (gp_keepalive_idle > 0 &&
		!gp_net_named(keywords, n, "keepalives_idle"))
	{
		snprintf(idle, sizeof(idle), "%d", gp_keepalive_idle);
		keywords[n] = "keepalives_idle";
		values[n] = idle;
		n++;
		keywords[n] = "keepalives_interval";
		values[n] = "10";
		n++;
		keywords[n] = "keepalives_count";
		values[n] = "3";
		n++;
	}

	return n;
}

/* A new connection to a segment, as the session user.  NULL, with the
 * message of the failure, where the segment does not answer */
static PGconn *
gp_connect_segment(const GpSegment *segment, const char **message)
{
	const char *keywords[6 + GP_NET_OPTIONS + 1] = {"host", "port", "dbname",
		"user", "application_name", "client_encoding"};
	const char *values[6 + GP_NET_OPTIONS];
	char		port[12];
	PGconn	   *conn;

	snprintf(port, sizeof(port), "%d", segment->port);
	values[0] = segment->host;
	values[1] = port;
	values[2] = get_database_name(MyDatabaseId);
	values[3] = GetConfigOptionResetString("session_authorization");
	values[4] = "gp coordinator";
	values[5] = GetDatabaseEncodingName();
	keywords[gp_net_options(keywords, values, 6)] = NULL;

	conn = libpqsrv_connect_params_start(keywords, values, false);
	if (conn != NULL)
		PQsetNoticeReceiver(conn, libpqsrv_notice_receiver,
							"received message from a segment");
	libpqsrv_connect_complete(conn, wait_event_connect);
	if (PQstatus(conn) != CONNECTION_OK)
	{
		*message = pchomp(PQerrorMessage(conn));
		libpqsrv_disconnect(conn);
		return NULL;
	}
	return conn;
}

/*
 * The connection of the session to a segment, opened if there is none or
 * the one there is cannot be used.  NULL, with the message of the
 * failure, where the segment does not answer
 */
static GpConnection *
gp_connection_try_open(const GpSegment *segment, const char **message)
{
	GpConnection *entry;
	PGconn	   *conn;

	*message = NULL;
	if (connections == NULL)
	{
		HASHCTL		ctl;

		ctl.keysize = sizeof(int);
		ctl.entrysize = sizeof(GpConnection);
		connections = hash_create("gp connections", 16, &ctl,
							  HASH_ELEM | HASH_BLOBS);
		wait_event_connect = WaitEventExtensionNew("GpConnect");
		wait_event_result = WaitEventExtensionNew("GpResult");
	}

	entry = hash_search(connections, &segment->segment_id, HASH_FIND, NULL);
	if (entry != NULL)
	{
		if (strcmp(entry->host, segment->host) == 0 &&
			entry->port == segment->port &&
			PQstatus(entry->conn) == CONNECTION_OK)
		{
			/*
			 * A query of a statement that failed before its rows were read
			 * may still hold its results here, so read them before the
			 * connection serves again
			 */
			gp_connection_drain(entry);
			return entry;
		}
		gp_connection_close(entry);
	}

	conn = gp_connect_segment(segment, message);
	if (conn == NULL)
		return NULL;

	entry = hash_search(connections, &segment->segment_id, HASH_ENTER, NULL);
	strlcpy(entry->host, segment->host, sizeof(entry->host));
	entry->port = segment->port;
	entry->conn = conn;
	entry->busy = false;
	entry->pinned = false;
	entry->xact_pin = false;
	entry->in_xact = false;
	entry->prepared = false;
	entry->settings = NULL;
	entry->settings_len = 0;
	return entry;
}

/* The connection of the session to a segment: a segment that does not
 * answer fails the statement */
static GpConnection *
gp_connection_open(const GpSegment *segment)
{
	GpConnection *entry;
	const char *message;

	entry = gp_connection_try_open(segment, &message);
	if (entry == NULL)
		ereport(ERROR,
				errcode(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
				errmsg("could not connect to segment %d at %s:%d",
					   segment->segment_id, segment->host, segment->port),
				errdetail_internal("%s", message));
	return entry;
}

/*
 * The connection of the session to a segment
 */
PGconn *
gp_connection_get(const GpSegment *segment)
{
	return gp_connection_open(segment)->conn;
}

/*
 * Whether the segments get a setting of the session
 */
static bool
gp_setting_synced(const struct config_generic *var, bool superuser)
{
	if (var->context != PGC_USERSET &&
		!(var->context == PGC_SUSET && superuser))
		return false;

	/* Not from the configuration of the server: segments have their own */
	switch (var->source)
	{
		case PGC_S_GLOBAL:
		case PGC_S_DATABASE:
		case PGC_S_USER:
		case PGC_S_DATABASE_USER:
		case PGC_S_CLIENT:
		case PGC_S_SESSION:
			break;
		default:
			return false;
	}

	/*
	 * Settings of a transaction or of the session user, which the connection
	 * keeps getting back; the identity of the session is not a setting here
	 */
	if (var->flags & GUC_NO_RESET_ALL)
		return false;

	/* The connection sets these itself */
	if (strcmp(var->name, "application_name") == 0 ||
		strcmp(var->name, "client_encoding") == 0 ||
		strncmp(var->name, "gp.", 3) == 0)
		return false;

	return true;
}

static int
gp_setting_cmp(const void *a, const void *b)
{
	return strcmp((*(struct config_generic *const *) a)->name,
				  (*(struct config_generic *const *) b)->name);
}

/*
 * The settings of the session that the segments get, as "name\0value\0"
 * pairs in a fixed order.  The pair "role", when the commands run as
 * another user than the one that logged in, carries that user: SET ROLE,
 * SET SESSION AUTHORIZATION and a SECURITY DEFINER function all change it,
 * and a segment runs its command as the same user, so that objects get the
 * same owner and a command of a role (CREATE ROLE gives the creator the
 * ADMIN membership) takes the same path everywhere.
 */
static void
gp_settings_collect(StringInfo settings)
{
	int			nvars;
	struct config_generic **vars = get_guc_variables(&nvars);
	struct config_generic **synced = palloc_array(struct config_generic *, nvars);
	int			nsynced = 0;
	bool		superuser = superuser_arg(GetSessionUserId());

	for (int i = 0; i < nvars; i++)
		if (gp_setting_synced(vars[i], superuser))
			synced[nsynced++] = vars[i];
	qsort(synced, nsynced, sizeof(*synced), gp_setting_cmp);

	for (int i = 0; i < nsynced; i++)
	{
		char	   *value = ShowGUCOption(synced[i], true);

		appendBinaryStringInfo(settings, synced[i]->name,
							   strlen(synced[i]->name) + 1);
		appendBinaryStringInfo(settings, value, strlen(value) + 1);
	}
	pfree(synced);

	{
		const char *effective = GetUserNameFromId(GetUserId(), false);

		if (strcmp(effective,
				   GetConfigOptionResetString("session_authorization")) != 0)
		{
			appendBinaryStringInfo(settings, "role", strlen("role") + 1);
			appendBinaryStringInfo(settings, effective, strlen(effective) + 1);
		}
	}
}

static bool
gp_settings_has(const char *settings, int len, const char *name)
{
	for (const char *p = settings; p < settings + len;)
	{
		if (strcmp(p, name) == 0)
			return true;
		p += strlen(p) + 1;		/* name */
		p += strlen(p) + 1;		/* value */
	}
	return false;
}

/* Append a setting name, quoting each part of a name like "myapp.x" */
static void
gp_append_setting_name(StringInfo buf, const char *name)
{
	char	   *copy = pstrdup(name);
	char	   *part = copy;

	for (char *dot; (dot = strchr(part, '.')) != NULL; part = dot + 1)
	{
		*dot = '\0';
		appendStringInfo(buf, "%s.", quote_identifier(part));
	}
	appendStringInfoString(buf, quote_identifier(part));
	pfree(copy);
}

/*
 * The command that gives a connection the settings wanted: RESET of those
 * it has got but are not wanted any more, set_config() of the others, which
 * parses a list like search_path as SET does.  NULL if it has them already.
 *
 * The role comes off first, so that the settings run as the user that
 * logged in and may reset what only a superuser can, and back last, as the
 * user the commands of the session run as.
 */
static char *
gp_settings_command(const GpConnection *entry, const StringInfo wanted)
{
	StringInfoData cmd;
	const char *sent = entry->settings ? entry->settings : "";
	bool		first = true;

	if (entry->settings_len == wanted->len &&
		memcmp(sent, wanted->data, wanted->len) == 0)
		return NULL;

	initStringInfo(&cmd);

	/* The settings run as the user that logged in, not as the role before */
	appendStringInfoString(&cmd, "RESET role; ");

	/* After a rollback, start from the settings of the server */
	if (entry->settings_len < 0)
		appendStringInfoString(&cmd, "RESET ALL; ");

	for (const char *p = sent; p < sent + Max(entry->settings_len, 0);)
	{
		const char *name = p;

		p += strlen(p) + 1;
		p += strlen(p) + 1;
		if (strcmp(name, "role") == 0 ||
			gp_settings_has(wanted->data, wanted->len, name))
			continue;
		appendStringInfoString(&cmd, "RESET ");
		gp_append_setting_name(&cmd, name);
		appendStringInfoString(&cmd, "; ");
	}
	for (const char *p = wanted->data; p < wanted->data + wanted->len;)
	{
		const char *name = p;
		const char *value = (p += strlen(p) + 1);

		p += strlen(p) + 1;
		if (strcmp(name, "role") == 0)
			continue;
		appendStringInfo(&cmd, "%s pg_catalog.set_config(%s, %s, false)",
						 first ? "SELECT" : ",",
						 quote_literal_cstr(name), quote_literal_cstr(value));
		first = false;
	}

	/* The role last, as the user the commands of the session run as */
	for (const char *p = wanted->data; p < wanted->data + wanted->len;)
	{
		const char *name = p;
		const char *value = (p += strlen(p) + 1);

		p += strlen(p) + 1;
		if (strcmp(name, "role") != 0)
			continue;
		appendStringInfo(&cmd, "%s pg_catalog.set_config('role', %s, false)",
						 first ? "SELECT" : ",",
						 quote_literal_cstr(value));
		first = false;
	}
	return cmd.data;
}

static void
gp_settings_remember(GpConnection *entry, const StringInfo settings)
{
	if (entry->settings != NULL)
		pfree(entry->settings);
	entry->settings = MemoryContextAlloc(TopMemoryContext,
										 Max(settings->len, 1));
	memcpy(entry->settings, settings->data, settings->len);
	entry->settings_len = settings->len;
}

/*
 * Send each connection its command, none for NULL, then wait for all, so
 * the segments work in parallel
 */
static PGresult **
gp_dispatch_wait(GpConnection **entries, int nsegments, char **commands)
{
	PGresult  **results = palloc0_array(PGresult *, nsegments);

	for (int i = 0; i < nsegments; i++)
		if (commands[i] != NULL)
			entries[i]->busy = PQsendQuery(entries[i]->conn, commands[i]);
	for (int i = 0; i < nsegments; i++)
	{
		if (!entries[i]->busy)
			continue;
		results[i] = libpqsrv_get_result_last(entries[i]->conn,
											  wait_event_result);
		entries[i]->busy = false;
	}

	return results;
}

/*
 * Report the failure of the first segment by number, once all have
 * answered, at elevel; what says what the commands do, NULL for a command of
 * the user.  Connections that broke are closed.
 */
static void
gp_dispatch_check(const GpSegment *segments, GpConnection **entries,
				  int nsegments, char **commands, PGresult **results,
				  const char *what, int elevel)
{
	int			failed = -1;

	for (int i = 0; i < nsegments && failed < 0; i++)
	{
		ExecStatusType status;

		if (commands[i] == NULL)
			continue;
		status = results[i] ? PQresultStatus(results[i]) : PGRES_FATAL_ERROR;
		if (status != PGRES_COMMAND_OK && status != PGRES_TUPLES_OK &&
			status != PGRES_COPY_IN)
			failed = i;
	}

	if (failed >= 0)
	{
		const GpSegment *segment = &segments[failed];
		PGresult   *res = results[failed];
		int			code = ERRCODE_CONNECTION_FAILURE;
		char	   *primary = NULL;
		char	   *detail = NULL;
		char	   *hint = NULL;
		char	   *context;
		bool		broken;

		if (res != NULL)
		{
			char	   *sqlstate = PQresultErrorField(res, PG_DIAG_SQLSTATE);
			char	   *field;

			if (sqlstate != NULL && strlen(sqlstate) == 5)
				code = MAKE_SQLSTATE(sqlstate[0], sqlstate[1], sqlstate[2],
									 sqlstate[3], sqlstate[4]);
			if ((field = PQresultErrorField(res, PG_DIAG_MESSAGE_PRIMARY)))
				primary = pstrdup(field);
			if ((field = PQresultErrorField(res, PG_DIAG_MESSAGE_DETAIL)))
				detail = pstrdup(field);
			if ((field = PQresultErrorField(res, PG_DIAG_MESSAGE_HINT)))
				hint = pstrdup(field);
		}
		broken = res == NULL || PQstatus(entries[failed]->conn) != CONNECTION_OK;
		if (broken)
			detail = primary ? primary :
				pchomp(PQerrorMessage(entries[failed]->conn));

		/* A broken connection is no use any more */
		for (int i = 0; i < nsegments; i++)
			if (PQstatus(entries[i]->conn) != CONNECTION_OK)
				gp_connection_close(entries[i]);

		if (broken)
		{
			ereport(elevel,
					errcode(ERRCODE_CONNECTION_FAILURE),
					errmsg("lost the connection to segment %d at %s:%d",
						   segment->segment_id, segment->host, segment->port),
					errdetail_internal("%s", detail));
			return;
		}
		/*
		 * errcontext() is a comma expression: no use in a conditional one.
		 * The number tells the segment; its address would make the message
		 * differ between clusters.
		 */
		context = psprintf("%s%ssegment %d", what ? what : "",
						   what ? " on " : "", segment->segment_id);
		ereport(elevel,
				errcode(code),
				errmsg_internal("%s", primary),
				detail ? errdetail_internal("%s", detail) : 0,
				hint ? errhint("%s", hint) : 0,
				errcontext("%s", context));
	}
}

/*
 * Send each connection its command, none for NULL, then wait for all, so
 * the segments work in parallel.  If a segment fails, report the error of
 * the first one by number once all have answered.
 */
static PGresult **
gp_dispatch(const GpSegment *segments, GpConnection **entries, int nsegments,
			char **commands, const char *what)
{
	PGresult  **results = gp_dispatch_wait(entries, nsegments, commands);

	gp_dispatch_check(segments, entries, nsegments, commands, results, what,
					  ERROR);
	return results;
}

/*
 * Connections to all segments, or to the segment `only` if it is not 0,
 * with the settings of the session
 */
static int
gp_connections_ready(GpSegment **segments, GpConnection ***entries, int only)
{
	int			nsegments;
	char	  **commands;
	PGresult  **results;
	StringInfoData settings;

	nsegments = gp_segments_get(segments);
	gp_connections_forget(*segments, nsegments);
	if (only != 0)
	{
		int			pos = -1;

		for (int i = 0; i < nsegments && pos < 0; i++)
			if ((*segments)[i].segment_id == only)
				pos = i;
		if (pos < 0)
			ereport(ERROR,
					errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					errmsg("segment %d is not registered", only));
		(*segments)[0] = (*segments)[pos];
		nsegments = 1;
	}
	*entries = palloc_array(GpConnection *, nsegments);
	for (int i = 0; i < nsegments; i++)
		(*entries)[i] = gp_connection_open(&(*segments)[i]);

	/*
	 * The settings go in a command of their own: in one with the command of
	 * the user, they would make it a transaction block, where CREATE DATABASE
	 * and the like cannot run.
	 */
	initStringInfo(&settings);
	gp_settings_collect(&settings);
	commands = palloc_array(char *, nsegments);
	for (int i = 0; i < nsegments; i++)
		commands[i] = gp_settings_command((*entries)[i], &settings);
	results = gp_dispatch(*segments, *entries, nsegments, commands,
						  "setting the parameters of the session");
	for (int i = 0; i < nsegments; i++)
	{
		if (commands[i] != NULL)
			gp_settings_remember((*entries)[i], &settings);
		PQclear(results[i]);
	}

	return nsegments;
}

static void gp_dispatch_xact_rows_impl(const char *sql, uint64 *rows,
									 bool user_dml,
									 const char *snapshots);

/*
 * Run a command on all segments in the transactions that follow the
 * transaction of the coordinator, opening them if needed
 */
void
gp_dispatch_xact(const char *sql)
{
	gp_dispatch_xact_rows_impl(sql, NULL, false, NULL);
}

/* User DML, unlike maintenance DDL, needs a transaction-wide snapshot */
void
gp_dispatch_xact_rows(const char *sql, uint64 *rows)
{
	gp_dispatch_xact_rows_impl(sql, rows, true, NULL);
}

/*
 * User DML whose fragments move rows between the segments: attach the
 * statement snapshots to every fragment, so its motions read the same
 * state as its own scans
 */
void
gp_dispatch_xact_rows_snapshots(const char *sql, uint64 *rows,
								const char *snapshots)
{
	gp_dispatch_xact_rows_impl(sql, rows, true, snapshots);
}

/*
 * Open a remote transaction with the isolation of the coordinator
 */
static const char *
gp_xact_begin(void)
{
	if (XactIsoLevel == XACT_SERIALIZABLE)
		return "BEGIN ISOLATION LEVEL SERIALIZABLE";
	if (XactIsoLevel == XACT_REPEATABLE_READ)
		return "BEGIN ISOLATION LEVEL REPEATABLE READ";
	return "BEGIN";
}

static char *
gp_xact_begin_str(void)
{
	return psprintf("%s; SELECT 1", gp_xact_begin());
}

/*
 * Send a command in the transaction of the coordinator, and set the number
 * of the rows the segments changed, as the command tags of them say
 */
static void
gp_dispatch_xact_rows_impl(const char *sql, uint64 *rows, bool user_dml,
						   const char *snapshots)
{
	GpSegment  *segments;
	GpConnection **entries;
	int			nsegments;
	char	  **commands;
	PGresult  **results;
	bool		fresh = true;

	gp_dispatches_bump();
	if (user_dml)
		gp_dtx_require_xact_snapshot();
	gp_pins_yield();
	gp_dtx_write_pin();
	gp_xact_writers();
	nsegments = gp_connections_ready(&segments, &entries, 0);
	commands = palloc_array(char *, nsegments);
	results = palloc0_array(PGresult *, nsegments);
	for (int i = 0; i < nsegments; i++)
	{
		if (snapshots != NULL)
			commands[i] = psprintf(
				"%sSELECT gp.attach_statement_snapshots('%s'); %s",
				entries[i]->in_xact ? "" : "BEGIN; ",
				snapshots, sql);
		else
			commands[i] = entries[i]->in_xact ? unconstify(char *, sql) :
				psprintf("%s; %s", gp_xact_begin(), sql);

		/* Whether this statement begins the transaction of the segment */
		fresh = fresh && !entries[i]->in_xact;
		entries[i]->in_xact = true;
		entries[i]->xact_pin = false;
	}
	ndispatched++;

	/*
	 * A statement whose rows move begins the transactions of the segments
	 * with the snapshots of the statement and nothing else: the first
	 * statement of a transaction imports a snapshot, and every reader of
	 * the statement reads through them from then on.  The gate was needed
	 * until this moment alone, so the statement leaves it before its own
	 * command runs, and a load of many rows holds back no commit.  A
	 * transaction that began before keeps the snapshots its own statements
	 * took: there the statement runs in one command, as before, and
	 * stays in the gate to its end
	 */
	if (snapshots != NULL && fresh)
	{
		char	  **begins = palloc_array(char *, nsegments);

		for (int i = 0; i < nsegments; i++)
			begins[i] = psprintf(
				"BEGIN; SELECT gp.attach_statement_snapshots('%s');",
				snapshots);
		results = gp_dispatch(segments, entries, nsegments, begins,
							  "attaching the snapshots of the statement");
		for (int i = 0; i < nsegments; i++)
			PQclear(results[i]);
		gp_dtx_holders_leave();
		for (int i = 0; i < nsegments; i++)
			commands[i] = unconstify(char *, sql);
	}

	results = gp_dispatch(segments, entries, nsegments, commands, NULL);
	for (int i = 0; i < nsegments; i++)
	{
		if (rows != NULL && results[i] != NULL &&
			PQresultStatus(results[i]) == PGRES_COMMAND_OK)
			*rows += strtoull(PQcmdTuples(results[i]), NULL, 10);
		PQclear(results[i]);
	}
}

/*
 * Start COPY ... FROM STDIN on all segments, or on the segment `only` if it
 * is not 0, in the transactions that follow the transaction of the
 * coordinator, and return the segments.
 * gp_copy_send() then sends the data, and gp_copy_close() ends the COPY.
 * The connections stay busy until then, so an abort cancels the COPY.
 */
int
gp_copy_open(const char *sql, int only, GpSegment **segments)
{
	GpConnection **entries;
	int			nsegments;
	char	  **commands;
	PGresult  **results;

	gp_dispatches_bump();
	gp_dtx_require_xact_snapshot();
	gp_pins_yield();
	gp_dtx_write_pin();
	gp_xact_writers();
	nsegments = gp_connections_ready(segments, &entries, only);
	commands = palloc_array(char *, nsegments);
	results = palloc0_array(PGresult *, nsegments);
	for (int i = 0; i < nsegments; i++)
	{
		commands[i] = entries[i]->in_xact ? NULL : unconstify(char *, gp_xact_begin());
		entries[i]->in_xact = true;
		entries[i]->xact_pin = false;
	}
	ndispatched++;
	results = gp_dispatch(*segments, entries, nsegments, commands, NULL);
	for (int i = 0; i < nsegments; i++)
		PQclear(results[i]);

	for (int i = 0; i < nsegments; i++)
	{
		commands[i] = unconstify(char *, sql);
		entries[i]->busy = PQsendQuery(entries[i]->conn, sql);
	}
	for (int i = 0; i < nsegments; i++)
		if (entries[i]->busy)
			results[i] = libpqsrv_get_result(entries[i]->conn,
											 wait_event_result);
	gp_dispatch_check(*segments, entries, nsegments, commands, results,
					  "starting COPY", ERROR);

	copy_segments = *segments;
	copy_nsegments = nsegments;
	return nsegments;
}

/*
 * Send data of a COPY to a segment
 */
void
gp_copy_send(int segment_id, const char *data, int len)
{
	GpConnection *entry = hash_search(connections, &segment_id, HASH_FIND, NULL);

	if (entry == NULL)
		ereport(ERROR,
				errcode(ERRCODE_CONNECTION_FAILURE),
				errmsg("no connection to segment %d", segment_id));
	if (PQputCopyData(entry->conn, data, len) != 1)
		ereport(ERROR,
				errcode(ERRCODE_CONNECTION_FAILURE),
				errmsg("lost the connection to segment %d at %s:%d",
					   segment_id, entry->host, entry->port),
				errdetail_internal("%s", pchomp(PQerrorMessage(entry->conn))));
}

/*
 * End the COPY on all segments, and wait for them to apply the data
 */
void
gp_copy_close(void)
{
	int			n = copy_nsegments;
	GpConnection **entries = palloc_array(GpConnection *, n);
	char	  **commands = palloc_array(char *, n);
	PGresult  **results = palloc0_array(PGresult *, n);

	for (int i = 0; i < n; i++)
	{
		entries[i] = hash_search(connections, &copy_segments[i].segment_id,
								 HASH_FIND, NULL);
		if (entries[i] == NULL)
			ereport(ERROR,
					errcode(ERRCODE_CONNECTION_FAILURE),
					errmsg("no connection to segment %d",
						   copy_segments[i].segment_id));
		commands[i] = "COPY";
	}
	for (int i = 0; i < n; i++)
		if (PQputCopyEnd(entries[i]->conn, NULL) != 1)
			commands[i] = NULL;
	for (int i = 0; i < n; i++)
	{
		if (commands[i] == NULL)
			continue;
		results[i] = libpqsrv_get_result_last(entries[i]->conn,
											  wait_event_result);
		entries[i]->busy = false;
	}

	/* A segment that could not end the COPY is a lost connection */
	for (int i = 0; i < n; i++)
		if (commands[i] == NULL)
			commands[i] = "COPY";
	gp_dispatch_check(copy_segments, entries, n, commands, results,
					  "copying data", ERROR);

	for (int i = 0; i < n; i++)
		PQclear(results[i]);
	copy_segments = NULL;
	copy_nsegments = 0;
}

/* A query that runs on the segments, and its rows in the order of segments */
struct GpQuery
{
	GpSegment  *segments;
	int			nsegments;
	int			current;		/* the segment whose rows come now */
	PGresult  **first;			/* the first result of each segment, which
								 * gp_query_start() took under the lock of the
								 * distributed snapshot */
	bool		attached;		/* the statement snapshots were attached */
	bool	   *local;			/* per segment: a transaction the query began
								 * itself and must commit */
};

/*
 * Start a query on all segments, or on the segment `only` if it is not 0,
 * each on its connection; they run at once.  The rows come in the binary
 * format, one in a result, by gp_query_next(), until it returns NULL.  A
 * connection serves one query at a time, so the caller reads all rows
 * before it runs another command on the segments.  A connection in a
 * transaction of the coordinator runs it there and sees what the
 * transaction has written.
 */
GpQuery *
gp_query_start(const char *sql, int only, GpSnapshots *snapshots,
			   const char *setup)
{
	GpQuery    *query = palloc0_object(GpQuery);
	GpConnection **entries;

	gp_dispatches_bump();
	gp_dtx_require_xact_snapshot();
	query->nsegments = gp_connections_ready(&query->segments, &entries, only);
	if (dtx_pin_owner != NULL)
		for (int i = 0; i < query->nsegments; i++)
			if (!entries[i]->pinned)
				ereport(ERROR,
						errcode(ERRCODE_CONNECTION_FAILURE),
						errmsg("segment %d has no snapshot of the statement",
							   query->segments[i].segment_id),
						errhint("The segment joined or answered after the statement took its snapshots. Run the statement again."));
	query->first = palloc0_array(PGresult *, query->nsegments);
	query->local = palloc0_array(bool, query->nsegments);

	PG_TRY();
	{

	/* A transaction snapshot must be the same on every later statement */
	if (IsolationUsesXactSnapshot())
	{
		char	  **commands = palloc_array(char *, query->nsegments);
		PGresult  **results;
		bool		begin = false;

		for (int i = 0; i < query->nsegments; i++)
		{
			if (entries[i]->in_xact)
			{
				commands[i] = NULL;
				continue;
			}

			/*
			 * The transactions began at the BEGIN of the coordinator: a
			 * segment without one was down or came back since, and reads
			 * another state than the transaction
			 */
			if (dtx_xact_pinned)
				ereport(ERROR,
						errcode(ERRCODE_CONNECTION_FAILURE),
						errmsg("segment %d has no snapshot of the transaction",
							   query->segments[i].segment_id),
						errhint("The segment was down at the BEGIN of the transaction, or came back after it. Run the transaction again."));
			commands[i] = unconstify(char *, gp_xact_begin());
			entries[i]->in_xact = true;
			begin = true;
		}
		if (begin)
		{
			results = gp_dispatch(query->segments, entries, query->nsegments,
								  commands, "beginning a transaction");
			ndispatched++;
			for (int i = 0; i < query->nsegments; i++)
				PQclear(results[i]);
		}
		else if (dtx_xact_pinned && !dtx_xact_counted)
		{
			/* The statements after this read take the transaction for one
			 * that reached the segments, as when this read began their
			 * transactions */
			ndispatched++;
			dtx_xact_counted = true;
		}
	}

	/* A fragment with motions reads through interconnect workers, which
	 * import the statement snapshots.  Attach the map to the fragment
	 * itself, in its transaction, so its own scans see the same state:
	 * either inside the transaction of the coordinator, or in a local
	 * transaction the query begins and commits itself. */
	if (snapshots != NULL)
	{
		char	   *attach = pstrdup("SELECT set_config('gp.requester_segment', "
									 "gp.segment_id()::text, false)");

		/*
		 * The fragment answers the segment that runs it: the session opens
		 * with its own number in the setting, and a pull of the fragment
		 * keeps the filters that rode into its plans reading the asker
		 */

		/* The settings of the query live in its transaction */
		if (setup != NULL && setup[0] != '\0')
			attach = psprintf("%s; %s", attach, setup);

		attach = psprintf("%s; SELECT gp.attach_statement_snapshots('%s')",
						  attach, gp_snapshots_serialize(snapshots));

		query->attached = true;
		for (int i = 0; i < query->nsegments; i++)
		{
			PGconn	   *conn = entries[i]->conn;
			const char *command = attach;
			PGresult   *res;

			/*
			 * A pinned connection is in its transaction already, and
			 * keeps it to the end of the statement
			 */
			if (!entries[i]->in_xact && !entries[i]->pinned)
			{
				/*
				 * The fragment of a read query runs read-only, the way
				 * the interconnect workers ran their fragments: a write
				 * hidden behind an immutable function must not slip
				 * through
				 */
				command = psprintf("BEGIN READ ONLY; %s", attach);
				query->local[i] = true;
			}
			if (!PQsendQuery(conn, command))
				ereport(ERROR,
						errcode(ERRCODE_CONNECTION_FAILURE),
						errmsg("lost the connection to segment %d at %s:%d",
							   query->segments[i].segment_id,
							   query->segments[i].host,
							   query->segments[i].port),
						errdetail_internal("%s", pchomp(PQerrorMessage(conn))));
			while ((res = libpqsrv_get_result(conn, wait_event_result)) != NULL)
			{
				if (PQresultStatus(res) != PGRES_COMMAND_OK &&
					PQresultStatus(res) != PGRES_TUPLES_OK)
					ereport(ERROR,
							errcode(ERRCODE_CONNECTION_FAILURE),
							errmsg("could not attach the statement snapshots on segment %d",
								   query->segments[i].segment_id),
							errdetail_internal("%s",
											   pchomp(PQresultErrorMessage(res))));
				PQclear(res);
			}
		}
	}

	for (int i = 0; i < query->nsegments; i++)
	{
		PGconn	   *conn = entries[i]->conn;

		entries[i]->busy = PQsendQueryParams(conn, sql, 0, NULL, NULL, NULL,
											 NULL, 1);
		if (!entries[i]->busy || !PQsetSingleRowMode(conn))
			ereport(ERROR,
					errcode(ERRCODE_CONNECTION_FAILURE),
					errmsg("lost the connection to segment %d at %s:%d",
						   query->segments[i].segment_id,
						   query->segments[i].host, query->segments[i].port),
					errdetail_internal("%s", pchomp(PQerrorMessage(conn))));
	}

	/*
	 * The distributed snapshot: a query that reads the segments takes its
	 * snapshots while no transaction commits on them, so every segment
	 * either sees a distributed transaction in full or not at all.  The
	 * first result of a segment tells that its snapshot is taken.
	 */
	for (int i = 0; i < query->nsegments; i++)
	{
		GpConnection *entry = hash_search(connections,
										  &query->segments[i].segment_id,
										  HASH_FIND, NULL);

		/* The gate is entered already: this wait takes its cancel */
		query->first[i] = libpqsrv_get_result(entry->conn,
											  wait_event_result);
	}
	}
	PG_CATCH();
	{
		gp_query_end(query, true);
		PG_RE_THROW();
	}
	PG_END_TRY();
	return query;
}

/*
 * Read the results a query still holds on the connection, until libpq
 * considers it idle again.  A query that an error stopped before its rows
 * were read keeps them, and libpq refuses another command on a connection
 * that has them, with "another command is already in progress": the caller
 * of gp_query_next() stopped at the error, so the results of the other
 * segments, and the error itself, wait here.  Reads nothing on a
 * connection that serves no query.
 */
static void
gp_connection_drain(GpConnection *entry)
{
	PGresult   *res;

	if (!entry->busy)
		return;
	while ((res = libpqsrv_get_result(entry->conn, wait_event_result)) != NULL)
		PQclear(res);
	entry->busy = false;
}

/*
 * End the query of the statement.  On the success path the segments have
 * answered already: drain what they still hold, and end the local
 * transactions that gp_query_start() began for the statement snapshots,
 * for an unfinished query would keep its connection out of libpq's idle
 * state and leave its segments in a transaction the pool does not know
 * about.  On the error path a segment may keep a query nobody waits
 * for, one the drain would wait for forever: the busy queries of the
 * statement are cancelled first, and their answers, the errors, are
 * drained like the rest.
 */
void
gp_query_end(GpQuery *query, bool cancel)
{
	if (query == NULL)
		return;

	PG_TRY();
	{
		/* On the error path a segment may keep a query nobody waits for,
		 * and the drain would wait for it forever: every busy query of
		 * the statement is cancelled first, and the drain then reads
		 * every answer, its error included */
		if (cancel)
			for (int i = 0; i < query->nsegments; i++)
			{
				GpConnection *entry;

				entry = hash_search(connections,
									&query->segments[i].segment_id,
									HASH_FIND, NULL);
				if (entry != NULL && entry->busy)
					(void) libpqsrv_cancel(entry->conn,
										   TimestampTzPlusSeconds(GetCurrentTimestamp(),
																  GP_CANCEL_TIMEOUT));
			}
	}
	PG_CATCH();
	{
		FlushErrorState();
	}
	PG_END_TRY();

	PG_TRY();
	{
		for (int i = 0; i < query->nsegments; i++)
		{
			GpConnection *entry;
			PGresult   *res;

			entry = hash_search(connections, &query->segments[i].segment_id,
								HASH_FIND, NULL);
			if (entry == NULL)
				continue;
			gp_connection_drain(entry);
			if (!query->local[i])
				continue;
			query->local[i] = false;
			if (PQsendQuery(entry->conn, "COMMIT"))
				while ((res = libpqsrv_get_result(entry->conn,
												  wait_event_result)) != NULL)
					PQclear(res);
		}
	}
	PG_CATCH();
	{
		FlushErrorState();
	}
	PG_END_TRY();
}

/*
 * Wait until one of the connections that still stream holds data, and read
 * every connection that does: the queries of the segments keep streaming
 * all the same, so no query stalls on a socket full of rows while the
 * backend reads another.  done marks the connections whose results are all
 * read; a null connection counts as read.  The connections whose sockets
 * the wait has read are reported in fired, to fetch their results while
 * the data stands ready
 */
void
gp_connections_wait(const GpSegment *segments, PGconn **conns,
					const bool *done, bool *fired, int nsegments,
					uint32 wait_event_info)
{
	WaitEventSet *wes = CreateWaitEventSet(CurrentResourceOwner,
										   nsegments + 2);
	WaitEvent  *events = palloc_array(WaitEvent, nsegments + 2);
	int			nevents;

	if (fired != NULL)
		MemSet(fired, 0, nsegments * sizeof(bool));

	/* The postmaster dying ends the statement at once */
	AddWaitEventToSet(wes, WL_EXIT_ON_PM_DEATH, PGINVALID_SOCKET, NULL, NULL);

	/* An interrupt wakes the drain before any socket does */
	AddWaitEventToSet(wes, WL_LATCH_SET, PGINVALID_SOCKET, MyLatch, NULL);
	for (int i = 0; i < nsegments; i++)
	{
		if (done[i] || conns[i] == NULL)
			continue;
		AddWaitEventToSet(wes, WL_SOCKET_READABLE, PQsocket(conns[i]),
						  NULL, (void *) (intptr_t) i);
	}
	nevents = WaitEventSetWait(wes, -1, events, nsegments + 2,
							   wait_event_info);

	for (int e = 0; e < nevents; e++)
	{
		if ((events[e].events & WL_LATCH_SET) != 0)
		{
			ResetLatch(MyLatch);
			CHECK_FOR_INTERRUPTS();
		}
	}

	for (int e = 0; e < nevents; e++)
	{
		int			i;

		if ((events[e].events & WL_SOCKET_READABLE) == 0)
			continue;
		i = (int) (intptr_t) events[e].user_data;
		if (!PQconsumeInput(conns[i]))
			ereport(ERROR,
					errcode(ERRCODE_CONNECTION_FAILURE),
					errmsg("lost the connection to segment %d at %s:%d",
						   segments[i].segment_id, segments[i].host,
						   segments[i].port),
					errdetail_internal("%s",
									   pchomp(PQerrorMessage(conns[i]))));
		if (fired != NULL)
			fired[i] = true;
	}

	FreeWaitEventSet(wes);
	pfree(events);
}

/*
 * The next row of a query as a result, to be cleared by the caller, or NULL
 * when all segments are done.  The rows of a segment come whole, in the
 * order of the segments, while the queries of the segments left stream all
 * the same: when one holds no row ready, the wait reads every connection
 * that has data, so no segment stalls on a socket full of rows while the
 * coordinator reads another
 */
PGresult *
gp_query_next(GpQuery *query)
{
	while (query->current < query->nsegments)
	{
		const GpSegment *segment = &query->segments[query->current];
		GpConnection *entry = hash_search(connections, &segment->segment_id,
										  HASH_FIND, NULL);
		PGresult   *res;
		char	   *command = "SELECT";

		if (entry == NULL)
			ereport(ERROR,
					errcode(ERRCODE_CONNECTION_FAILURE),
					errmsg("no connection to segment %d", segment->segment_id));

		if (query->first[query->current] != NULL)
		{
			/* The result that gp_query_start() took under the lock */
			res = query->first[query->current];
			query->first[query->current] = NULL;
		}
		else if (!PQisBusy(entry->conn))
		{
			/* The next result of the query stands ready in libpq */
			res = PQgetResult(entry->conn);
			if (res == NULL)
			{
				/* All results of the segment are read */
				if (PQstatus(entry->conn) == CONNECTION_BAD)
					ereport(ERROR,
							errcode(ERRCODE_CONNECTION_FAILURE),
							errmsg("lost the connection to segment %d at %s:%d",
								   segment->segment_id, segment->host,
								   segment->port),
							errdetail_internal("%s",
											   pchomp(PQerrorMessage(entry->conn))));
				entry->busy = false;
				query->current++;
				continue;
			}
		}
		else
		{
			/*
			 * The query of the segment holds no result ready yet.  The
			 * queries of the segments left keep streaming all the same:
			 * wait until one of their connections has data, and read
			 * every connection that does
			 */
			PGconn	  **conns = palloc_array(PGconn *, query->nsegments);
			bool	   *done = palloc_array(bool, query->nsegments);

			for (int i = 0; i < query->nsegments; i++)
			{
				GpConnection *next = hash_search(connections,
												 &query->segments[i].segment_id,
												 HASH_FIND, NULL);

				conns[i] = next != NULL ? next->conn : NULL;
				done[i] = i < query->current;
			}
			gp_connections_wait(query->segments, conns, done, NULL,
								query->nsegments, wait_event_result);
			continue;
		}

		switch (PQresultStatus(res))
		{
			case PGRES_SINGLE_TUPLE:
				return res;
			case PGRES_TUPLES_OK:
				PQclear(res);
				continue;
			default:
				gp_dispatch_check(segment, &entry, 1, &command, &res,
								  "reading rows", ERROR);
				elog(ERROR, "unexpected result of a query on segment %d",
					 segment->segment_id);
		}
	}

	return NULL;
}

/* How many segments the query runs on */
int
gp_query_nsegments(GpQuery *query)
{
	return query->nsegments;
}

/* The segment whose row gp_query_next() hands out now */
int
gp_query_row_segment(GpQuery *query)
{
	return query->segments[query->current].segment_id;
}

/* Run a command on all segments, and drop its results */
static void
gp_dispatch_same(const GpSegment *segments, GpConnection **entries,
				 int nsegments, const char *sql, const char *what)
{
	char	  **commands = palloc_array(char *, nsegments);
	PGresult  **results;

	for (int i = 0; i < nsegments; i++)
		commands[i] = unconstify(char *, sql);
	results = gp_dispatch(segments, entries, nsegments, commands, what);
	for (int i = 0; i < nsegments; i++)
		PQclear(results[i]);
}

/* Close all connections, as their segments may keep settings of a command */
static void
gp_connections_close_all(void)
{
	HASH_SEQ_STATUS status;
	GpConnection *entry;

	if (connections == NULL)
		return;

	hash_seq_init(&status, connections);
	while ((entry = hash_seq_search(&status)) != NULL)
		gp_connection_close(entry);
}

/*
 * Run a command that cannot run in a transaction block on all segments,
 * each in a transaction of its own.  The OIDs of the coordinator, if any,
 * and the leave to create objects go in a command before and are reset in
 * one after.  If a segment fails, undo, if not NULL, runs on the segments
 * that did not, and the failure is an ERROR, or a WARNING with
 * GP_NONXACT_WARN.  After a failure the connections are closed, which ends
 * what the segments keep of the command.
 */
void
gp_dispatch_nonxact(const char *sql, const char *oids, const char *undo,
					int flags)
{
	GpSegment  *segments;
	GpConnection **entries;
	int			nsegments;
	StringInfoData setup;
	StringInfoData cleanup;

	initStringInfo(&setup);
	initStringInfo(&cleanup);
	if (oids != NULL && oids[0] != '\0')
	{
		appendStringInfo(&setup, "SET gp.dispatch_oids_session = on; SET gp.dispatch_oids = %s",
						 quote_literal_cstr(oids));
		appendStringInfoString(&cleanup,
							   "RESET gp.dispatch_oids; RESET gp.dispatch_oids_session");
	}
	if (flags & GP_NONXACT_LOCAL_DDL)
	{
		appendStringInfo(&setup, "%sSET gp.allow_local_ddl = on",
						 setup.len > 0 ? "; " : "");
		appendStringInfo(&cleanup, "%sRESET gp.allow_local_ddl",
						 cleanup.len > 0 ? "; " : "");
	}

	nsegments = gp_connections_ready(&segments, &entries, 0);

	PG_TRY();
	{
		char	  **commands = palloc_array(char *, nsegments);
		PGresult  **results;
		bool		failed = false;

		if (setup.len > 0)
			gp_dispatch_same(segments, entries, nsegments, setup.data,
							 "setting the parameters of the command");

		for (int i = 0; i < nsegments; i++)
			commands[i] = unconstify(char *, sql);
		results = gp_dispatch_wait(entries, nsegments, commands);

		for (int i = 0; i < nsegments; i++)
			if (results[i] == NULL ||
				PQresultStatus(results[i]) != PGRES_COMMAND_OK)
				failed = true;

		if (failed)
		{
			if (undo != NULL)
			{
				char	  **undos = palloc0_array(char *, nsegments);
				PGresult  **undone;
				bool		any = false;

				for (int i = 0; i < nsegments; i++)
					if (results[i] != NULL &&
						PQresultStatus(results[i]) == PGRES_COMMAND_OK)
					{
						undos[i] = unconstify(char *, undo);
						any = true;
					}
				if (any)
				{
					undone = gp_dispatch_wait(entries, nsegments, undos);
					for (int i = 0; i < nsegments; i++)
					{
						if (undos[i] == NULL)
							continue;
						if (undone[i] == NULL ||
							PQresultStatus(undone[i]) != PGRES_COMMAND_OK)
							ereport(WARNING,
									errcode(ERRCODE_CONNECTION_FAILURE),
									errmsg("could not undo the command on segment %d at %s:%d",
										   segments[i].segment_id,
										   segments[i].host, segments[i].port),
									errdetail_internal("%s", pchomp(PQerrorMessage(entries[i]->conn))),
									errhint("Run %s there.", undo));
					}
				}
			}
			gp_dispatch_check(segments, entries, nsegments, commands, results,
							  NULL, (flags & GP_NONXACT_WARN) ? WARNING : ERROR);
			gp_connections_close_all();
		}
		else
		{
			for (int i = 0; i < nsegments; i++)
				PQclear(results[i]);
			if (cleanup.len > 0)
				gp_dispatch_same(segments, entries, nsegments, cleanup.data,
								 "resetting the parameters of the command");
		}
	}
	PG_CATCH();
	{
		gp_connections_close_all();
		PG_RE_THROW();
	}
	PG_END_TRY();
}

/*
 * gp.exec_on_all(sql): run a command on all segments at once, and return
 * the command status of each.  Each segment runs it in a transaction of
 * its own, so a rollback on the coordinator does not undo it, unless the
 * transaction of the coordinator has sent DDL to the segment already: then
 * the command runs in that transaction.  If a segment fails, the error of
 * the first one by number is reported after all have answered.
 */
Datum
gp_exec_on_all(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	char	   *sql = text_to_cstring(PG_GETARG_TEXT_PP(0));
	GpSegment  *segments;
	int			nsegments;
	GpConnection **entries;
	char	  **commands;
	PGresult  **results;

	InitMaterializedSRF(fcinfo, 0);
	gp_pins_yield();
	gp_xact_writers();
	nsegments = gp_connections_ready(&segments, &entries, 0);

	commands = palloc_array(char *, nsegments);
	for (int i = 0; i < nsegments; i++)
	{
		/* In the transaction of a segment the command writes in it */
		if (entries[i]->in_xact)
			entries[i]->xact_pin = false;
		commands[i] = sql;
	}
	results = gp_dispatch(segments, entries, nsegments, commands, NULL);

	for (int i = 0; i < nsegments; i++)
	{
		Datum		values[2];
		bool		nulls[2] = {0};

		values[0] = Int32GetDatum(segments[i].segment_id);
		values[1] = CStringGetTextDatum(PQcmdStatus(results[i]));
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc,
							 values, nulls);
		PQclear(results[i]);
	}
	return (Datum) 0;
}

/*
 * Stop the server of the node the function runs on: the pid of the
 * postmaster is the first line of its postmaster.pid, and a SIGINT is the
 * fast stop, the same that pg_ctl -m fast sends.  The superuser alone, for
 * the function stops the server of every session on the node
 */
PG_FUNCTION_INFO_V1(gp_stop_node);

Datum
gp_stop_node(PG_FUNCTION_ARGS)
{
	char	   *pidfile = psprintf("%s/postmaster.pid", DataDir);
	FILE	   *file;
	char		line[64];
	long		pid = 0;

	if (!superuser())
		ereport(ERROR,
				errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				errmsg("only a superuser can stop a node"));

	file = AllocateFile(pidfile, "r");
	if (file == NULL)
		ereport(ERROR,
				errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				errmsg("the node is not running"));
	if (fgets(line, sizeof(line), file) != NULL)
		pid = strtol(line, NULL, 10);
	FreeFile(file);
	if (pid <= 1)
		ereport(ERROR,
				errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				errmsg("the node is not running"));

	(void) MemoryContextSwitchTo(TopMemoryContext);
	ereport(LOG,
			errmsg("the node stops by the request of the session %d",
				   MyProcPid));
	kill(pid, SIGINT);
	PG_RETURN_TEXT_P(cstring_to_text("stopping"));
}

/*
 * Stop the server of a segment by its number: the statement that stops the
 * node is dispatched to it, and the loss of the connection on the way back
 * is the success, for the node is going away
 */
PG_FUNCTION_INFO_V1(gp_stop_segment);

Datum
gp_stop_segment(PG_FUNCTION_ARGS)
{
	int			segment_id = PG_GETARG_INT32(0);
	GpQuery    *query;
	PGresult   *res;
	MemoryContext oldcontext;

	if (!superuser())
		ereport(ERROR,
				errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				errmsg("only a superuser can stop a node"));
	if (segment_id <= 0)
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("the coordinator has no number: stop it as an ordinary server"));

	query = gp_query_start("SELECT gp.stop_node()", segment_id, NULL,
						   NULL);

	/*
	 * The answer may come back before the node is down, or the going-away
	 * node may take its answer and the connection instead: both mean the
	 * statement was dispatched.  Anything else is an error of its own and
	 * is thrown again
	 */
	oldcontext = CurrentMemoryContext;

	PG_TRY();
	{
		while ((res = gp_query_next(query)) != NULL)
		{
			if (!PQgetisnull(res, 0, 0))
				elog(NOTICE, "%s", PQgetvalue(res, 0, 0));
			PQclear(res);
		}
	}
	PG_CATCH();
	{
		ErrorData  *err;

		/* A catch block runs in ErrorContext, which CopyErrorData refuses */
		MemoryContextSwitchTo(oldcontext);
		err = CopyErrorData();

		if (err->sqlerrcode != ERRCODE_ADMIN_SHUTDOWN &&
			err->sqlerrcode != ERRCODE_CONNECTION_FAILURE &&
			err->sqlerrcode != ERRCODE_CONNECTION_DOES_NOT_EXIST)
		{
			FlushErrorState();
			PG_RE_THROW();
		}
		FlushErrorState();
	}
	PG_END_TRY();

	PG_RETURN_TEXT_P(cstring_to_text("stopping"));
}
