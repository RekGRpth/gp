/* -------------------------------------------------------------------------
 *
 * fragment.c
 *		The serialized fragment of a query and the statement snapshots
 *
 * The pull of a motion carries the fragment of the peer as the serialized
 * plan of the marker query, and gp.fragment_exec executes it in an ordinary
 * session of the peer, where gp.attach_statement_snapshots brings the
 * snapshots of the statement in.  The map of the snapshots lives as long as
 * the transaction of the backend that attached it.
 *
 * Copyright (c) 2026, Georgy Shelkovy
 * Licensed under the PostgreSQL License, see LICENSE
 *
 * IDENTIFICATION
 *		contrib/gp/fragment.c
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/htup_details.h"
#include "access/xact.h"
#include "common/hashfn.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include <limits.h>

#include "miscadmin.h"
#include "nodes/readfuncs.h"
#include "optimizer/cost.h"
#include "optimizer/planner.h"
#include "parser/analyze.h"
#include "parser/parser.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"

#include "gp.h"

/* The statement snapshots of the last attached map of this backend */
static GpSnapshots * gp_fragment_current_snapshots = NULL;

#define GP_FRAGMENT_MAX_SNAPSHOTS 1024

GpSnapshots *
gp_fragment_snapshots(void)
{
	return gp_fragment_current_snapshots;
}

/*
 * The statement snapshots live as long as the transaction of the backend
 * that attached them: the exported tokens die with the holders of the
 * statement, and a later transaction must not read a stale map
 */
static bool gp_fragment_snapshots_callback_registered = false;

static void
gp_fragment_snapshots_xact_cb(XactEvent event, void *arg)
{
	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_PARALLEL_COMMIT ||
		event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT ||
		event == XACT_EVENT_PREPARE)
	{
		if (gp_fragment_current_snapshots != NULL)
		{
			gp_snapshots_free(gp_fragment_current_snapshots);
			gp_fragment_current_snapshots = NULL;
		}
	}
}

/*
 * Parse the "segment:name" pairs of gp_snapshots_serialize() into a map.
 * The names hold hexadecimal characters and hyphens only, and the segments
 * are under 10^10, so no quoting is possible inside the text.
 */
static GpSnapshots *
gp_fragment_snapshots_parse(const char *map)
{
	GpSnapshots *snapshots;
	const char *pos = map;
	int			count = 1;
	MemoryContext oldcontext;

	while (*pos != '\0')
	{
		if (*pos == ';')
			count++;
		pos++;
	}
	if (count > GP_FRAGMENT_MAX_SNAPSHOTS)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("too many statement snapshots")));

	/* The map outlives the command that attached it: backend lifetime */
	oldcontext = MemoryContextSwitchTo(TopMemoryContext);
	snapshots = palloc0(sizeof(*snapshots));
	snapshots->count = count;
	snapshots->entries = palloc0_array(GpSnapshotEntry, count);
	pos = map;
	for (int i = 0; i < count; i++)
	{
		const char *end;
		long		segment_id;

		end = pos + strspn(pos, "0123456789");
		if (end == pos || *end != ':')
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("invalid statement snapshots map")));
		segment_id = strtol(pos, NULL, 10);
		if (segment_id > INT_MAX)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("invalid segment number in the statement snapshots map")));
		snapshots->entries[i].segment_id = (int) segment_id;
		pos = end + 1;
		end = pos + strspn(pos, "0123456789abcdefABCDEF-");
		if (end == pos || (*end != ';' && *end != '\0'))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("invalid statement snapshots map")));
		snapshots->entries[i].name = pnstrdup(pos, end - pos);
		if (*end == '\0')
		{
			if (i != count - 1)
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("invalid statement snapshots map")));
			break;
		}
		pos = end + 1;
	}
	MemoryContextSwitchTo(oldcontext);
	return snapshots;
}

/*
 * Attach the statement snapshots to this backend, so a fragment dispatched
 * over libpq reads the same distributed state as its nested pulls: while the
 * transaction has not read anything, it also imports the export of its own
 * segment; under a transaction snapshot the earlier statements already fixed
 * the state, so only the pulls need the map.
 */
PG_FUNCTION_INFO_V1(gp_attach_statement_snapshots);

Datum
gp_attach_statement_snapshots(PG_FUNCTION_ARGS)
{
	char	   *map = text_to_cstring(PG_GETARG_TEXT_PP(0));
	GpSnapshots *snapshots;

	if (gp_role != GP_ROLE_SEGMENT)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("gp.attach_statement_snapshots runs on a segment only")));

	snapshots = gp_fragment_snapshots_parse(map);

	if (!FirstSnapshotSet)
	{
		const char *name = NULL;

		for (int i = 0; i < snapshots->count; i++)
			if (snapshots->entries[i].segment_id == gp_segment_id)
				name = snapshots->entries[i].name;
		if (name == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("no snapshot for segment %d in the statement snapshots",
							gp_segment_id)));
		XactIsoLevel = XACT_REPEATABLE_READ;
		ImportSnapshot(name);
	}

	if (gp_fragment_current_snapshots != NULL)
		gp_snapshots_free(gp_fragment_current_snapshots);
	gp_fragment_current_snapshots = snapshots;

	if (!gp_fragment_snapshots_callback_registered)
	{
		RegisterXactCallback(gp_fragment_snapshots_xact_cb, NULL);
		gp_fragment_snapshots_callback_registered = true;
	}
	PG_RETURN_VOID();
}

/*
 * The plan of the marker query, serialized: the fragments travel as plans,
 * never as SQL text, so a peer executes what the planner of the asking side
 * chose, not what its own planner would choose now
 */
char *
gp_fragment_plan(const char *sql)
{
	PlannedStmt *stmt;
	RawStmt    *raw = linitial(pg_parse_query(sql));
	Query	   *query = parse_analyze_fixedparams(raw, sql, NULL, 0, NULL);
	bool		old = gp_gather_fragment(true);

	PG_TRY();
	{
		stmt = standard_planner(query, sql, 0, NULL, NULL);
	}
	PG_FINALLY();
	{
		gp_gather_fragment(old);
	}
	PG_END_TRY();
	return nodeToString(stmt);
}

/*
 * The plan of a fragment, planned with the nested loops and the sorts of
 * the aggregates disabled: the estimates of a partial query run at the
 * selectivities of the default and land at units where the answer counts
 * in hundred-thousands, and for units the planner of the join picks the
 * nested loops, whose inner scan reads the share of the table whole per
 * pair, and the aggregate the planner picks is the sorted one, whose sort
 * absorbs the whole answer of the join before the first interrupt of the
 * segment.  The hash join and the hash aggregate answer the real size and
 * answer a cancel between their batches
 */
char *
gp_fragment_plan_nosort(const char *sql)
{
	PlannedStmt *stmt;
	RawStmt    *raw = linitial(pg_parse_query(sql));
	Query	   *query = parse_analyze_fixedparams(raw, sql, NULL, 0, NULL);
	bool		old = gp_gather_fragment(true);
	bool		oldsort = enable_sort;
	bool		oldnl = enable_nestloop;

	PG_TRY();
	{
		enable_sort = false;
		enable_nestloop = false;
		stmt = standard_planner(query, sql, 0, NULL, NULL);
	}
	PG_FINALLY();
	{
		enable_sort = oldsort;
		enable_nestloop = oldnl;
		gp_gather_fragment(old);
	}
	PG_END_TRY();
	return nodeToString(stmt);
}

/*
 * The name of a column of the answer of a fragment in the list of the
 * columns of the function that returns record: the name of the attribute,
 * its position where the attribute has no name, and its position again
 * where an earlier column carries the same name — the list names every
 * column once, and a join of two references to one CTE answers two
 * columns of one name
 */
const char *
gp_fragment_col_name(TupleDesc tupdesc, int col)
{
	Form_pg_attribute att = TupleDescAttr(tupdesc, col);
	const char *name = NameStr(att->attname);

	if (name[0] == '\0')
		return psprintf("gp_col%d", col + 1);
	for (int i = 0; i < col; i++)
	{
		if (strncmp(NameStr(TupleDescAttr(tupdesc, i)->attname), name,
					NAMEDATALEN) == 0)
			return psprintf("gp_col%d", col + 1);
	}
	return quote_identifier(name);
}

/*
 * The identity of the statement whose definitions wrap here: the hash of
 * the text of the statement and the moment of its planning.  The keys of
 * the spooled answers of the definitions ride on it, so the executions of
 * one definition of one statement meet one key.
 */
static char gp_stmt_ident[33];

void
gp_stmt_ident_set(const char *query_string)
{
	uint64		h;

	/*
	 * A planning that nests in the machinery of a statement — the probe
	 * queries of a broadcast reach the hook while one already runs —
	 * belongs to the statement it nests in: the identity of the statement
	 * stands
	 */
	if (gp_bcast_busy)
		return;
	if (query_string != NULL)
		h = hash_any_extended((const unsigned char *) query_string,
							  (int) strlen(query_string), 0);
	else
		h = (uint64) GetCurrentTimestamp();
	h = hash_any_extended((const unsigned char *) &h, sizeof(h),
						  (uint64) GetCurrentTimestamp());
	snprintf(gp_stmt_ident, sizeof(gp_stmt_ident), "%016" PRIx64, h);
}

/*
 * Wrap the serialized plan of a definition fragment for its pull: the
 * prefix names the key of the spooled answer — the identity of the
 * statement and the canonical SQL of the definition, which is the deparse
 * the fragment was planned from, one text for every reader of the
 * definition.  The peer spools the answer under the key, and a repeated
 * execution of one definition of one statement reads it.  Without the
 * spool, or without an identity — a definition built by a planning that
 * named no statement — the serialization rides alone
 */
char *
gp_def_wrap(const char *canonical_sql, const char *serialized)
{
	uint64		h;

	if (!gp_def_spool || gp_stmt_ident[0] == '\0')
		return pstrdup(serialized);
	h = hash_any_extended((const unsigned char *) canonical_sql,
						  (int) strlen(canonical_sql),
						  (uint64) strtoull(gp_stmt_ident, NULL, 16));
	return psprintf("gpdef:%016" PRIx64 ":%s", h, serialized);
}
