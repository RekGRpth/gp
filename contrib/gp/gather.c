/* -------------------------------------------------------------------------
 *
 * gather.c
 *		SELECT from a distributed table: all rows to the coordinator
 *
 * The table on the coordinator holds no rows, and the rows are on the
 * segments.  The hook of the paths of a relation puts a custom scan,
 * GpGather, in place of every path to a distributed table; the planner
 * plans the rest, the joins, the aggregates and the sorts, on the
 * coordinator as it would for any table.  GpGather sends a serialized scan to all segments and reads their binary
 * rows into a tuplestore, from which the rows go up the plan.  The conditions
 * of the query and the projection run on the coordinator, so what comes is
 * always correct, if not always cheap.  A replicated table has all its rows on
 * every segment, so only one of them is asked.
 *
 * A clean read goes over the interconnect under the lock of the distributed
 * snapshot.  A segment that the transaction of the coordinator has written to
 * instead answers on its dispatched libpq connection, so it shows those writes.
 * FOR UPDATE and TABLESAMPLE on a distributed table are refused.
 *
 * Copyright (c) 2026, Georgy Shelkovy
 * Licensed under the PostgreSQL License, see LICENSE
 *
 * IDENTIFICATION
 *		contrib/gp/gather.c
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"

#include "executor/spi.h"

#include "access/table.h"
#include "access/xact.h"
#include "catalog/pg_class.h"
#include "catalog/pg_namespace_d.h"
#include "catalog/pg_type.h"
#include "commands/explain_format.h"
#include "commands/explain_state.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/pathnodes.h"
#include "nodes/value.h"
#include <math.h>
#include "access/cmptype.h"
#include "catalog/pg_type_d.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/cost.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "optimizer/restrictinfo.h"
#include "utils/builtins.h"
#include "lib/binaryheap.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/tuplestore.h"
#include "utils/syscache.h"
#include "utils/typcache.h"

#include "gp.h"

/* The cost of the trip to the segments, before the first row */
#define GP_GATHER_STARTUP_COST 100.0

/* A row from the segments costs more than one of a table */
#define GP_GATHER_ROW_COST_FACTOR 10.0

/*
 * The size a distributed table is guessed at while no ANALYZE has run: the
 * copy on the coordinator is empty and says nothing about the cluster, and
 * a gather priced at a row puts a nested loop over a re-read of the whole
 * table
 */
#define GP_GATHER_DEFAULT_PAGES 1000
#define GP_GATHER_DEFAULT_ROWS 100000.0

static set_rel_pathlist_hook_type prev_set_rel_pathlist = NULL;
static bool fragment_plan = false;

/* Let a fragment for a segment have an ordinary scan, not another gather */
bool
gp_gather_fragment(bool enable)
{
	bool		old = fragment_plan;

	fragment_plan = enable;
	return old;
}

typedef struct GpGatherState
{
	CustomScanState css;
	char	   *sql;
	bool		replicated;
	int			only;			/* the segment all the rows live on, 0 if not */
	bool		inherit;
	Tuplestorestate *store;		/* all rows, once read */
	int		   *starts;			/* the first row of every share of the store */
	int		   *segs;			/* the segment of every share */
	int			nshares;
	int			local_rows;		/* the share of the coordinator, first in the store */
	int			row;			/* the rows handed out of the store */
	List	   *sortkeys;		/* one list per key: attno, desc, nulls first, type, collation; NIL when the gather does not merge */
	Tuplestorestate **stores;	/* one sorted store per segment */
	int		   *storesegs;		/* the segment of every store */
	int			nstores;
	binaryheap *heap;			/* the segment whose next row is the next answer */
	TupleTableSlot **peeks;		/* the unemitted next row of every store */
} GpGatherState;

static void gp_gather_append_order(StringInfoData *sql, List *sortkeys,
								   Oid relid);
static char *gp_gather_sql_rel(Relation rel, bool inh, bool filtered,
							  Bitmapset *needed);
static int	gp_gather_merge_heap_cmp(Datum a, Datum b, void *arg);

static Node *gp_gather_create_state(CustomScan *cscan);

static const CustomScanMethods gp_gather_plan_methods = {
	.CustomName = "GpGather",
	.CreateCustomScanState = gp_gather_create_state,
};


/*
 * A dispatched connection is still needed to see this transaction's writes.
 */
static void
gp_gather_load_libpq(GpGatherState *state)
{
	ScanState  *ss = &state->css.ss;
	TupleDesc	tupdesc = RelationGetDescr(ss->ss_currentRelation);
	int			natts = tupdesc->natts;
	int		   *colmap = palloc_array(int, natts);
	FmgrInfo   *recv = palloc0_array(FmgrInfo, natts);
	Oid		   *ioparam = palloc_array(Oid, natts);
	int			ncols = 0;
	TupleTableSlot *loadslot;
	MemoryContext rowcxt;
	GpQuery    *query;
	PGresult   *res;
	int			only = 0;
	Snapshot	coordinator;

	for (int i = 0; i < natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);
		Oid			recvfn;

		if (att->attisdropped)
			continue;
		getTypeBinaryInputInfo(att->atttypid, &recvfn, &ioparam[i]);
		fmgr_info(recvfn, &recv[i]);
		colmap[ncols++] = i;
	}

	state->store = tuplestore_begin_heap(true, false, work_mem);
	loadslot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsVirtual);
	rowcxt = AllocSetContextCreate(CurrentMemoryContext, "gather row",
								   ALLOCSET_DEFAULT_SIZES);

	if (state->replicated)
	{
		GpSegment  *segments;
		int			n = gp_segments_get(&segments);

		if (n == 0)
			ereport(ERROR,
					errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					errmsg("the cluster has no segments"));
		only = segments[MyProcPid % n].segment_id;
	}
	else if (state->only != 0)
	{
		only = state->only;
	}

	/*
	 * The merge of the sorted gathers works over libpq too: the query of
	 * every segment is its own sorted answer (the ORDER BY and the LIMIT
	 * of the query are in the SQL), the segments are read one after
	 * another into their own stores, and the gather hands out the rows in
	 * the order of the query
	 */
	if (state->sortkeys != NIL)
	{
		GpSegment  *segments;
		int			nsegments = gp_segments_get(&segments);
		int			count = only != 0 ? 1 : nsegments;

		if (nsegments == 0)
			ereport(ERROR,
					errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					errmsg("the cluster has no segments"));
		state->nstores = 0;
		state->stores = palloc_array(Tuplestorestate *, count);
		state->peeks = palloc_array(TupleTableSlot *, count);
		state->storesegs = palloc_array(int, count);
		for (int si = 0; si < count; si++)
		{
			int			target = only != 0 ? only : segments[si].segment_id;

			state->stores[state->nstores] =
				tuplestore_begin_heap(true, false, work_mem);
			state->storesegs[state->nstores] = target;
			query = gp_query_start(state->sql, target, NULL, NULL);
			while ((res = gp_query_next(query)) != NULL)
			{
				MemoryContext oldcontext;

				if (PQnfields(res) != ncols)
					ereport(ERROR,
							errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("a segment returned %d columns, but table \"%s\" has %d",
								   PQnfields(res),
								   RelationGetRelationName(ss->ss_currentRelation),
								   ncols));

				ExecClearTuple(loadslot);
				oldcontext = MemoryContextSwitchTo(rowcxt);
				for (int i = 0; i < natts; i++)
				{
					loadslot->tts_values[i] = (Datum) 0;
					loadslot->tts_isnull[i] = true;
				}
				for (int c = 0; c < ncols; c++)
				{
					int			i = colmap[c];
					StringInfoData buf;

					if (PQgetisnull(res, 0, c))
						continue;

					/* libpq ends every value with a zero byte, as the receive functions expect */
					buf.data = PQgetvalue(res, 0, c);
					buf.len = PQgetlength(res, 0, c);
					buf.maxlen = buf.len + 1;
					buf.cursor = 0;
					loadslot->tts_values[i] = ReceiveFunctionCall(&recv[i], &buf,
																 ioparam[i],
																 TupleDescAttr(tupdesc, i)->atttypmod);
					loadslot->tts_isnull[i] = false;
				}
				ExecStoreVirtualTuple(loadslot);
				tuplestore_puttupleslot(state->stores[state->nstores], loadslot);
				MemoryContextSwitchTo(oldcontext);
				MemoryContextReset(rowcxt);
				PQclear(res);
			}
			gp_query_end(query, false);
			state->peeks[state->nstores] =
				MakeSingleTupleTableSlot(tupdesc, &TTSOpsMinimalTuple);
			if (tuplestore_gettupleslot(state->stores[state->nstores], true,
										true, state->peeks[state->nstores]))
				state->nstores++;
			else
			{
				/* An empty store has no slot to peek from either */
				ExecDropSingleTupleTableSlot(state->peeks[state->nstores]);
				tuplestore_end(state->stores[state->nstores]);
				state->stores[state->nstores] = NULL;
			}
		}
		ExecDropSingleTupleTableSlot(loadslot);
		MemoryContextDelete(rowcxt);
		if (state->nstores == 0)
		{
			pfree(state->stores);
			state->stores = NULL;
			pfree(state->peeks);
			state->peeks = NULL;
		}
		else
		{
			/* the heap skips the stores that came back empty */
			state->heap = binaryheap_allocate(state->nstores,
											  gp_gather_merge_heap_cmp, state);
			for (int i = 0; i < state->nstores; i++)
				if (state->stores[i] != NULL)
					binaryheap_add(state->heap, Int32GetDatum(i));
		}
		return;
	}

	/*
	 * The share of the coordinator comes first: the rows of its buckets
	 * live in the copy of the table here, and the gather reads them the
	 * way it reads any rows, as datums of the columns of the table
	 */
	/*
	 * The share of the coordinator reads under the snapshot that goes with
	 * the state the statement pinned, where it pinned one
	 */
	coordinator = gp_dtx_statement_coordinator();
	if (coordinator != NULL)
		PushActiveSnapshot(coordinator);
	if (!state->replicated)
	{
		GpPolicy	policy;
		Relation	rel = ss->ss_currentRelation;

		if (gp_policy_get(rel->rd_id, &policy) &&
			gp_policy_has_coordinator(&policy))
		{
			char	   *localsql = gp_gather_sql_rel(rel, true, false,
													NULL);


			/*
			 * The scan of the copy here must not plan itself a gather of
			 * its own: the flag makes the hooks of the extension let it be
			 */
			gp_local_routing = true;
			PG_TRY();
			{
				if (SPI_connect() != SPI_OK_CONNECT)
					elog(ERROR, "could not read the share of the coordinator");
				if (SPI_execute(localsql, true, 0) != SPI_OK_SELECT)
					elog(ERROR, "could not read the share of the coordinator");
			}
			PG_CATCH();
			{
				gp_local_routing = false;
				SPI_finish();
				PG_RE_THROW();
			}
			PG_END_TRY();
			gp_local_routing = false;
			state->local_rows = SPI_processed;
			state->row = 0;
			for (int k = 0; k < SPI_processed; k++)
			{
				HeapTuple	rt = SPI_tuptable->vals[k];
				TupleDesc	rd = SPI_tuptable->tupdesc;
				MemoryContext oldcontext;

				ExecClearTuple(loadslot);
				oldcontext = MemoryContextSwitchTo(rowcxt);
				for (int i = 0; i < natts; i++)
				{
					loadslot->tts_values[i] = (Datum) 0;
					loadslot->tts_isnull[i] = true;
				}
				for (int c = 0; c < ncols; c++)
				{
					int			i = colmap[c];
					bool		isnull;
					Datum		d = SPI_getbinval(rt, rd, c + 1, &isnull);

					if (!isnull)
					{
						loadslot->tts_values[i] = d;
						loadslot->tts_isnull[i] = false;
					}
				}
				ExecStoreVirtualTuple(loadslot);
				tuplestore_puttupleslot(state->store, loadslot);
				MemoryContextSwitchTo(oldcontext);
				MemoryContextReset(rowcxt);
			}
			SPI_finish();
			(void) gp_local_routing;
		}
	}
	if (coordinator != NULL)
		PopActiveSnapshot();

	query = gp_query_start(state->sql, only, NULL, NULL);
	{
		int			nrows = 0;
		int			nshares = 0;
		int		   *starts = palloc_array(int, gp_query_nsegments(query));
		int		   *segs = palloc_array(int, gp_query_nsegments(query));

		while ((res = gp_query_next(query)) != NULL)
		{
			MemoryContext oldcontext;

			CHECK_FOR_INTERRUPTS();

			if (PQnfields(res) != ncols)
				ereport(ERROR,
						errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("a segment returned %d columns, but table \"%s\" has %d",
							   PQnfields(res),
							   RelationGetRelationName(ss->ss_currentRelation),
							   ncols));

			if (nshares == 0 || segs[nshares - 1] !=
				gp_query_row_segment(query))
			{
				starts[nshares] = nrows;
				segs[nshares] = gp_query_row_segment(query);
				nshares++;
			}

			ExecClearTuple(loadslot);
			oldcontext = MemoryContextSwitchTo(rowcxt);
			for (int i = 0; i < natts; i++)
			{
				loadslot->tts_values[i] = (Datum) 0;
				loadslot->tts_isnull[i] = true;
			}
			for (int c = 0; c < ncols; c++)
			{
				int			i = colmap[c];
				StringInfoData buf;

				if (PQgetisnull(res, 0, c))
					continue;

				/* libpq ends every value with a zero byte, as the receive functions expect */
				buf.data = PQgetvalue(res, 0, c);
				buf.len = PQgetlength(res, 0, c);
				buf.maxlen = buf.len + 1;
				buf.cursor = 0;
				loadslot->tts_values[i] = ReceiveFunctionCall(&recv[i], &buf,
															  ioparam[i],
															  TupleDescAttr(tupdesc, i)->atttypmod);
				loadslot->tts_isnull[i] = false;
			}
			ExecStoreVirtualTuple(loadslot);
			tuplestore_puttupleslot(state->store, loadslot);
			MemoryContextSwitchTo(oldcontext);
			MemoryContextReset(rowcxt);
			PQclear(res);
			nrows++;
		}

		state->starts = starts;
		state->segs = segs;
		state->nshares = nshares;
		state->row = 0;
	}

	ExecDropSingleTupleTableSlot(loadslot);
	MemoryContextDelete(rowcxt);
}

static void
gp_gather_load(GpGatherState *state)
{
	gp_dtx_read_start(state->css.ss.ps.state);
	gp_gather_load_libpq(state);
}

static void
gp_gather_begin(CustomScanState *node, EState *estate, int eflags)
{
	GpGatherState *state = (GpGatherState *) node;
	CustomScan *cscan = (CustomScan *) node->ss.ps.plan;

	state->sql = strVal(linitial(cscan->custom_private));
	state->replicated = boolVal(lsecond(cscan->custom_private));
	state->inherit = boolVal(lthird(cscan->custom_private));
	state->only = intVal(lfourth(cscan->custom_private));
	state->sortkeys = list_length(cscan->custom_private) > 4
		? list_nth(cscan->custom_private, 4)
		: NIL;
}

/* The comparison of the unemitted next rows of two segments: the smaller
 * one is the answer, the way the query order names it */
static int
gp_gather_merge_cmp(TupleTableSlot *a, TupleTableSlot *b, GpGatherState *state)
{
	ListCell   *lc;

	foreach(lc, state->sortkeys)
	{
		List	   *key = lfirst(lc);
		AttrNumber	attno = intVal(linitial(key));
		bool		isnull[2];
		Datum		values[2];
		int			cmp;

		values[0] = slot_getattr(a, attno, &isnull[0]);
		values[1] = slot_getattr(b, attno, &isnull[1]);
		if (isnull[0] || isnull[1])
		{
			if (isnull[0] && isnull[1])
				cmp = 0;
			else if (boolVal(lthird(key)))
				cmp = isnull[0] ? -1 : 1;
			else
				cmp = isnull[0] ? 1 : -1;
		}
		else
		{
			TypeCacheEntry *tce = lookup_type_cache((Oid) intVal(lfourth(key)),
													TYPECACHE_CMP_PROC_FINFO);

			cmp = DatumGetInt32(FunctionCall2Coll(&tce->cmp_proc_finfo,
												  (Oid) intVal(list_nth(key, 4)),
												  values[0], values[1]));
		}
		if (cmp != 0)
			return boolVal(lsecond(key)) ? -cmp : cmp;
	}
	return 0;
}

/* The heap keeps the indexes of the segments whose next row is pending */
static int
gp_gather_merge_heap_cmp(Datum a, Datum b, void *arg)
{
	GpGatherState *state = (GpGatherState *) arg;
	int			cmp = gp_gather_merge_cmp(state->peeks[DatumGetInt32(a)],
										  state->peeks[DatumGetInt32(b)], state);

	/*
	 * The heap keeps the largest node on top, so the comparison of the
	 * order is inverted: the row that comes first sinks to the top
	 */
	return cmp == 0 ? 0 : -cmp;
}


/*
 * The answer of the gather is the merge of the segments' sorted stores: the
 * next row comes from the segment whose unemitted row is the smallest one
 */
static TupleTableSlot *
gp_gather_next_merged(GpGatherState *state, TupleTableSlot *slot)
{
	while (state->heap != NULL && !binaryheap_empty(state->heap))
	{
		int			i = DatumGetInt32(binaryheap_first(state->heap));

		ExecCopySlot(slot, state->peeks[i]);
		gp_row_segment = state->storesegs[i];
		if (!tuplestore_gettupleslot(state->stores[i], true, true,
									 state->peeks[i]))
			binaryheap_remove_first(state->heap);
		else
			binaryheap_replace_first(state->heap, Int32GetDatum(i));
		return slot;
	}
	gp_row_segment = 0;
	return NULL;
}

static TupleTableSlot *
gp_gather_next(ScanState *ss)
{
	GpGatherState *state = (GpGatherState *) ss;
	TupleTableSlot *slot = ss->ss_ScanTupleSlot;

	gp_dtx_read_start(state->css.ss.ps.state);
	if (state->store == NULL && state->stores == NULL)
		gp_gather_load(state);

	if (state->stores != NULL)
		return gp_gather_next_merged(state, slot);

	/* At the end the slot is empty, which is what ExecScan() looks for */
	if (tuplestore_gettupleslot(state->store, true, false, slot))
	{
		int			r = state->row++;

		/*
		 * The rows of the store came share after share, one segment after
		 * another: the row reads its segment, and the function of the
		 * segment of the row answers it while the row is the answer.  The
		 * share of the coordinator, first in the store, reads as the
		 * coordinator itself
		 */
		gp_row_segment = 0;
		if (r >= state->local_rows)
		{
			int			dr = r - state->local_rows;

			for (int i = state->nshares - 1; i >= 0; i--)
				if (state->starts[i] <= dr)
				{
					gp_row_segment = state->segs[i];
					break;
				}
		}
		return slot;
	}
	gp_row_segment = 0;
	return slot;
}

static bool
gp_gather_recheck(ScanState *ss, TupleTableSlot *slot)
{
	return true;
}

static TupleTableSlot *
gp_gather_exec(CustomScanState *node)
{
	return ExecScan(&node->ss, gp_gather_next, gp_gather_recheck);
}

static void
gp_gather_end(CustomScanState *node)
{
	GpGatherState *state = (GpGatherState *) node;
	int			i;

	if (state->store != NULL)
		tuplestore_end(state->store);
	state->store = NULL;
	if (state->stores != NULL)
	{
		for (i = 0; i < state->nstores; i++)
		{
			tuplestore_end(state->stores[i]);
			ExecDropSingleTupleTableSlot(state->peeks[i]);
		}
		pfree(state->stores);
		pfree(state->peeks);
		pfree(state->storesegs);
		state->stores = NULL;
		state->peeks = NULL;
	}
	if (state->heap != NULL)
	{
		binaryheap_free(state->heap);
		state->heap = NULL;
	}
	state->peeks = NULL;
	gp_row_segment = 0;
}

/* The rows are all here, so a rescan reads them again from the stores */
static void
gp_gather_rescan(CustomScanState *node)
{
	GpGatherState *state = (GpGatherState *) node;
	int			i;

	if (state->store != NULL)
	{
		tuplestore_rescan(state->store);
		state->row = 0;
	}
	if (state->stores != NULL)
	{
		binaryheap_reset(state->heap);
		for (i = 0; i < state->nstores; i++)
		{
			tuplestore_rescan(state->stores[i]);
			if (tuplestore_gettupleslot(state->stores[i], true, true,
										state->peeks[i]))
				binaryheap_add(state->heap, Int32GetDatum(i));
		}
	}
	ExecScanReScan(&node->ss);
}

static void
gp_gather_explain(CustomScanState *node, List *ancestors, ExplainState *es)
{
	GpGatherState *state = (GpGatherState *) node;

	if (es->verbose)
		ExplainPropertyText("Remote SQL", state->sql, es);
}

static const CustomExecMethods gp_gather_exec_methods = {
	.CustomName = "GpGather",
	.BeginCustomScan = gp_gather_begin,
	.ExecCustomScan = gp_gather_exec,
	.EndCustomScan = gp_gather_end,
	.ReScanCustomScan = gp_gather_rescan,
	.ExplainCustomScan = gp_gather_explain,
};

static Node *
gp_gather_create_state(CustomScan *cscan)
{
	GpGatherState *state = (GpGatherState *) newNode(sizeof(GpGatherState),
													 T_CustomScanState);

	state->css.flags = cscan->flags;
	state->css.methods = &gp_gather_exec_methods;
	/* A tuplestore hands out minimal tuples */
	state->css.slotOps = &TTSOpsMinimalTuple;
	return (Node *) state;
}

/* The columns of one table that an expression of a plan reads */
typedef struct GpGatherNeeded
{
	int			relid;			/* the range table index of the table, as a Var names it */
	Index		depth;			/* the depth of the expression under the walk */
	Bitmapset  *attnos;			/* the columns of the table seen so far */
	bool		whole;			/* a whole row or a system column rides */
} GpGatherNeeded;

/*
 * The columns of the table an expression of the plan reads: a column counts
 * at the depth of the table alone, never one a subselect below reads for a
 * level above it
 */
static bool
gp_gather_needed_walker(Node *node, void *context)
{
	GpGatherNeeded *ctx = context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		if (var->varno != ctx->relid || var->varlevelsup != ctx->depth)
			return false;

		/*
		 * A whole row or a system column is no column of the answer of the
		 * segments: the answer keeps every column of the table
		 */
		if (var->varattno <= 0)
		{
			ctx->whole = true;
			return false;
		}
		ctx->attnos = bms_add_member(ctx->attnos, var->varattno);
		return false;
	}
	if (IsA(node, Query))
	{
		Query	   *query = (Query *) node;
		Index		depth = ctx->depth;
		bool		found;

		ctx->depth = depth + 1;
		found = query_tree_walker(query, gp_gather_needed_walker,
								 ctx, 0);
		ctx->depth = depth;
		return found;
	}
	return expression_tree_walker(node, gp_gather_needed_walker,
								  context);
}

/*
 * The query of the segments of one path of a gather, cut to the columns the
 * plan reads: the path knew the table alone, the plan knows the query.  A
 * column the target list or the conditions of the node name rides by name,
 * and every other column rides as a typed null of its type.  The answer
 * keeps the shape of the table and loses the weight of it: the wire carries
 * the values of the plan instead of the width of the table.  A column of
 * the key of the distribution is a column of the table on the segment, and
 * the ownership of the rows reads it there.  A path serves every plan the
 * planner makes of it: the cut list is a copy
 */
static List *
gp_gather_cut(PlannerInfo *root, RelOptInfo *rel, CustomPath *best_path,
			  List *tlist, List *qual)
{
	RangeTblEntry *rte = root->simple_rte_array[rel->relid];
	GpGatherNeeded ctx;
	Bitmapset  *needed;
	Relation	relation;
	TupleDesc	tupdesc;
	const char *suffix;
	List	   *private;
	int			natts = 0;
	ListCell   *lc;

	memset(&ctx, 0, sizeof(ctx));
	ctx.relid = rel->relid;

	/*
	 * The planner hands no target list where it means to put a projection
	 * of its own on the node: the projection reads columns of the target
	 * of the path, so every column of that target rides
	 */
	if (tlist != NIL)
	{
		foreach(lc, tlist)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);

			(void) gp_gather_needed_walker((Node *) tle->expr, &ctx);
		}
	}
	else
	{
		foreach(lc, best_path->path.pathtarget->exprs)
			(void) gp_gather_needed_walker((Node *) lfirst(lc), &ctx);
	}
	foreach(lc, qual)
		(void) gp_gather_needed_walker((Node *) lfirst(lc), &ctx);

	/* A plan that reads no column of the table reads none of them */
	needed = ctx.attnos != NULL ? ctx.attnos : bms_add_member(NULL, 0);

	relation = table_open(rte->relid, NoLock);
	tupdesc = RelationGetDescr(relation);
	for (int i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);

		if (!att->attisdropped)
			natts++;
	}

	/* Nothing comes off where the plan reads every column the table has */
	if (ctx.whole || natts == bms_num_members(needed))
	{
		table_close(relation, NoLock);
		bms_free(needed);
		return best_path->custom_private;
	}

	/*
	 * The order and the limit of the sorted gather ride after the columns
	 * of the table
	 */
	suffix = list_length(best_path->custom_private) > 5 ?
		strVal(list_nth(best_path->custom_private, 5)) : "";
	private = list_copy(best_path->custom_private);
	linitial(private) = makeString(psprintf("%s%s",
											gp_gather_sql_rel(relation,
															 rte->inh, true,
															 needed),
											suffix));
	table_close(relation, NoLock);
	bms_free(needed);
	return private;
}

/*
 * Make the plan of the path: the conditions and the projection stay with the
 * node, the scan tuple is a row of the table.  The query of the segments
 * names the columns the plan reads alone
 */
static Plan *
gp_gather_plan(PlannerInfo *root, RelOptInfo *rel, CustomPath *best_path,
			   List *tlist, List *clauses, List *custom_plans)
{
	CustomScan *cscan = makeNode(CustomScan);

	cscan->scan.plan.targetlist = tlist;
	cscan->scan.plan.qual = extract_actual_clauses(clauses, false);
	cscan->scan.scanrelid = rel->relid;
	cscan->flags = best_path->flags;
	cscan->custom_private = gp_gather_cut(root, rel, best_path, tlist,
										 cscan->scan.plan.qual);
	cscan->methods = &gp_gather_plan_methods;
	return &cscan->scan.plan;
}

static const CustomPathMethods gp_gather_path_methods = {
	.CustomName = "GpGather",
	.PlanCustomPath = gp_gather_plan,
};

/* Whether a plan node is the gather of a distributed table */
bool
gp_is_gather(Plan *plan)
{
	return IsA(plan, CustomScan) &&
		((CustomScan *) plan)->methods == &gp_gather_plan_methods;
}

/*
 * The ownership of the rows of the table, as a condition the segments
 * run: the map of the group rides in the query as an array, and a row
 * answers when the bucket of its key names the segment that runs the
 * query.  The rows that a broken move left on a foreign segment keep
 * out of the answer, for no map names their segment
 */
static char *
gp_gather_own_qual(Relation rel)
{
	GpPolicy	policy;
	TupleDesc	tupdesc = RelationGetDescr(rel);
	StringInfoData map;
	StringInfoData keys;
	int			i;

	if (gp_read_unowned ||
		!gp_policy_get(rel->rd_id, &policy) || policy.replicated ||
		policy.kind != GP_POLICY_HASH || policy.nbuckets <= 0 ||
		policy.map == NULL || policy.keys == NULL)
		return NULL;
	initStringInfo(&map);
	for (i = 0; i < policy.nbuckets; i++)
		appendStringInfo(&map, "%s%d", i > 0 ? "," : "", policy.map[i]);
	initStringInfo(&keys);
	for (i = 0; i < policy.nkeys; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, policy.keys[i] - 1);

		appendStringInfo(&keys, "%s%s%s", i > 0 ? ", " : "",
						 quote_identifier(NameStr(att->attname)),
						 att->attcollation != InvalidOid ?
						 " COLLATE pg_catalog.default" : "");
	}
	return psprintf(" WHERE gp.row_owned(%d, ARRAY[%s]%s%s)",
					policy.nbuckets, map.data,
					keys.len > 0 ? ", " : "", keys.data);
}

/*
 * The query that the segments run, and their columns, as the node reads
 * them.  The share of the coordinator reads its own rows unfiltered;
 * the segments read by the ownership of the rows.  A column of the needed
 * set rides by name; a column outside of it rides as a typed null under
 * its name, for the node reads the answer by the positions of the table,
 * and the name of the type of the null names its schema where the type
 * lives outside the catalog.  A table with every column read passes no set
 */
static char *
gp_gather_sql_rel(Relation rel, bool inh, bool filtered,
				  Bitmapset *needed)
{
	TupleDesc	tupdesc = RelationGetDescr(rel);
	StringInfoData cols;
	char	   *own = NULL;
	char	   *sql;

	initStringInfo(&cols);
	for (int i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);

		if (att->attisdropped)
			continue;
		appendStringInfoString(&cols, cols.len > 0 ? ", " : "");
		if (needed == NULL || bms_is_member(att->attnum, needed))
			appendStringInfoString(&cols,
								  quote_identifier(NameStr(att->attname)));
		else
		{
			/*
			 * The name of a type outside the catalog goes with its schema:
			 * the segment reads the name by the path of the session of
			 * the coordinator, and a type the path of a moment names is
			 * not always a type the path of the next moment names
			 */
			int			flags = FORMAT_TYPE_ALLOW_INVALID;
			HeapTuple	type = SearchSysCache1(TYPEOID,
											  ObjectIdGetDatum(att->atttypid));

			if (HeapTupleIsValid(type))
			{
				if (((Form_pg_type) GETSTRUCT(type))->typnamespace !=
					PG_CATALOG_NAMESPACE)
					flags |= FORMAT_TYPE_FORCE_QUALIFY;
				ReleaseSysCache(type);
			}
			else
				flags |= FORMAT_TYPE_FORCE_QUALIFY;
			appendStringInfo(&cols, "NULL::%s AS %s",
							format_type_extended(att->atttypid,
												 att->atttypmod, flags),
							quote_identifier(NameStr(att->attname)));
		}
	}
	if (filtered)
		own = gp_gather_own_qual(rel);
	sql = psprintf("SELECT %s FROM %s%s%s", cols.data,
				   inh ? "" : "ONLY ",
				   quote_qualified_identifier(get_namespace_name(RelationGetNamespace(rel)),
											  RelationGetRelationName(rel)),
				   own != NULL ? own : "");
	return sql;
}

static char *
gp_gather_sql(RangeTblEntry *rte)
{
	Relation	rel = table_open(rte->relid, NoLock);
	char	   *sql = gp_gather_sql_rel(rel, rte->inh, true, NULL);

	table_close(rel, NoLock);
	return sql;
}

/* The ORDER BY clause of the sortkeys, to append to the gather SQL */
static void
gp_gather_append_order(StringInfoData *sql, List *sortkeys, Oid relid)
{
	ListCell   *lc;

	foreach(lc, sortkeys)
	{
		List	   *key = lfirst(lc);
		AttrNumber	attno = intVal(linitial(key));

		appendStringInfo(sql, "%s%s %s %s", lc == list_head(sortkeys) ?
						 " ORDER BY " : ", ",
						 quote_identifier(get_attname(relid, attno, false)),
						 boolVal(lsecond(key)) ? "DESC" : "ASC",
						 boolVal(lthird(key)) ? "NULLS FIRST" : "NULLS LAST");
	}
}

/*
 * The sortkeys of the query order, when every one of them is a plain column
 * of this table: the segments sort them, and the gather merges their sorted
 * answers.  NIL when the gather cannot promise the order
 */
static List *
gp_gather_sortkeys(PlannerInfo *root, RelOptInfo *rel)
{
	List	   *keys = NIL;
	ListCell   *lc;

	foreach(lc, root->query_pathkeys)
	{
		PathKey    *pk = lfirst(lc);
		EquivalenceClass *ec = pk->pk_eclass;
		EquivalenceMember *em = NULL;
		ListCell   *lc2;
		Var		   *var;

		if (ec->ec_has_volatile)
			return NIL;
		foreach(lc2, ec->ec_members)
		{
			em = lfirst(lc2);

			if (!em->em_is_child && IsA(em->em_expr, Var) &&
				((Var *) em->em_expr)->varno == rel->relid)
				break;
			em = NULL;
		}
		if (em == NULL)
			return NIL;
		var = (Var *) em->em_expr;
		if (var->varattno <= 0)
			return NIL;
		keys = lappend(keys, list_make5(makeInteger(var->varattno),
										makeBoolean(pk->pk_cmptype ==
													COMPARE_GT),
										makeBoolean(pk->pk_nulls_first),
										makeInteger((int) var->vartype),
										makeInteger((int) exprCollation((Node *) var))));
	}
	return keys;
}

/*
 * The only path to a distributed table is GpGather.  A replicated table
 * keeps a copy on the coordinator as well, so it is read from it alone,
 * without a word to the segments
 */
static void
gp_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, Index rti,
					RangeTblEntry *rte)
{
	GpPolicy	policy;
	CustomPath *cpath;
	Relation	relation;
	int			only = 0;

	if (prev_set_rel_pathlist)
		prev_set_rel_pathlist(root, rel, rti, rte);

	/*
	 * The scan of the share of the coordinator plans itself here: the flag
	 * makes the ordinary paths, for the copy of the table is a plain table
	 * of this server
	 */
	if (gp_local_routing)
		return;

	if (!IsUnderPostmaster || fragment_plan || rte->rtekind != RTE_RELATION ||
		(rte->relkind != RELKIND_RELATION &&
		 rte->relkind != RELKIND_PARTITIONED_TABLE))
		return;

	/*
	 * A flattened UNION ALL leaf is an other member of an append relation
	 * whose parent has no relation oid: the planner pulled the leaf up into
	 * the query, and its scan runs where the query runs.  A partitioned
	 * parent builds its paths from such members, so a member must be read
	 * through the gather the same way the whole table is.  Members of real
	 * inheritance or partitioning (parent oid set) keep the usual paths.
	 */
	if (rel->reloptkind == RELOPT_OTHER_MEMBER_REL)
	{
		bool		setop_member = false;
		ListCell   *lc;

		foreach(lc, root->append_rel_list)
		{
			AppendRelInfo *appinfo = lfirst_node(AppendRelInfo, lc);

			if (appinfo->child_relid == rti)
			{
				setop_member = appinfo->parent_reloid == InvalidOid;
				break;
			}
		}
		if (!setop_member)
			return;
	}
	else if (rel->reloptkind != RELOPT_BASEREL)
		return;

	if (!gp_policy_get(rte->relid, &policy))
		return;

	/* The copy of a replicated table is here, and the paths are the usual */
	if (policy.replicated)
		return;

	/*
	 * The table itself is empty here.  ANALYZE imports the sizes of the
	 * cluster into pg_class, but the ordinary heap estimate still looks at
	 * that empty file.  Recompute the sizes before making the only path;
	 * while no ANALYZE has run, the guess stands in for them
	 */
	relation = table_open(rte->relid, NoLock);
	if (relation->rd_rel->reltuples >= 0)
	{
		rel->pages = relation->rd_rel->relpages;
		rel->tuples = relation->rd_rel->reltuples;
	}
	else
	{
		rel->pages = GP_GATHER_DEFAULT_PAGES;
		rel->tuples = GP_GATHER_DEFAULT_ROWS;
	}
	set_baserel_size_estimates(root, rel);
	table_close(relation, NoLock);

	if (rte->tablesample != NULL)
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("TABLESAMPLE is not supported on a distributed table"));
	foreach_node(PlanRowMark, rc, root->rowMarks)
	{
		if (rc->rti == rti)
			ereport(ERROR,
					errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					errmsg("row locks are not supported on a distributed table"));
	}

	rel->pathlist = NIL;
	rel->partial_pathlist = NIL;

	/*
	 * A partitioned table is read as a whole: the planner must not build its
	 * paths again from those of the partitions, which are empty here
	 */
	if (rel->reloptkind == RELOPT_BASEREL)
	{
		rel->part_scheme = NULL;
		rel->nparts = 0;
	}
	cpath = makeNode(CustomPath);
	cpath->path.pathtype = T_CustomScan;
	cpath->path.parent = rel;
	cpath->path.pathtarget = rel->reltarget;

	/*
	 * A LATERAL dependency of the relation rides the path the way it
	 * rides a plain scan: the gather reads the table whole and uses no
	 * parameter, and the marking only keeps the join orders the lateral
	 * allows -- without it the planner builds a join of the relation
	 * below the rows its parameter comes from
	 */
	if (rel->lateral_relids != NULL)
		cpath->path.param_info = get_baserel_parampathinfo(root, rel,
														   rel->lateral_relids);
	else
		cpath->path.param_info = NULL;
	cpath->path.parallel_aware = false;
	cpath->path.parallel_safe = false;
	cpath->path.parallel_workers = 0;
	cpath->path.rows = rel->rows;
	cpath->path.startup_cost = GP_GATHER_STARTUP_COST +
		rel->baserestrictcost.startup;
	cpath->path.total_cost = cpath->path.startup_cost +
		rel->tuples * cpu_tuple_cost * GP_GATHER_ROW_COST_FACTOR +
		rel->baserestrictcost.per_tuple * rel->tuples;
	cpath->path.pathkeys = NIL;
	cpath->flags = CUSTOMPATH_SUPPORT_PROJECTION;
	cpath->custom_paths = NIL;
	{
		/*
		 * A table pinned to a segment keeps every row on it: the gather
		 * reads that segment alone
		 */
		if (!policy.replicated && policy.nbuckets > 0)
		{
			int			b = 1;

			while (b < policy.nbuckets &&
				   policy.map[b] == policy.map[0])
				b++;
			if (b == policy.nbuckets)
				only = policy.map[0];
		}
		cpath->custom_private = list_make4(makeString(gp_gather_sql(rte)),
										   makeBoolean(policy.replicated),
										   makeBoolean(rte->inh),
										   makeInteger(only));
	}
	cpath->methods = &gp_gather_path_methods;

	add_path(rel, &cpath->path);

	/*
	 * The sorted gather: the segments sort their rows by the order of the
	 * query, and the gather merges their sorted answers without sorting the
	 * whole here.  It costs the segments' sort on top of the plain gather;
	 * the planner takes it when the sort above the gather costs more.  Only
	 * the plain query of one table takes it: the rescan the plans of a join
	 * ask of their inputs rewinds the merge, that machinery is not built
	 * yet, and an aggregate, a DISTINCT or a window of the query pushes its
	 * own work to the segments, where the sort of the gather is noise.  The
	 * interconnect carries the merge, so a gather whose rows must come over
	 * libpq keeps the plain path
	 */
	if (root->simple_rel_array_size == 2 &&
		root->parse->commandType == CMD_SELECT &&
		!root->parse->hasAggs && root->parse->groupClause == NIL &&
		root->parse->distinctClause == NIL &&
		!root->parse->hasWindowFuncs &&
		root->parse->setOperations == NULL)
	{
		List	   *sortkeys = gp_gather_sortkeys(root, rel);
		GpPolicy	sp;
		bool		shared = gp_policy_get(rte->relid, &sp) &&
			gp_policy_has_coordinator(&sp);

		if (sortkeys != NIL && !shared)
		{
			StringInfoData suffix;
			CustomPath *spath;
			int64		remote_limit = 0;

			initStringInfo(&suffix);
			gp_gather_append_order(&suffix, sortkeys, rte->relid);

			/*
			 * The query asks for the first rows of the order: the segments
			 * can cut their answers to the offset plus the count, and the
			 * merge works on a few rows per segment instead of the whole
			 * table.  Only literal counts take this: an expression of the
			 * LIMIT clause is not evaluated yet.  The remote SQL carries no
			 * WHERE, so the filters of the query read the answers above the
			 * gather: a cut of the segments' answers would drop the rows
			 * those filters have not seen yet, and the answers would lose
			 * rows, so a query with a filter keeps the whole answers
			 */
			if (rel->baserestrictinfo == NIL &&
				root->parse->limitCount != NULL &&
				IsA(root->parse->limitCount, Const))
			{
				Const	   *limit = (Const *) root->parse->limitCount;

				if (!limit->constisnull &&
					(limit->consttype == INT4OID ||
					 limit->consttype == INT8OID))
				{
					remote_limit = limit->consttype == INT4OID
						? (int64) DatumGetInt32(limit->constvalue)
						: DatumGetInt64(limit->constvalue);
					if (root->parse->limitOffset != NULL)
					{
						if (IsA(root->parse->limitOffset, Const))
						{
							Const	   *offset = (Const *) root->parse->limitOffset;

							if (!offset->constisnull &&
								(offset->consttype == INT4OID ||
								 offset->consttype == INT8OID))
								remote_limit += offset->consttype == INT4OID
									? (int64) DatumGetInt32(offset->constvalue)
									: DatumGetInt64(offset->constvalue);
						}
						else
							remote_limit = 0;
					}
					if (remote_limit < 0)
						remote_limit = 0;
				}
			}
			if (remote_limit > 0)
				appendStringInfo(&suffix, " LIMIT %lld",
								 (long long) remote_limit);

			spath = makeNode(CustomPath);
			spath->path = cpath->path;
			spath->path.pathkeys = root->query_pathkeys;
			spath->path.total_cost += 3.0 * rel->tuples *
				log(rel->tuples + 2.0) * cpu_operator_cost;
			if (remote_limit > 0 && spath->path.rows > (double) remote_limit)
			{
				double		factor = spath->path.total_cost /
					Max(spath->path.rows, 1.0);

				spath->path.rows = (double) remote_limit;
				spath->path.total_cost = spath->path.startup_cost +
					spath->path.rows * factor;
			}
			spath->custom_private = lappend(list_make5(makeString(psprintf("%s%s",
																	gp_gather_sql(rte),
																	suffix.data)),
											   makeBoolean(policy.replicated),
											   makeBoolean(rte->inh),
											   makeInteger(only),
											   sortkeys),
											   makeString(suffix.data));
			spath->methods = &gp_gather_path_methods;
			add_path(rel, &spath->path);
		}
	}
}

/*
 * Install the hook on the coordinator; called from _PG_init()
 */
void
gp_gather_init(void)
{
	RegisterCustomScanMethods(&gp_gather_plan_methods);
	prev_set_rel_pathlist = set_rel_pathlist_hook;
	set_rel_pathlist_hook = gp_set_rel_pathlist;
}
