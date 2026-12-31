/* -------------------------------------------------------------------------
 *
 * slice.c
 *		Aggregates of a distributed table, computed on the segments
 *
 * GpGather brings every row of a distributed table to the coordinator,
 * and the aggregate above it runs there.  When the query groups by the
 * whole key of the distribution, every row of a group is on one segment,
 * so the segment can compute the group to the end, and the coordinator
 * only collects the finished groups.  A replicated table has all its rows
 * on every segment, so one segment answers the whole aggregate.  GpSlice
 * is the scan that runs such an aggregate on the segments and reads their
 * rows; the sort and the limit of the query stay on the coordinator.
 *
 * The aggregate is replaced after the planner has run, by a scan that
 * returns exactly the target list of the aggregate.  Queries whose target
 * list has junk entries — a grouping or a sort key that is not selected —
 * are left to the planner, as are joins, subqueries, windows and grouping
 * sets.
 *
 * Copyright (c) 2026, Georgy Shelkovy
 * Licensed under the PostgreSQL License, see LICENSE
 *
 * IDENTIFICATION
 *		contrib/gp/slice.c
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>
#include <sys/time.h>

#include "commands/explain_format.h"
#include "commands/extension.h"
#include "commands/explain_state.h"
#include "commands/defrem.h"
#include "access/hash.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/pg_am_d.h"
#include "catalog/pg_aggregate.h"
#include "catalog/namespace.h"
#include "catalog/pg_cast.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_class.h"
#include "parser/parse_func.h"
#include "parser/parse_agg.h"
#include "parser/parse_clause.h"
#include "parser/parse_relation.h"
#include "parser/parse_oper.h"
#include "parser/analyze.h"
#include "parser/parser.h"
#include "tcop/tcopprot.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_proc.h"
#include "executor/executor.h"
#include "executor/spi.h"
#include "storage/lmgr.h"
#include "miscadmin.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "nodes/nodes.h"
#include "nodes/value.h"
#include "optimizer/optimizer.h"
#include "optimizer/planmain.h"
#include "optimizer/planner.h"
#include "optimizer/tlist.h"
#include "parser/parsetree.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/ruleutils.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"

#include "gp.h"

typedef struct GpSliceState
{
	CustomScanState css;
	char	   *sql;
	bool		replicated;
	bool		motion;
	bool		autonomous;
	int			only;			/* the one segment to read, 0 for all */
	char	   *setup;			/* the settings of the session of the pull */
	bool		planload;		/* the load replays the plan of the fragment */
	Tuplestorestate *store;		/* all rows, once read */
} GpSliceState;

static Node *gp_slice_create_state(CustomScan *cscan);
static bool gp_slice_join_tree_refs(Node *node, Index rti);

static bool gp_slice_machinery_rides = false;

static const CustomScanMethods gp_slice_plan_methods = {
	.CustomName = "GpSlice",
	.CreateCustomScanState = gp_slice_create_state,
};

/* Where the rows of a plan subtree are computed, and by which columns they hash */
typedef enum GpLocusKind
{
	GP_LOCUS_COORDINATOR,		/* no distributed locus */
	GP_LOCUS_SEGMENTS,			/* a part of the answer on every segment */
	GP_LOCUS_ONE_SEGMENT,		/* the whole answer on one segment */
} GpLocusKind;

typedef struct GpLocus
{
	GpLocusKind kind;
	bool		replicated;		/* a copy is available on every segment */
	int			colocation_id;
	int			nkeys;
	AttrNumber *keys;			/* positions in the output of the subtree */
	Oid		   *keytypes;
	Oid		   *keycollations;
} GpLocus;

static GpLocus
gp_locus_make(GpLocusKind kind)
{
	GpLocus	locus = { .kind = kind };

	return locus;
}

static GpLocus
gp_locus_policy(const GpPolicy *policy)
{
	GpLocus	locus;

	if (policy->replicated)
	{
		locus = gp_locus_make(GP_LOCUS_ONE_SEGMENT);
		locus.replicated = true;
		return locus;
	}
	locus = gp_locus_make(GP_LOCUS_SEGMENTS);
	locus.colocation_id = policy->colocation_id;
	locus.nkeys = policy->nkeys;
	locus.keys = palloc_array(AttrNumber, policy->nkeys);
	memcpy(locus.keys, policy->keys, policy->nkeys * sizeof(AttrNumber));
	return locus;
}

/* Unknown hashing, but the rows are still split over the segments */
static GpLocus
gp_locus_unhash(GpLocus locus)
{
	locus.colocation_id = 0;
	locus.nkeys = 0;
	locus.keys = NULL;
	locus.keytypes = NULL;
	locus.keycollations = NULL;
	return locus;
}

/*
 * Map all the hash keys through a projection.  Losing one key of a compound
 * key, or computing an expression over it, makes the hashing unknown: hashing
 * by the remaining columns would not prove colocation.
 */
static GpLocus
gp_locus_project(Plan *plan, GpLocus child)
{
	AttrNumber *keys;
	Oid		   *types;
	Oid		   *collations;

	if (child.kind != GP_LOCUS_SEGMENTS || child.nkeys == 0)
		return child;
	keys = palloc_array(AttrNumber, child.nkeys);
	types = palloc_array(Oid, child.nkeys);
	collations = palloc_array(Oid, child.nkeys);
	for (int k = 0; k < child.nkeys; k++)
	{
		bool		found = false;
		ListCell   *lc;

		foreach(lc, plan->targetlist)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);
			Var		   *var;

			if (!IsA(tle->expr, Var))
				continue;
			var = (Var *) tle->expr;
			if (var->varattno == child.keys[k])
			{
				keys[k] = tle->resno;
				types[k] = var->vartype;
				collations[k] = var->varcollid;
				found = true;
				break;
			}
		}
		if (!found)
		{
			pfree(keys);
			pfree(types);
			pfree(collations);
			return gp_locus_unhash(child);
		}
	}
	child.keys = keys;
	child.keytypes = types;
	child.keycollations = collations;
	return child;
}

/* Sort and limit keep the output; Result and SubqueryScan may project it */
static GpLocus
gp_locus_unary(Plan *plan, GpLocus child)
{
	if (IsA(plan, Sort) || IsA(plan, Limit) || IsA(plan, IncrementalSort))
		return child;
	if (IsA(plan, Result) || IsA(plan, SubqueryScan))
		return gp_locus_project(plan, child);
	return gp_locus_make(GP_LOCUS_COORDINATOR);
}

/* Whether every hash key is present in a grouping/partition column list */
static bool
gp_locus_columns(GpLocus locus, Plan *below, int numCols,
				 AttrNumber *colIdx)
{
	if (locus.kind != GP_LOCUS_SEGMENTS || locus.nkeys == 0)
		return false;
	while (below != NULL && (IsA(below, Sort) || IsA(below, IncrementalSort)))
		below = below->lefttree;
	for (int k = 0; k < locus.nkeys; k++)
	{
		bool		grouped = false;

		for (int i = 0; i < numCols; i++)
		{
			TargetEntry *tle = list_nth(below->targetlist, colIdx[i] - 1);
			Var		   *var;

			if (!IsA(tle->expr, Var))
				return false;
			var = (Var *) tle->expr;
			if (var->varattno == locus.keys[k])
			{
				grouped = true;
				break;
			}
		}
		if (!grouped)
			return false;
	}
	return true;
}

/* Whether every hash key is a grouping column of the aggregate */
static bool
gp_locus_grouped(GpLocus locus, Agg *agg, Plan *below)
{
	return gp_locus_columns(locus, below, agg->numCols, agg->grpColIdx);
}

static GpLocus gp_locus_plan(Plan *plan, List *rtable, List *subplans);

static bool
gp_locus_join_var(Node *node, Index varno, AttrNumber attno)
{
	Var		   *var;

	if (!IsA(node, Var))
		return false;
	var = (Var *) node;
	return var->varno == varno && var->varattno == attno;
}

/* Whether a join clause equates this pair of distribution columns */
static bool
gp_locus_join_pair(Node *qual, AttrNumber outer, AttrNumber inner)
{
	OpExpr	   *op;
	Node	   *left;
	Node	   *right;

	if (!IsA(qual, OpExpr))
		return false;
	op = (OpExpr *) qual;
	if (list_length(op->args) != 2 || get_opname(op->opno) == NULL ||
		strcmp(get_opname(op->opno), "=") != 0)
		return false;
	left = linitial(op->args);
	right = lsecond(op->args);
	return (gp_locus_join_var(left, OUTER_VAR, outer) &&
			gp_locus_join_var(right, INNER_VAR, inner)) ||
		(gp_locus_join_var(right, OUTER_VAR, outer) &&
		 gp_locus_join_var(left, INNER_VAR, inner));
}

/* All key columns of two colocated inputs must meet by equality */
static bool
gp_locus_join_keys(Join *join, GpLocus outer, GpLocus inner)
{
	bool	   *used;

	if (outer.kind != GP_LOCUS_SEGMENTS || inner.kind != GP_LOCUS_SEGMENTS ||
		outer.nkeys == 0 || outer.nkeys != inner.nkeys ||
		outer.colocation_id == 0 ||
		outer.colocation_id != inner.colocation_id)
		return false;
	used = palloc0_array(bool, inner.nkeys);
	for (int k = 0; k < outer.nkeys; k++)
	{
		bool		found = false;
		ListCell   *lc;

		foreach(lc, join->joinqual)
		{
			Node	   *qual = lfirst(lc);

			for (int j = 0; j < inner.nkeys; j++)
				if (!used[j] && gp_locus_join_pair(qual, outer.keys[k],
												 inner.keys[j]))
				{
					used[j] = true;
					found = true;
					break;
			}
			if (found)
				break;
		}
		if (!found)
		{
			pfree(used);
			return false;
		}
	}
	pfree(used);
	return true;
}

/* The locus of a binary join of two already computed inputs */
static GpLocus
gp_locus_join(Join *join, GpLocus outer, GpLocus inner)
{
	GpLocus	result;

	if (outer.kind == GP_LOCUS_COORDINATOR || inner.kind == GP_LOCUS_COORDINATOR)
		return gp_locus_make(GP_LOCUS_COORDINATOR);
	if (outer.kind == GP_LOCUS_ONE_SEGMENT && inner.kind == GP_LOCUS_ONE_SEGMENT)
	{
		result = gp_locus_make(GP_LOCUS_ONE_SEGMENT);
		result.replicated = outer.replicated && inner.replicated;
		return result;
	}
	if (outer.kind == GP_LOCUS_SEGMENTS && inner.kind == GP_LOCUS_SEGMENTS &&
		gp_locus_join_keys(join, outer, inner))
		/* A colocated outer join keeps every partner on its own segment */
		return gp_locus_project(&join->plan, outer);
	if (join->jointype == JOIN_FULL)
		/* Without colocation both inputs must meet on one chosen segment */
		return gp_locus_make(GP_LOCUS_ONE_SEGMENT);
	if (outer.kind == GP_LOCUS_ONE_SEGMENT)
	{
		if (!outer.replicated)
			return gp_locus_make(GP_LOCUS_COORDINATOR);
		return gp_locus_project(&join->plan, inner);
	}
	if (inner.kind == GP_LOCUS_ONE_SEGMENT)
	{
		if (!inner.replicated)
			return gp_locus_make(GP_LOCUS_COORDINATOR);
		return gp_locus_project(&join->plan, outer);
	}
	return gp_locus_make(GP_LOCUS_COORDINATOR);
}

/* All branches of an Append must have the same distribution to keep it */
static GpLocus
gp_locus_append(Append *append, List *rtable, List *subplans)
{
	GpLocus	result = gp_locus_make(GP_LOCUS_COORDINATOR);
	bool		first = true;

	foreach_ptr(Plan, child_plan, append->appendplans)
	{
		GpLocus	child = gp_locus_plan(child_plan, rtable, subplans);

		if (child.kind == GP_LOCUS_COORDINATOR)
			return gp_locus_make(GP_LOCUS_COORDINATOR);
		if (first)
		{
			result = child;
			first = false;
			continue;
		}
		if (result.kind != child.kind || result.replicated != child.replicated ||
			result.colocation_id != child.colocation_id ||
			result.nkeys != child.nkeys)
			return gp_locus_make(GP_LOCUS_COORDINATOR);
		for (int i = 0; i < result.nkeys; i++)
		{
			if (result.keys[i] != child.keys[i] ||
				(result.keytypes != NULL && child.keytypes != NULL &&
				 result.keytypes[i] != child.keytypes[i]) ||
				(result.keycollations != NULL && child.keycollations != NULL &&
				 result.keycollations[i] != child.keycollations[i]))
				return gp_locus_make(GP_LOCUS_COORDINATOR);
		}
	}
	if (first)
		return gp_locus_make(GP_LOCUS_COORDINATOR);
	return gp_locus_project(&append->plan, result);
}

/* Set operations require every equal output row on the same segment */
static GpLocus
gp_locus_setop(SetOp *setop, List *rtable, List *subplans)
{
	GpLocus	outer = gp_locus_plan(setop->plan.lefttree, rtable, subplans);
	GpLocus	inner = gp_locus_plan(setop->plan.righttree, rtable, subplans);
	GpLocus	result;

	if (outer.kind != inner.kind)
		return gp_locus_make(GP_LOCUS_COORDINATOR);
	if (outer.kind == GP_LOCUS_ONE_SEGMENT)
	{
		if (!outer.replicated || !inner.replicated)
			return gp_locus_make(GP_LOCUS_COORDINATOR);
		result = gp_locus_make(GP_LOCUS_ONE_SEGMENT);
		result.replicated = true;
		return result;
	}
	if (outer.kind != GP_LOCUS_SEGMENTS || outer.nkeys == 0 ||
		outer.nkeys != inner.nkeys ||
		outer.colocation_id != inner.colocation_id)
		return gp_locus_make(GP_LOCUS_COORDINATOR);
	for (int i = 0; i < outer.nkeys; i++)
		if (outer.keys[i] != inner.keys[i] ||
			(outer.keytypes != NULL && inner.keytypes != NULL &&
			 outer.keytypes[i] != inner.keytypes[i]) ||
			(outer.keycollations != NULL && inner.keycollations != NULL &&
			 outer.keycollations[i] != inner.keycollations[i]))
			return gp_locus_make(GP_LOCUS_COORDINATOR);
	return gp_locus_project(&setop->plan, outer);
}

/* Compute the locus bottom-up without changing the plan */
static GpLocus
gp_locus_plan(Plan *plan, List *rtable, List *subplans)
{
	GpLocus	child;

	if (plan == NULL)
		return gp_locus_make(GP_LOCUS_COORDINATOR);
	if (gp_is_gather(plan) || IsA(plan, SeqScan))
	{
		RangeTblEntry *rte;
		GpPolicy	policy;

		if (((Scan *) plan)->scanrelid == 0 ||
			((Scan *) plan)->scanrelid > list_length(rtable))
			return gp_locus_make(GP_LOCUS_COORDINATOR);
		rte = rt_fetch(((Scan *) plan)->scanrelid, rtable);

		if (rte->rtekind != RTE_RELATION || !gp_policy_get(rte->relid, &policy))
			return gp_locus_make(GP_LOCUS_COORDINATOR);
		return gp_locus_policy(&policy);
	}
	if (IsA(plan, Gather))
		/* GpSlice is distributed itself; its full answer must not multiply here */
		return gp_locus_plan(plan->lefttree, rtable, subplans);
	if (IsA(plan, Sort) || IsA(plan, Limit) || IsA(plan, IncrementalSort) ||
		IsA(plan, Result))
	{
		child = gp_locus_plan(plan->lefttree, rtable, subplans);
		return gp_locus_unary(plan, child);
	}
	if (IsA(plan, SubqueryScan))
	{
		child = gp_locus_plan(((SubqueryScan *) plan)->subplan, rtable, subplans);
		return gp_locus_unary(plan, child);
	}
	if (IsA(plan, CteScan))
	{
		CteScan   *cte = (CteScan *) plan;

		if (subplans == NULL)
			return gp_locus_make(GP_LOCUS_COORDINATOR);
		child = gp_locus_plan(list_nth(subplans, cte->ctePlanId - 1),
							  rtable, subplans);
		return gp_locus_project(&cte->scan.plan, child);
	}
	if (IsA(plan, Append))
		return gp_locus_append((Append *) plan, rtable, subplans);
	if (IsA(plan, SetOp))
		return gp_locus_setop((SetOp *) plan, rtable, subplans);
	if (IsA(plan, Unique))
	{
		Unique	   *unique = (Unique *) plan;

		child = gp_locus_plan(unique->plan.lefttree, rtable, subplans);
		if (child.kind == GP_LOCUS_ONE_SEGMENT ||
			gp_locus_columns(child, unique->plan.lefttree,
							 unique->numCols, unique->uniqColIdx))
			return gp_locus_project(&unique->plan, child);
		return gp_locus_make(GP_LOCUS_COORDINATOR);
	}
	if (IsA(plan, WindowAgg))
	{
		WindowAgg  *window = (WindowAgg *) plan;

		child = gp_locus_plan(window->plan.lefttree, rtable, subplans);
		if (child.kind == GP_LOCUS_ONE_SEGMENT ||
			gp_locus_columns(child, window->plan.lefttree,
							 window->partNumCols, window->partColIdx))
			return gp_locus_project(&window->plan, child);
		return gp_locus_make(GP_LOCUS_COORDINATOR);
	}
	if (IsA(plan, Agg))
	{
		Agg		   *agg = (Agg *) plan;
		Plan	   *below = agg->plan.lefttree;

		while (below != NULL && IsA(below, Sort))
			below = below->lefttree;
		child = gp_locus_plan(agg->plan.lefttree, rtable, subplans);
		if (child.kind == GP_LOCUS_ONE_SEGMENT ||
			gp_locus_grouped(child, agg, below))
			return gp_locus_project(&agg->plan, child);
		return gp_locus_make(GP_LOCUS_COORDINATOR);
	}
	if (IsA(plan, NestLoop) || IsA(plan, HashJoin) || IsA(plan, MergeJoin))
	{
		Join	   *join = (Join *) plan;
		GpLocus	outer = gp_locus_plan(join->plan.lefttree, rtable, subplans);
		GpLocus	inner = gp_locus_plan(join->plan.righttree, rtable, subplans);

		return gp_locus_join(join, outer, inner);
	}
	return gp_locus_make(GP_LOCUS_COORDINATOR);
}

/*
 * Copy a query after the planner, or refuse it when it cannot be deparsed.
 * A pulled-up or removed subquery keeps its slot with subquery = NULL, and the
 * join aliases of the flattened tree belong to the planner, not to ruleutils.
 * Such a tree is good for analysis, but not for pg_get_querydef: keep the
 * coordinator's plan rather than descend into a stale subquery.
 */
/*
 * The planner pulls a subquery up in place, and a FromExpr stands in the
 * fromlist where the reference to the subquery stood: the deparsers of
 * the query know the references and the joins only.  The pull of a
 * fromlist into the fromlist above is a cross join, and the conditions
 * of the pulled level join the conditions above by AND
 */
static void
gp_slice_query_flatten_from(Query *query)
{
	List	   *flattened = NIL;
	ListCell   *lc;

	if (query->jointree == NULL)
		return;
	foreach(lc, query->jointree->fromlist)
	{
		Node	   *item = lfirst(lc);

		if (IsA(item, FromExpr))
		{
			FromExpr   *from = (FromExpr *) item;

			flattened = list_concat(flattened, from->fromlist);

			/*
			 * The planner keeps the conditions of a level as an
			 * implicit AND of a list by the time it pulls the level up
			 */
			if (from->quals != NULL)
				query->jointree->quals =
					(Node *) list_concat(castNode(List, from->quals),
										 castNode(List,
												  query->jointree->quals));
		}
		else
			flattened = lappend(flattened, item);
	}
	query->jointree->fromlist = flattened;
}

static bool gp_partial_splittable(Aggref *aggref);
static Plan *gp_slice_initplan_gather(Plan *node, PlannedStmt *stmt);

/*
 * A derived table of the FROM list that answers one row -- an aggregate
 * without a grouping -- and reads nothing of the query around it is a
 * scalar of the query: every column of it the query reads becomes a
 * scalar sublink of its own, and the machinery of the init plans
 * answers each on the segments (TPC-DS q88 crosses eight such derived
 * tables over one fact)
 */
typedef struct GpScalarizeContext
{
	Index		rti;			/* the derived table being replaced */
	Query	   *sub;			/* its query, the body of the sublinks */
	bool		ok;				/* every reference of it can become a sublink */
} GpScalarizeContext;

static Node *
gp_slice_scalarize_mutator(Node *node, GpScalarizeContext *ctx)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		if (var->varno != ctx->rti)
			return node;
		if (var->varlevelsup != 0 || var->varattno != 1)
		{
			ctx->ok = false;
			return node;
		}
		{
			SubLink    *sub = makeNode(SubLink);

			sub->subLinkType = EXPR_SUBLINK;
			sub->subselect = (Node *) copyObject(ctx->sub);
			sub->location = -1;
			return (Node *) sub;
		}
	}
	if (IsA(node, Query))
	{
		/* A level of its own reads the table by a lateral reference only,
		 * which the caller has refused */
		return node;
	}
	return expression_tree_mutator(node, gp_slice_scalarize_mutator, ctx);
}

/* Whether the tree reads the table by a variable of any level */
static bool
gp_slice_scalarize_references(Node *node, void *context)
{
	Index		rti = (Index) (uintptr_t) context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		return var->varno == rti;
	}
	if (IsA(node, Query))
		return false;
	return expression_tree_walker(node, gp_slice_scalarize_references, context);
}

void
gp_slice_scalarize(Query *parse)
{
	List	   *fromlist;
	ListCell   *lc;

	if (parse->commandType != CMD_SELECT || parse->jointree == NULL ||
		!IsA(parse->jointree, FromExpr))
		return;

	/*
	 * The rewrite pays for a query that is a composition of such
	 * scalars alone: a plain table of the fromlist keeps the derived
	 * tables beside it, the way the planner joins them
	 */
	foreach(lc, parse->jointree->fromlist)
	{
		RangeTblRef *ref = lfirst(lc);
		RangeTblEntry *rte;

		if (!IsA(ref, RangeTblRef))
			return;
		rte = rt_fetch(ref->rtindex, parse->rtable);
		if (rte->rtekind != RTE_SUBQUERY)
			return;
	}

	/* The rewrite deletes from the fromlist as it walks it */
	fromlist = list_copy(parse->jointree->fromlist);
	foreach(lc, fromlist)
	{
		RangeTblRef *ref = lfirst(lc);
		RangeTblEntry *rte;
		Query	   *sq;
		GpScalarizeContext ctx;
		TargetEntry *tle;

		if (!IsA(ref, RangeTblRef))
			continue;
		rte = rt_fetch(ref->rtindex, parse->rtable);
		if (rte->rtekind != RTE_SUBQUERY || rte->lateral ||
			rte->subquery == NULL)
			continue;
		sq = rte->subquery;
		if (sq->commandType != CMD_SELECT || !sq->hasAggs ||
			sq->groupClause != NIL || sq->havingQual != NULL ||
			sq->hasWindowFuncs || sq->hasSubLinks ||
			sq->setOperations != NULL || sq->cteList != NIL ||
			sq->groupingSets != NIL || sq->rowMarks != NIL ||
			sq->distinctClause != NIL || sq->limitCount != NULL ||
			sq->limitOffset != NULL || sq->jointree == NULL)
			continue;
		if (list_length(sq->targetList) != 1)
			continue;
		tle = linitial_node(TargetEntry, sq->targetList);
		if (tle->resjunk || !IsA(tle->expr, Aggref) ||
			!gp_partial_splittable((Aggref *) tle->expr))
			continue;

		/*
		 * The init plan answers one column of its aggregate: an average
		 * takes two partial columns of its own, a stddev three, and the
		 * single final entry of the init plan holds no place for them
		 */
		{
			HeapTuple	tup = SearchSysCache1(PROCOID,
								ObjectIdGetDatum(
									((Aggref *) tle->expr)->aggfnoid));
			bool		is_stddev = false;

			if (HeapTupleIsValid(tup))
			{
				is_stddev = strcmp(NameStr(((Form_pg_proc)
								GETSTRUCT(tup))->proname),
								   "stddev_samp") == 0;
				ReleaseSysCache(tup);
			}
			if (is_stddev)
				continue;
		}

		/*
		 * The rewrite pays when the machinery of the init plans takes
		 * the sublink: one hashed table of the cluster, joined with
		 * copies every segment holds, the way the collection of the
		 * candidates sees it
		 */
		{
			bool		hashed = false;
			bool		shaped = IsA(sq->jointree, FromExpr) &&
				((FromExpr *) sq->jointree)->fromlist != NIL;
			ListCell   *lf;

			foreach(lf, ((FromExpr *) sq->jointree)->fromlist)
			{
				RangeTblEntry *other;
				GpPolicy	opolicy;

				if (!shaped || !IsA(lfirst(lf), RangeTblRef))
				{
					shaped = false;
					break;
				}
				other = rt_fetch(((RangeTblRef *) lfirst(lf))->rtindex,
								 sq->rtable);
				if (other->rtekind != RTE_RELATION || other->relid == 0 ||
					!gp_policy_get(other->relid, &opolicy))
				{
					shaped = false;
					break;
				}
				if (!opolicy.replicated)
				{
					if (hashed)
					{
						shaped = false;
						break;
					}
					hashed = true;
				}
			}
			if (!shaped || !hashed)
				continue;
		}

		/*
		 * The query reads the one column of the table in its own
		 * conditions and its own target list alone: a grouping, an
		 * ordering or a level below keep the table
		 */
		if (gp_slice_scalarize_references((Node *) parse->sortClause,
										  (void *) (uintptr_t) ref->rtindex) ||
			gp_slice_scalarize_references((Node *) parse->groupClause,
										  (void *) (uintptr_t) ref->rtindex) ||
			gp_slice_scalarize_references((Node *) parse->distinctClause,
										  (void *) (uintptr_t) ref->rtindex) ||
			gp_slice_scalarize_references((Node *) parse->havingQual,
										  (void *) (uintptr_t) ref->rtindex) ||
			gp_slice_scalarize_references((Node *) parse->limitCount,
										  (void *) (uintptr_t) ref->rtindex) ||
			gp_slice_scalarize_references((Node *) parse->limitOffset,
										  (void *) (uintptr_t) ref->rtindex))
			continue;
		ctx.rti = ref->rtindex;
		ctx.sub = sq;
		ctx.ok = true;
		parse->targetList = (List *)
			gp_slice_scalarize_mutator((Node *) parse->targetList, &ctx);
		if (ctx.ok)
			parse->jointree->quals =
				gp_slice_scalarize_mutator(parse->jointree->quals, &ctx);
		if (!ctx.ok)
			continue;

		/* The table leaves the fromlist; its entry in the range table
		 * outlives it, the way the pull of the planner leaves entries */
		parse->jointree->fromlist = list_delete_ptr(parse->jointree->fromlist,
													ref);
		parse->hasSubLinks = true;
	}

	/*
	 * A fromlist the rewrite emptied leaves a FromExpr of no items: the
	 * query answers its scalars alone
	 */
}

/*
 * The bodies of the aggregate subqueries of the FROM list, each with a
 * having that reads the answers the coordinator finishes, become the CTEs
 * of the query: the machinery of the bodies of the CTEs answers each the
 * way it answers the body of a CTE the query names, and the join of the
 * query reads the small answers here.  A subquery the machinery of the
 * joins does not take stays a derived table
 */
void
gp_slice_subquery_cteify(Query *parse)
{
	ListCell   *lc;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		parse->jointree == NULL || !IsA(parse->jointree, FromExpr) ||
		parse->setOperations != NULL || parse->hasRowSecurity)
		return;

	foreach(lc, parse->jointree->fromlist)
	{
		RangeTblRef *ref = lfirst(lc);
		RangeTblEntry *rte;
		Query	   *sq;
		CommonTableExpr *cte;
		const char *name;
		ListCell   *lc2;
		bool		taken = false;

		if (!IsA(ref, RangeTblRef))
			continue;
		rte = rt_fetch(ref->rtindex, parse->rtable);
		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
			rte->lateral || rte->self_reference || rte->inh)
			continue;
		sq = rte->subquery;
		if (sq->commandType != CMD_SELECT || !sq->hasAggs ||
			!sq->hasSubLinks || sq->groupClause == NIL ||
			sq->groupingSets != NIL || sq->sortClause != NIL ||
			sq->limitCount != NULL || sq->limitOffset != NULL ||
			sq->setOperations != NULL || sq->cteList != NIL ||
			sq->hasWindowFuncs || sq->distinctClause != NIL)
			continue;

		/*
		 * The body the machinery of the joins takes: the aggregate the
		 * combine of the coordinator finishes over the columns of the
		 * segments, with the having of the query above it
		 */
		if (gp_slice_join_query(sq) == NULL)
			continue;
		if (rte->eref == NULL || rte->eref->aliasname == NULL)
			continue;
		name = rte->eref->aliasname;
		foreach(lc2, parse->cteList)
		{
			CommonTableExpr *other = lfirst_node(CommonTableExpr, lc2);

			if (strcmp(other->ctename, name) == 0)
			{
				taken = true;
				break;
			}
		}
		if (taken)
			continue;
		cte = makeNode(CommonTableExpr);
		cte->ctename = pstrdup(name);
		cte->ctequery = (Node *) sq;
		cte->cterecursive = false;
		cte->cterefcount = 1;
		cte->aliascolnames = rte->eref->colnames;
		cte->ctematerialized = CTEMaterializeDefault;
		cte->location = -1;
		parse->cteList = lappend(parse->cteList, cte);

		/*
		 * The reference reads the CTE of the list now: the place of the
		 * entry in the range table and the names of the columns stand
		 */
		rte->rtekind = RTE_CTE;
		rte->subquery = NULL;
		rte->ctename = cte->ctename;
		rte->ctelevelsup = 0;
		rte->self_reference = false;
	}
}

static Query *
gp_slice_query_copy(Query *parse)
{
	ListCell   *lc;
	Index		rti = 0;
	Query	   *copy;

	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		rti++;

		/*
		 * The planner clears the query of an entry it pulled up in
		 * place: a dead entry copies as it is, and a live one without
		 * its query cannot be read
		 */
		if (rte->rtekind == RTE_SUBQUERY && rte->subquery == NULL &&
			gp_slice_join_tree_refs((Node *) parse->jointree, rti))
			return NULL;
		if (rte->rtekind == RTE_JOIN &&
			list_length(rte->joinaliasvars) != list_length(rte->eref->colnames))
			return NULL;
	}
	copy = copyObject(parse);
	gp_slice_query_flatten_from(copy);

	/*
	 * The conditions of a pulled-up level are an implicit AND of a list,
	 * and the deparsers of the query print a list with commas: the copy
	 * carries the conditions the way the parser writes them
	 */
	if (copy->jointree != NULL && copy->jointree->quals != NULL &&
		IsA(copy->jointree->quals, List))
		copy->jointree->quals =
			(Node *) make_ands_explicit(castNode(List, copy->jointree->quals));

	/*
	 * A dead entry without its query rides into the copy: the walks of
	 * the rewriter read every entry of the range table, and an empty
	 * query stands in for the one the planner dropped
	 */
	rti = 0;
	foreach(lc, copy->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		Query	   *empty;

		rti++;
		if (rte->rtekind != RTE_SUBQUERY || rte->subquery != NULL)
			continue;
		empty = makeNode(Query);
		empty->commandType = CMD_SELECT;
		empty->jointree = makeFromExpr(NIL, NULL);
		rte->subquery = empty;
	}
	return copy;
}

static bool gp_slice_union_leaf(Query *query);
static bool gp_slice_cte_body_setopish(Query *ctequery);
static bool gp_slice_cte_referenced(Query *query, const char *ctename);
static bool gp_slice_from_union_parent(Query *parse, Node *node);
static bool gp_slice_branch_hash_policy(Query *query, GpPolicy *policy);
static bool gp_slice_selfjoin_branch_sql(Query *raw, List *pairposs,
										 List *colnames, double est,
										 bool allow_noaggs, StringInfo sql);
static bool gp_slice_join_colocated(Query *parse, List *tables, List *conds);
static bool gp_slice_join_from(Query *parse, List **tables, List **conds);
static bool gp_slice_join_sublinks(Query *parse, List **tables, List **conds);
static CustomScan *gp_slice_make(Plan *src, Query *original, bool replicated,
								 bool motion, List *sortClause);
typedef struct GpJoinTable GpJoinTable;
static bool gp_slice_join_rows(Query *parse, GpJoinTable *table, double *rows);
static bool gp_slice_join_pair_list(List *conds, GpJoinTable *table1,
									GpJoinTable *table2, AttrNumber k1,
									AttrNumber k2);
static bool gp_slice_agg_locus(Query *original, Agg *agg, Plan *below,
							   bool *replicated, bool *motion, GpLocus *locus);
static bool gp_slice_segment_keys(Query *parse);
static bool gp_slice_agg_two_phase(Query *parse, Agg *agg, Plan *below);
static bool gp_slice_cte_agg_replace(Query *ctequery, PlannedStmt *stmt,
									 int cteplanid, Plan *parent, Agg *agg,
									 bool replicated, bool motion);
static bool gp_slice_base_column(Plan *plan, TargetEntry *tle, Index *rti,
								 AttrNumber *attno);
static bool gp_slice_join_motion_affordable(Query *parse, List *tables,
											List *conds);
static Oid gp_partial_func(const char *name, Oid argtype);
static void gp_partial_transtype(Aggref *aggref);
static bool gp_slice_single_partial(Query *sub);
static bool gp_slice_single_has_windows(Query *parse);
static bool gp_slice_single_has_windows_ctes(Query *parse);
static bool gp_slice_single_tables(Query *parse, List **tables);
static bool gp_slice_initplan_outer_vars(Node *node, void *context);
static bool gp_slice_cte_subagg_apply(Query *original, PlannedStmt *stmt,
						  int cteplanid, const char *ctename);
/* Whether the expression carries a grouping function anywhere */
static bool
gp_slice_grouping_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, GroupingFunc))
	{
		*(bool *) context = true;
		return true;
	}
	return expression_tree_walker(node, gp_slice_grouping_walker, context);
}

static bool
contain_grouping_funcs_checker(Node *node)
{
	bool		found = false;

	(void) expression_tree_walker(node, gp_slice_grouping_walker, &found);
	return found;
}

static bool gp_slice_join_partial(Query *original, PlannedStmt *stmt,
								  Plan *plan, Plan *parent, bool sort_above,
								  bool motion);
static bool gp_slice_join_redistributed_agg(Query *original, PlannedStmt *stmt,
											Plan *plan, Plan *parent,
											bool sort_above, List *tables);

/* A Sort added after setrefs refers to its child as OUTER_VAR */
static Node *
gp_slice_sort_vars(Node *node, void *context)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, Var) && ((Var *) node)->varno == INDEX_VAR)
	{
		Var		   *var = (Var *) node;

		var->varno = OUTER_VAR;
		var->varnosyn = OUTER_VAR;
	}
	return expression_tree_mutator(node, gp_slice_sort_vars, context);
}

/* Keep the original visibility of junk columns in an added Sort */
static void
gp_slice_sort_target(Query *original, Sort *sort)
{
	ListCell   *lc;

	sort->plan.targetlist = (List *) gp_slice_sort_vars(
		(Node *) copyObject(sort->plan.targetlist), NULL);
	foreach(lc, sort->plan.targetlist)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		TargetEntry *orig = get_tle_by_resno(original->targetList, tle->resno);

		if (orig != NULL)
			tle->resjunk = orig->resjunk;
	}
}

/*
 * The request worker does not inherit the settings of the session.  Only an
 * immutable fragment can run there without changing the answer.  The motion
 * function itself is the exception: its serialized argument was planned by
 * the coordinator, and the function is just the transport of that fragment.
 */
static bool
gp_slice_mutable_checker(Oid func_id, void *context)
{
	Oid		   *transports = (Oid *) context;

	return func_id != transports[0] && func_id != transports[1] &&
		func_volatile(func_id) != PROVOLATILE_IMMUTABLE;
}

static bool
gp_slice_mutable_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (check_functions_in_node(node, gp_slice_mutable_checker, context))
		return true;

	/* These nodes need the rules of contain_mutable_functions() too.  Be
	 * conservative rather than duplicate its detailed JSON and XML rules. */
	if (IsA(node, SQLValueFunction) || IsA(node, NextValueExpr) ||
		IsA(node, JsonConstructorExpr) || IsA(node, JsonExpr) ||
		IsA(node, XmlExpr))
		return true;

	if (IsA(node, Query))
		return query_tree_walker((Query *) node, gp_slice_mutable_walker,
							 context, 0);
	return expression_tree_walker(node, gp_slice_mutable_walker, context);
}

/* Whether an autonomous request preserves the semantics of this session */
static bool
gp_slice_autonomous(Query *query)
{
	Oid			peer_query_oid;

	if (GetUserId() != GetSessionUserId())
		return false;

	foreach_node(RangeTblEntry, rte, query->rtable)
	{
		HeapTuple	tuple;
		Form_pg_class rel;

		if (rte->rtekind != RTE_RELATION)
			continue;
		/* Children can have their own RLS policies; keep this case on libpq */
		if (rte->inh)
			return false;
		tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(rte->relid));
		if (!HeapTupleIsValid(tuple))
			elog(ERROR, "cache lookup failed for relation %u", rte->relid);
		rel = (Form_pg_class) GETSTRUCT(tuple);
		if (rel->relrowsecurity || rel->relforcerowsecurity)
		{
			ReleaseSysCache(tuple);
			return false;
		}
		ReleaseSysCache(tuple);
	}

	peer_query_oid = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
								  CStringGetDatum("gp.peer_query(text)")));
	{
		Oid			transports[2];

		transports[0] = peer_query_oid;
		transports[1] = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
										CStringGetDatum("gp.motion_scan(anyelement,text,integer)")));
		return !gp_slice_mutable_walker((Node *) query, transports);
	}
}

/*
 * Read all rows of the aggregate from the segments into the tuplestore.
 * The columns of the result are those of the target list of the node.
 */
static void
gp_slice_load_libpq(GpSliceState *state)
{
	bool		done;
ScanState  *ss = &state->css.ss;
	TupleDesc	tupdesc = ss->ss_ScanTupleSlot->tts_tupleDescriptor;
	int			natts = tupdesc->natts;
	FmgrInfo   *recv = palloc0_array(FmgrInfo, natts);
	Oid		   *ioparam = palloc_array(Oid, natts);
	TupleTableSlot *loadslot;
	MemoryContext rowcxt;
	GpQuery    *query;
	PGresult   *res;
	int			only = 0;

	if (state->motion && gp_dispatch_in_xact())
		ereport(ERROR,
				errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				errmsg("a motion query cannot see writes made earlier in the same transaction"),
				errhint("Run the query before writing, or prepare it after the write."));

	for (int i = 0; i < natts; i++)
	{
		Oid			recvfn;

		getTypeBinaryInputInfo(TupleDescAttr(tupdesc, i)->atttypid,
							   &recvfn, &ioparam[i]);
		fmgr_info(recvfn, &recv[i]);
	}

	state->store = tuplestore_begin_heap(true, false, work_mem);
	gp_dtx_read_start(ss->ps.state);
	loadslot = MakeSingleTupleTableSlot(tupdesc, &TTSOpsVirtual);
	rowcxt = AllocSetContextCreate(CurrentMemoryContext, "slice row",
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
	if (state->only != 0)
		only = state->only;

	/* A fragment with motions reads its peers through pulls that import
	 * the statement snapshots; attach the map to the fragment itself, so
	 * its own scans see the same distributed state.  A fragment whose
	 * window groups at a level below the top travels as the plan the
	 * coordinator makes here: the planner of the segment would answer the
	 * pulled joins by the default estimates, in the tens of seconds.  The
	 * serialization runs outside the planner, where no arena of another
	 * planning overlaps the plan of the query */
	if (state->planload)
	{
		StringInfoData frag;
		StringInfoData cols;
		char	   *serialized;
		const char *sep = "";

		initStringInfo(&cols);
		for (int i = 0; i < natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, i);

			appendStringInfo(&cols, "%s%s %s", sep,
							 gp_fragment_col_name(tupdesc, i),
							 format_type_with_typemod(att->atttypid,
													  att->atttypmod));
			sep = ", ";
		}
		serialized = gp_fragment_plan(state->sql);
		initStringInfo(&frag);
		appendStringInfo(&frag, "SELECT * FROM gp.fragment_exec(%s)"
						 " AS f(%s)",
						 quote_literal_cstr(serialized), cols.data);
		query = gp_query_start(frag.data, only,
							   state->motion ?
							   gp_dtx_statement_snapshots(ss->ps.state) : NULL,
							   state->setup);
	}
	else
		query = gp_query_start(state->sql, only,
							   state->motion ?
							   gp_dtx_statement_snapshots(ss->ps.state) : NULL,
							   state->setup);
	done = false;
	PG_TRY();
	{
	while ((res = gp_query_next(query)) != NULL)
	{
		MemoryContext oldcontext;

		CHECK_FOR_INTERRUPTS();
		if (PQnfields(res) != natts)
			ereport(ERROR,
					errcode(ERRCODE_DATA_CORRUPTED),
					errmsg("a segment returned %d columns, but the aggregate has %d",
						   PQnfields(res), natts));

		ExecClearTuple(loadslot);
		oldcontext = MemoryContextSwitchTo(rowcxt);
		for (int i = 0; i < natts; i++)
		{
			StringInfoData buf;

			loadslot->tts_isnull[i] = true;
			loadslot->tts_values[i] = (Datum) 0;
			if (PQgetisnull(res, 0, i))
				continue;

			/* libpq ends every value with a zero byte, as the receive functions expect */
			buf.data = PQgetvalue(res, 0, i);
			buf.len = PQgetlength(res, 0, i);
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
		}

	ExecDropSingleTupleTableSlot(loadslot);
	MemoryContextDelete(rowcxt);
	done = true;
	}
	PG_FINALLY();
	{
		gp_query_end(query, done);
	}
	PG_END_TRY();
}


static void
gp_slice_load(GpSliceState *state)
{
	gp_dispatches_bump();

	/*
	 * A slice reads the fragments of other segments through the peers of its
	 * own query: the deparsed SQL of a motion pulls them with gp.peer_query,
	 * and the slice runs in an ordinary libpq session of the segment
	 */
	gp_slice_load_libpq(state);
}

static void
gp_slice_begin(CustomScanState *node, EState *estate, int eflags)
{
	GpSliceState *state = (GpSliceState *) node;
	CustomScan *cscan = (CustomScan *) node->ss.ps.plan;

	state->sql = strVal(linitial(cscan->custom_private));
	state->setup = list_length(cscan->custom_private) >= 6 &&
		IsA(list_nth(cscan->custom_private, 5), String) ?
		strVal(list_nth(cscan->custom_private, 5)) : NULL;
	state->planload = list_length(cscan->custom_private) >= 6 &&
		IsA(list_nth(cscan->custom_private, 5), Boolean) ?
		boolVal(list_nth(cscan->custom_private, 5)) : false;
	state->replicated = boolVal(lsecond(cscan->custom_private));
	state->motion = boolVal(lthird(cscan->custom_private));
	state->autonomous = boolVal(lfourth(cscan->custom_private));
	state->only = list_length(cscan->custom_private) >= 5 ?
		intVal(list_nth(cscan->custom_private, 4)) : 0;
}

static TupleTableSlot *
gp_slice_next(ScanState *ss)
{
	GpSliceState *state = (GpSliceState *) ss;
	TupleTableSlot *slot = ss->ss_ScanTupleSlot;

	gp_dtx_read_start(ss->ps.state);
	if (state->store == NULL)
		gp_slice_load(state);

	/* At the end the slot is empty, which is what ExecScan() looks for */
	(void) tuplestore_gettupleslot(state->store, true, false, slot);
	return slot;
}

static bool
gp_slice_recheck(ScanState *ss, TupleTableSlot *slot)
{
	return true;
}

static TupleTableSlot *
gp_slice_exec(CustomScanState *node)
{
	return ExecScan(&node->ss, gp_slice_next, gp_slice_recheck);
}

static void
gp_slice_end(CustomScanState *node)
{
	GpSliceState *state = (GpSliceState *) node;

	if (state->store != NULL)
		tuplestore_end(state->store);
	state->store = NULL;
}

/* The rows are all here, so a rescan reads them again from the store */
static void
gp_slice_rescan(CustomScanState *node)
{
	GpSliceState *state = (GpSliceState *) node;

	if (state->store != NULL)
		tuplestore_rescan(state->store);
	ExecScanReScan(&node->ss);
}

static void
gp_slice_explain(CustomScanState *node, List *ancestors, ExplainState *es)
{
	GpSliceState *state = (GpSliceState *) node;

	if (es->verbose)
		ExplainPropertyText("Remote SQL", state->sql, es);
}

static const CustomExecMethods gp_slice_exec_methods = {
	.CustomName = "GpSlice",
	.BeginCustomScan = gp_slice_begin,
	.ExecCustomScan = gp_slice_exec,
	.EndCustomScan = gp_slice_end,
	.ReScanCustomScan = gp_slice_rescan,
	.ExplainCustomScan = gp_slice_explain,
};

static Node *
gp_slice_create_state(CustomScan *cscan)
{
	GpSliceState *state = (GpSliceState *) newNode(sizeof(GpSliceState),
												   T_CustomScanState);

	state->css.flags = cscan->flags;
	state->css.methods = &gp_slice_exec_methods;
	/* A tuplestore hands out minimal tuples */
	state->css.slotOps = &TTSOpsMinimalTuple;
	return (Node *) state;
}

/*
 * Whether the query is an aggregate that the segments can compute whole:
 * one distributed table, nothing else.  For a table distributed by hash,
 * the grouping must include the whole key of the distribution, so that
 * every group is on one segment.  A copy of the query is returned for the
 * SQL of the segments, or NULL when the query is not such an aggregate.
 */
Query *
gp_slice_agg_query(Query *parse)
{
	RangeTblRef *ref;
	RangeTblEntry *rte;
	Index		rti;
	GpPolicy	policy;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		!parse->hasAggs)
		return NULL;
	if (parse->hasWindowFuncs || parse->hasSubLinks ||
		parse->setOperations != NULL || parse->cteList != NIL ||
		parse->groupingSets != NIL || parse->rowMarks != NIL ||
		parse->distinctClause != NIL)
		return NULL;

	/* One table, and the FROM is that table alone */
	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef))
		return NULL;
	ref = linitial_node(RangeTblRef, parse->jointree->fromlist);
	rti = ref->rtindex;
	rte = rt_fetch(rti, parse->rtable);
	if (rte->rtekind != RTE_RELATION || !gp_policy_get(rte->relid, &policy))
		return NULL;

	/* A replicated table is answered by one segment as a whole */
	if (policy.replicated)
		return gp_slice_query_copy(parse);

	/* A table by hash without a grouping cannot be answered by one segment */
	if (parse->groupClause == NIL)
		return NULL;

	return gp_slice_query_copy(parse);
}

/*
 * Replace the aggregate of the plan with a scan that runs it on the
 * segments, when the plan is the aggregate over the gather of the one
 * table.  The sort and the limit above the aggregate are left in place.
 */
bool
gp_slice_agg_plan(Query *original, Query *parse, PlannedStmt *stmt)
{
	/* Returns whether the plan was rewritten */
	Plan	   *parent = NULL;
	Plan	   *plan = stmt->planTree;
	bool		sort_above = false;
	Agg		   *agg;
	Plan	   *below;
	CustomScan *cscan;
	bool		replicated = false;
	bool		motion = false;
	GpLocus	locus;

	/* Find the aggregate, below whatever sorts and limits sit on top */
	while (plan != NULL && !IsA(plan, Agg))
	{
		if (plan->righttree != NULL)
			return false;
		if (IsA(plan, Sort))
			sort_above = true;
		parent = plan;
		plan = plan->lefttree;
	}
	if (plan == NULL)
		return false;
	agg = (Agg *) plan;

	/*
	 * A sorted aggregate answers the ORDER BY of the query by itself, with
	 * no sort on top: its replacement would not answer it.  A sort on top
	 * sorts the groups of the segments as it sorted the groups of the gather
	 */
	if (original->sortClause != NIL && !sort_above)
		return false;

	/* Below the aggregate there is the gather of the table and nothing else */
	below = agg->plan.lefttree;
	while (below != NULL && (IsA(below, Sort) || IsA(below, IncrementalSort)))
		below = below->lefttree;
	if (below == NULL || !gp_is_gather(below))
		return false;

	/*
	 * A grouping that names the segment itself keeps every group on one
	 * segment, whatever the distribution of the table is - by hash, by
	 * ranges or by values: the segments answer the whole aggregate, each
	 * for its own rows, and no group travels between them.  There is no
	 * bucket filter to build and no combine to run
	 */
	{
		/*
		 * The share of the coordinator is not on the segments: no slice of
		 * this table rides, and the coordinator answers over the gather
		 */
		RangeTblRef *ref = linitial_node(RangeTblRef,
										 original->jointree->fromlist);
		RangeTblEntry *rte = rt_fetch(ref->rtindex, original->rtable);
		GpPolicy	policy;

		if (rte->rtekind == RTE_RELATION &&
			gp_policy_get(rte->relid, &policy) &&
			gp_policy_has_coordinator(&policy))
			return false;
	}
	if (gp_slice_segment_keys(parse))
	{
		if (list_length(agg->plan.targetlist) !=
			list_length(original->targetList))
			return false;
		cscan = gp_slice_make(&agg->plan, original, false, false,
							  original->sortClause);
		if (parent == NULL)
			stmt->planTree = &cscan->scan.plan;
		else
			parent->lefttree = &cscan->scan.plan;
		return true;
	}

	locus = gp_locus_plan(&agg->plan, stmt->rtable, stmt->subplans);
	if (locus.kind == GP_LOCUS_COORDINATOR)
	{
		/*
		 * A grouping that is not colocated moves no row of the table when
		 * the aggregate answers in phases: the segments combine partials
		 * instead.  Otherwise it can still move by its columns.
		 */
		if (gp_slice_agg_two_phase(parse, agg, below))
			return true;
		if (!gp_slice_agg_locus(original, agg, below, &replicated, &motion, &locus))
			return false;
	}
	else
		replicated = locus.kind == GP_LOCUS_ONE_SEGMENT;

	/* The columns the segments return are the target list of the aggregate */
	if (list_length(agg->plan.targetlist) !=
		list_length(original->targetList))
		return false;

	cscan = gp_slice_make(&agg->plan, original, replicated, motion,
						  original->sortClause);

	if (parent == NULL)
		stmt->planTree = &cscan->scan.plan;
	else
		parent->lefttree = &cscan->scan.plan;

	return true;

}

/* One nonrecursive CTE over one distributed table */
Query *
gp_slice_cte_query(Query *parse)
{
	CommonTableExpr *cte;
	RangeTblEntry *rte;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		parse->hasAggs || parse->hasWindowFuncs || parse->hasSubLinks ||
		parse->hasTargetSRFs || parse->hasRowSecurity ||
		parse->setOperations != NULL || parse->groupClause != NIL ||
		parse->groupingSets != NIL || parse->distinctClause != NIL ||
		parse->rowMarks != NIL || list_length(parse->cteList) != 1)
		return NULL;
	cte = linitial_node(CommonTableExpr, parse->cteList);
	if (cte->cterecursive || !gp_slice_union_leaf((Query *) cte->ctequery))
		return NULL;
	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef))
		return NULL;
	rte = rt_fetch(linitial_node(RangeTblRef, parse->jointree->fromlist)->rtindex,
					 parse->rtable);
	if (rte->rtekind != RTE_CTE)
		return NULL;
	return gp_slice_query_copy(parse);
}

/* Replace a CteScan by the whole query, including its CTE */
bool
gp_slice_cte_plan(Query *original, PlannedStmt *stmt)
{
	Plan	   *parent = NULL;
	Plan	   *plan = stmt->planTree;
	bool		sort_above = false;
	GpLocus	locus;
	CustomScan *cscan;

	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit)))
	{
		if (IsA(plan, Sort))
			sort_above = true;
		parent = plan;
		plan = plan->lefttree;
	}
	if (plan == NULL || !IsA(plan, CteScan))
		return false;
	if (original->sortClause != NIL && !sort_above)
		return false;

	locus = gp_locus_plan(plan, stmt->rtable, stmt->subplans);
	if (locus.kind == GP_LOCUS_COORDINATOR)
		return false;
	if (list_length(plan->targetlist) != list_length(original->targetList))
		return false;
	cscan = gp_slice_make(plan, original,
						  locus.kind == GP_LOCUS_ONE_SEGMENT, false,
						  original->sortClause);
	if (parent == NULL)
		stmt->planTree = &cscan->scan.plan;
	else
		parent->lefttree = &cscan->scan.plan;
	stmt->parallelModeNeeded = false;
	return true;
}

/* Whether the plan below reads a distributed table through a gather */
static bool
gp_slice_plan_has_gather(Plan *plan)
{
	if (plan == NULL)
		return false;
	if (gp_is_gather(plan))
		return true;
	if (gp_slice_plan_has_gather(plan->lefttree) ||
		gp_slice_plan_has_gather(plan->righttree))
		return true;
	if (IsA(plan, SubqueryScan))
		return gp_slice_plan_has_gather(((SubqueryScan *) plan)->subplan);
	if (IsA(plan, Append))
	{
		foreach_ptr(Plan, child, ((Append *) plan)->appendplans)
			if (gp_slice_plan_has_gather(child))
				return true;
	}
	if (IsA(plan, MergeAppend))
	{
		foreach_ptr(Plan, child, ((MergeAppend *) plan)->mergeplans)
			if (gp_slice_plan_has_gather(child))
				return true;
	}
	return false;
}

/*
 * The context of the pull-up of a wrapper body: the aggregate query under
 * the wrapper and the place of the wrapper's derived table.  Every variable
 * of the wrapper names a column of that table, and the pull-up answers with
 * the expression of the column the aggregate carries
 */
typedef struct GpCtePullupContext
{
	Query	   *sub;
	Index		rti;
	bool		ok;
} GpCtePullupContext;

static Node *
gp_slice_cte_pullup_mutator(Node *node, GpCtePullupContext *context)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;
		TargetEntry *tle;

		if (var->varno != context->rti || var->varlevelsup != 0 ||
			var->varattno <= 0 ||
			var->varattno > list_length(context->sub->targetList))
		{
			context->ok = false;
			return node;
		}
		tle = list_nth(context->sub->targetList, var->varattno - 1);
		return (Node *) copyObject(tle->expr);
	}
	return expression_tree_mutator(node, gp_slice_cte_pullup_mutator,
								   (void *) context);
}

/*
 * The body of a CTE that stands over the aggregate of one derived table of
 * its FROM list: a projection over the columns of the aggregate in their
 * order and a condition over them.  The projection and the condition fold
 * into the query of the aggregate: the columns of the answer past the
 * columns of the aggregate append to it as expressions over them, and the
 * condition rides into the HAVING, whose expressions may read the results
 * of the aggregates.  TPC-DS q39 reads its inv so.  The flattened query
 * answers NULL when the wrapper carries anything else.
 *
 * The wrapper whose every entry is one plain aggregate over the columns
 * of the aggregate flattens too: the answer is one aggregate over the
 * whole answer of the query of the aggregate (the max of query23 and of
 * its shape B reads the sums of the customers so).  The caller keeps the
 * planned aggregates of the wrapper above the combine of the split, for
 * the answer of the CTE keeps its columns, and learns of such a wrapper
 * by the flag
 */
static Query *
gp_slice_cte_body_pullup(Query *body, bool *wrapagg)
{
	GpCtePullupContext context;
	RangeTblRef *ref;
	RangeTblEntry *rte;
	Query	   *sub;
	Query	   *raw;
	ListCell   *lc;
	Index		rti;
	int			arity;

	*wrapagg = false;
	if (!IsA(body->jointree, FromExpr) ||
		list_length(body->jointree->fromlist) != 1 ||
		!IsA(linitial(body->jointree->fromlist), RangeTblRef))
		return NULL;
	ref = linitial_node(RangeTblRef, body->jointree->fromlist);
	rti = ref->rtindex;
	rte = rt_fetch(rti, body->rtable);
	if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
		rte->lateral || rte->self_reference)
		return NULL;
	sub = rte->subquery;

	/* The aggregate under the wrapper: a grouped aggregate query */
	if (sub->commandType != CMD_SELECT || !sub->hasAggs ||
		sub->groupClause == NIL || sub->setOperations != NULL ||
		sub->distinctClause != NIL || sub->groupingSets != NIL ||
		sub->hasWindowFuncs || sub->hasSubLinks || sub->cteList != NIL ||
		sub->limitCount != NULL || sub->limitOffset != NULL ||
		sub->sortClause != NIL || sub->havingQual != NULL)
		return NULL;

	/* The wrapper itself carries no machinery of its own */
	if (body->setOperations != NULL || body->distinctClause != NIL ||
		body->groupingSets != NIL || body->hasWindowFuncs ||
		body->hasSubLinks || body->cteList != NIL ||
		body->groupClause != NIL || body->sortClause != NIL ||
		body->limitCount != NULL || body->limitOffset != NULL)
		return NULL;

	arity = 0;
	foreach(lc, sub->targetList)
		if (!lfirst_node(TargetEntry, lc)->resjunk)
			arity++;

	/*
	 * The wrapper of the plain aggregates: a condition over the results of
	 * the aggregates has no fold of its own, and every entry of the answer
	 * is one aggregate whose every argument names one column of the
	 * aggregate in its order
	 */
	if (body->hasAggs)
	{
		int			nagg = 0;

		if (body->jointree->quals != NULL)
			return NULL;
		foreach(lc, body->targetList)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);
			Aggref	   *aggref;
			ListCell   *la;

			if (tle->resjunk)
				continue;
			if (!IsA(tle->expr, Aggref))
				return NULL;
			aggref = (Aggref *) tle->expr;
			if (aggref->aggdistinct != NIL || aggref->aggorder != NIL ||
				aggref->aggfilter != NULL || aggref->aggstar ||
				aggref->args == NIL)
				return NULL;
			foreach(la, aggref->args)
			{
				Node	   *arg = lfirst(la);
				Var		   *var;

				/*
				 * The parse names the args of an aggregate by the entries
				 * of a list of its own: the argument stands in the entry
				 */
				if (arg != NULL && IsA(arg, TargetEntry))
					arg = (Node *) ((TargetEntry *) arg)->expr;
				if (!IsA(arg, Var))
					return NULL;
				var = (Var *) arg;
				if (var->varno != rti || var->varlevelsup != 0 ||
					var->varattno <= 0 || var->varattno > arity)
					return NULL;
			}
			nagg++;
		}
		if (nagg == 0)
			return NULL;
		*wrapagg = true;
		return copyObject(sub);
	}

	/*
	 * The columns of the answer stand in the order of the columns of the
	 * aggregate: the first columns pass through, one column of the
	 * aggregate each, and the columns past them are expressions over the
	 * columns of the aggregate (the cov of TPC-DS q39 reads its stdev and
	 * its mean so)
	 */
	foreach(lc, body->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Var		   *var;

		if (tle->resjunk || tle->resno > arity)
			continue;
		if (!IsA(tle->expr, Var))
			return NULL;
		var = (Var *) tle->expr;
		if (var->varno != rti || var->varlevelsup != 0 ||
			var->varattno != tle->resno)
			return NULL;
	}

	context.sub = sub;
	context.rti = rti;
	context.ok = true;
	raw = copyObject(sub);
	foreach(lc, body->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		TargetEntry *newtle;
		Node	   *expr;

		if (tle->resjunk || tle->resno <= arity)
			continue;
		expr = gp_slice_cte_pullup_mutator((Node *) tle->expr, &context);
		if (!context.ok || expr == NULL)
			return NULL;
		newtle = copyObject(tle);
		newtle->expr = (Expr *) expr;
		raw->targetList = lappend(raw->targetList, newtle);
	}

	/* The condition of the wrapper reads the results of the aggregates */
	if (body->jointree->quals != NULL)
	{
		Node	   *qual = gp_slice_cte_pullup_mutator(body->jointree->quals,
													   &context);

		if (!context.ok || qual == NULL)
			return NULL;
		raw->havingQual = qual;
	}
	return raw;
}

/*
 * The final expressions of the combine of a slice read the columns of the
 * answer of the segments by the place of the outer tuple.  A sort above the
 * combine keeps the columns of the combine, and a place past them fails the
 * explain of the statement: the sort projects nothing (a sort hands the
 * tuples of its input up whole), so its columns exist for the explain
 * alone, and every column of the segments they read names itself as the
 * column of the CTE that carries it
 */
static Node *
gp_slice_cte_sort_vars(Node *node, CustomScan **cscan_p)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, Var) && ((Var *) node)->varno == OUTER_VAR &&
		((Var *) node)->varattno > 0 &&
		((Var *) node)->varattno <= list_length((*cscan_p)->custom_scan_tlist))
	{
		TargetEntry *tle = list_nth((*cscan_p)->custom_scan_tlist,
									((Var *) node)->varattno - 1);

		return (Node *) copyObject(tle->expr);
	}
	return expression_tree_mutator(node, gp_slice_cte_sort_vars,
								   (void *) cscan_p);
}

/*
 * The columns of the answer of a slice name themselves by the columns of
 * the entry of the statement the query reads it by, and the explain of the
 * statement deparses them against that entry: the places past the columns
 * of the query (the partial entries of the split aggregates) carry names
 * of their own, after their numbers.  The types of the columns are the
 * types of the expressions the segments answer
 */
static void
gp_slice_descriptor_rename(CustomScan *cscan, Index rti, RangeTblEntry *rte)
{
	ListCell   *lc;

	foreach(lc, cscan->custom_scan_tlist)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		while (tle->resno > list_length(rte->eref->colnames))
			rte->eref->colnames =
				lappend(rte->eref->colnames,
						makeString(psprintf("partial%d",
											list_length(rte->eref->colnames) + 1)));
	}
	foreach(lc, cscan->custom_scan_tlist)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Var		   *var = makeVar(rti, tle->resno,
									 exprType((Node *) tle->expr),
									 exprTypmod((Node *) tle->expr),
									 exprCollation((Node *) tle->expr), 0);

		tle->expr = (Expr *) var;
	}
}

/*
 * Replace the aggregate of a CTE with a scan that runs it on the segments,
 * in the subplan with the given number.  The outer query keeps its plan:
 * it sees the same rows of the CTE as before.  A CTE whose grouping covers
 * the key of the distribution is answered where the table is; over another
 * grouping the rows of the table move by the grouping columns, so every
 * group is whole on one segment.
 */
static bool
gp_slice_cte_agg_apply(Query *original, PlannedStmt *stmt, int cteplanid)
{
	Plan	   *subplan = NULL;
	Plan	   *parent = NULL;
	Plan	   *plan;
	Plan	   *below;
	Agg		   *agg;
	bool		replicated = false;
	bool		motion = false;
	bool		replanned = false;
	bool		wrapagg = false;
	GpLocus		locus;

	/*
	 * The ORDER BY of the CTE leaves a sort inside the subplan, above the
	 * aggregate, and may add its keys to the columns of the segments.  The
	 * replacement is not made for that case: such a CTE stays on the
	 * coordinator.
	 */
	if (original->sortClause != NIL)
	{
		return false;
	}

	/*
	 * A wrapper over the aggregate of one derived table folds into the
	 * query of the aggregate: the plan replans without the wrapper, and the
	 * machinery of the segments reads a body it knows (TPC-DS q39 reads its
	 * inv so).  The statement takes the fresh plan at the replacement below.
	 * The answer of the body keeps the columns of the CTE, and the answer
	 * of the segments carries the partial entries of the split aggregates
	 * past them: the columns of the answer of the CTE name those entries
	 * too, at the replacement below
	 */
	{
		Query	   *flat = gp_slice_cte_body_pullup(original, &wrapagg);

		if (flat != NULL)
		{
			PlannedStmt *psub;

			psub = standard_planner(copyObject(flat), NULL, 0, NULL, NULL);
			original = flat;
			subplan = psub->planTree;
			replanned = true;
		}
	}

	/* Find the aggregate of the subplan, below its sorts and limits */
	if (subplan == NULL)
		subplan = list_nth(stmt->subplans, cteplanid - 1);
	plan = subplan;
	while (plan != NULL && !IsA(plan, Agg))
	{
		if (plan->righttree != NULL)
		{
			return false;
		}
		parent = plan;
		plan = plan->lefttree;
	}
	if (plan == NULL)
	{
		return false;
	}
	agg = (Agg *) plan;

	/* Below the aggregate there is the gather of the table and nothing
	 * else, or the join of the gather with the copies every segment
	 * holds, grouped by the key of the hashed table */
	below = agg->plan.lefttree;
	while (below != NULL && (IsA(below, Sort) || IsA(below, IncrementalSort)))
		below = below->lefttree;
	if (below == NULL)
	{
		return false;
	}
	if (!gp_is_gather(below))
	{
		PlannedStmt sub;
		bool		sorted;
		ListCell   *lg;

		/*
		 * The body of a join answers the machinery of the join whole:
		 * the subplan of the CTE is a plan of its own, and the rtable
		 * of the statement is the rtable of the subplan too.  A body
		 * without a gather reads the copies of the coordinator
		 */
		if (parent != NULL || !gp_slice_plan_has_gather(below))
		{
			return false;
		}

		/*
		 * A sorted aggregation hands the order of its groups up, and a
		 * scan of the CTE may answer an ORDER BY of the outer query with
		 * no sort of its own: the replacement keeps the order with a
		 * sort of its own.  The keys of the sort are the grouping
		 * columns of the body, and every one of them must survive in the
		 * target list of the replacement
		 */
		sorted = agg->aggstrategy == AGG_SORTED || agg->aggstrategy == AGG_MIXED;
		if (sorted)
		{
			foreach(lg, original->groupClause)
			{
				SortGroupClause *sc = lfirst_node(SortGroupClause, lg);
				bool		found = false;
				ListCell   *lt;

				foreach(lt, agg->plan.targetlist)
				{
					TargetEntry *tle = lfirst_node(TargetEntry, lt);

					if (tle->ressortgroupref == sc->tleSortGroupRef)
					{
						found = true;
						break;
					}
				}
				if (!found)
					return false;
			}
		}
		memcpy(&sub, stmt, sizeof(PlannedStmt));
		sub.planTree = subplan;

		/*
		 * The fresh plan of a flattened wrapper reads the range table of the
		 * flattened query, not the one of the statement
		 */
		if (replanned)
			sub.rtable = original->rtable;
		gp_slice_machinery_rides = true;
		if (!gp_slice_join_plan(original, &sub, 0, 0))
		{
			gp_slice_machinery_rides = false;
			return false;
		}
		gp_slice_machinery_rides = false;
		if (sorted)
			sub.planTree = (Plan *) make_sort_from_sortclauses(original->groupClause,
															   sub.planTree);

		/*
		 * The descriptor of the slice names its columns by the numbers
		 * of the rtable of the CTE, and EXPLAIN deparses it against the
		 * rtable of the whole statement: name every column as the
		 * column of the CTE that it is
		 */
		{
			Plan	   *walk = sub.planTree;
			CustomScan *cscan;
			RangeTblEntry *cter = NULL;
			Index		varno = 0;
			bool		found = false;

			while (walk != NULL && !IsA(walk, CustomScan))
			{
				if (walk->righttree != NULL)
				{
					walk = NULL;
					break;
				}
				walk = walk->lefttree;
			}
			if (walk == NULL)
				return false;
			cscan = (CustomScan *) walk;

			foreach_node(RangeTblEntry, rte, stmt->rtable)
			{
				varno++;
				if (rte->rtekind == RTE_CTE)
				{
					cter = rte;
					found = true;
					break;
				}
			}
			if (!found)
				return false;
			gp_slice_descriptor_rename(cscan, varno, cter);

			/*
			 * A sort that reads the scan shares its columns, and the
			 * columns of a scan name themselves by the place of their
			 * index, which the deparse of the statement does not read: the
			 * columns of the sort name themselves as the columns of the
			 * CTE, the way the descriptor of the slice does.  A sort above
			 * the combine of the split aggregates keeps the columns of the
			 * combine, and the places of the segments past them name
			 * themselves by the columns of the CTE
			 */
			if (IsA(sub.planTree, Sort))
			{
				if (outerPlan(sub.planTree) == (Plan *) cscan)
					sub.planTree->targetlist =
						copyObject(cscan->custom_scan_tlist);
				else
					sub.planTree->targetlist = (List *)
						gp_slice_cte_sort_vars((Node *) sub.planTree->targetlist,
											   &cscan);
			}
		}

		/*
		 * The aggregates of a wrapper of the plain aggregates ride above
		 * the combine: the chain of their planned nodes leaves the plan of
		 * the body whole, down to the first aggregate, and every variable
		 * of the chain names a column of the combine by the place of the
		 * column.  The answer of the CTE keeps its columns (the max of
		 * query23 keeps its tpcds_cmax), and the reader sees the whole
		 * answer as before.  A chain of another form stays behind: the
		 * coordinator answers the body whole
		 */
		if (wrapagg)
		{
			Plan	   *orig = list_nth(stmt->subplans, cteplanid - 1);
			Plan	   *chain = orig;
			Plan	   *combine = sub.planTree;
			Agg		   *wagg;
			ListCell   *lt;
			ListCell   *la;

			while (chain != NULL && !IsA(chain, Agg))
			{
				if (chain->righttree != NULL ||
					!(IsA(chain, Sort) || IsA(chain, IncrementalSort)))
					return false;
				chain = chain->lefttree;
			}
			if (chain == NULL)
				return false;
			wagg = (Agg *) chain;
			if (wagg->numCols != 0 || wagg->plan.qual != NULL)
				return false;
			while (combine != NULL && !IsA(combine, Agg))
			{
				if (combine->righttree != NULL)
					return false;
				combine = combine->lefttree;
			}
			if (combine == NULL)
				return false;
			foreach(lt, wagg->plan.targetlist)
			{
				TargetEntry *tle = lfirst_node(TargetEntry, lt);
				Aggref	   *aggref;

				if (!IsA(tle->expr, Aggref))
					return false;
				aggref = (Aggref *) tle->expr;
				if (aggref->aggdistinct != NIL || aggref->aggorder != NIL ||
					aggref->aggfilter != NULL)
					return false;
				foreach(la, aggref->args)
				{
					Node	   *arg = lfirst(la);
					Var		   *var;
					TargetEntry *ctle;

					/*
					 * The parse names the args of an aggregate by the
					 * entries of a list of its own: the argument stands in
					 * the entry
					 */
					if (arg != NULL && IsA(arg, TargetEntry))
						arg = (Node *) ((TargetEntry *) arg)->expr;
					if (!IsA(arg, Var))
						return false;
					var = (Var *) arg;
					if (var->varno != OUTER_VAR || var->varlevelsup != 0 ||
						var->varattno <= 0 ||
						var->varattno > list_length(combine->targetlist))
						return false;
					ctle = list_nth(combine->targetlist, var->varattno - 1);
					if (exprType((Node *) ctle->expr) != var->vartype ||
						exprTypmod((Node *) ctle->expr) != var->vartypmod)
						return false;
				}
			}
			wagg->plan.lefttree = sub.planTree;
			sub.planTree = orig;
		}
		lfirst(list_nth_cell(stmt->subplans, cteplanid - 1)) = sub.planTree;
		return true;
	}

	/*
	 * A sorted aggregation hands the order of its groups up: the planner
	 * may plan a merge join above the scan of the CTE in the faith that the
	 * scan comes out sorted, and the answer of the segments arrives in no
	 * order.  Keep such a CTE on the coordinator.  The machinery of the
	 * join keeps the sorts of the subplan, so the check is of the
	 * single-table path alone
	 */
	if (agg->aggstrategy == AGG_SORTED || agg->aggstrategy == AGG_MIXED)
		return false;

	/*
	 * The fresh plan of a flattened wrapper reads the range table of the
	 * flattened query, and the machinery of the single table reads the
	 * policies of its tables by the range table of the statement: such a
	 * body stays behind until that machinery names the range table it reads
	 */
	if (replanned)
		return false;

	locus = gp_locus_plan(&agg->plan, stmt->rtable, stmt->subplans);
	if (locus.kind == GP_LOCUS_COORDINATOR)
	{
		/* A grouping that is not colocated can still move by its columns */
		if (!gp_slice_agg_locus(original, agg, below, &replicated, &motion, &locus))
			return false;
	}
	else
		replicated = locus.kind == GP_LOCUS_ONE_SEGMENT;

	/* The segments answer the whole CTE: one table, one aggregate */
	return gp_slice_cte_agg_replace(original, stmt, cteplanid, parent, agg,
									replicated, motion);
}

/*
 * Replace the aggregate of the CTE, in the subplan with the given number,
 * with a scan that runs it on the segments.  The query of the CTE carries
 * the pulls of its motion already: the caller has rewritten its table
 */
static bool
gp_slice_cte_agg_replace(Query *ctequery, PlannedStmt *stmt, int cteplanid,
						 Plan *parent, Agg *agg, bool replicated, bool motion)
{
	ListCell   *lc;
	Index		varno;
	bool		found = false;
	CustomScan *cscan;

	/* The columns the segments return are the target list of the CTE */
	if (list_length(agg->plan.targetlist) !=
		list_length(ctequery->targetList))
		return false;

	cscan = gp_slice_make(&agg->plan, ctequery, replicated, motion,
						  ctequery->sortClause);

	/*
	 * gp_slice_make keeps the target list of the query as the descriptor of
	 * what the segments return.  That list names its columns by the numbers
	 * of the rtable of the CTE, and a grouping column may name the grouping
	 * itself; EXPLAIN deparses the descriptor against the rtable of the
	 * whole statement.  Name every column as the column of the CTE that it
	 * is.
	 */
	varno = 0;
	foreach_node(RangeTblEntry, rte, stmt->rtable)
	{
		varno++;
		if (rte->rtekind == RTE_CTE)
		{
			found = true;
			break;
		}
	}
	if (!found)
		return false;
	foreach(lc, cscan->custom_scan_tlist)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Var		   *var = makeVar(varno, tle->resno,
									 exprType((Node *) tle->expr),
									 exprTypmod((Node *) tle->expr),
									 exprCollation((Node *) tle->expr), 0);

		tle->expr = (Expr *) var;
	}

	if (parent == NULL)
		lfirst(list_nth_cell(stmt->subplans, cteplanid - 1)) = &cscan->scan.plan;
	else
		parent->lefttree = &cscan->scan.plan;

	return true;
}

/* A window query over one distributed table, with every partition local */
Query *
gp_slice_window_query(Query *parse)
{
	RangeTblEntry *rte;
	GpPolicy	policy;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		!parse->hasWindowFuncs || parse->hasAggs || parse->hasSubLinks ||
		parse->hasTargetSRFs || parse->hasRowSecurity ||
		parse->setOperations != NULL || parse->cteList != NIL ||
		parse->groupClause != NIL || parse->groupingSets != NIL ||
		parse->distinctClause != NIL || parse->rowMarks != NIL)
		return NULL;
	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef) ||
		parse->jointree->quals != NULL)
		return NULL;
	rte = rt_fetch(linitial_node(RangeTblRef, parse->jointree->fromlist)->rtindex,
					 parse->rtable);
	if (rte->rtekind != RTE_RELATION || !gp_policy_get(rte->relid, &policy))
		return NULL;
	return gp_slice_query_copy(parse);
}

/* Replace a WindowAgg whose partitions all fit their distribution key */
bool
gp_slice_window_plan(Query *original, PlannedStmt *stmt)
{
	Plan	   *parent = NULL;
	Plan	   *plan = stmt->planTree;
	bool		sort_above = false;
	GpLocus	locus;
	CustomScan *cscan;

	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit) ||
							IsA(plan, IncrementalSort)))
	{
		if (IsA(plan, IncrementalSort))
		{
			Sort	   *full = makeNode(Sort);

			*full = ((IncrementalSort *) plan)->sort;
			full->plan.type = T_Sort;

			/* A distributed answer has no presorted input for IncrementalSort */
			full->plan.lefttree = plan->lefttree;
			if (parent != NULL)
				parent->lefttree = (Plan *) full;
			parent = (Plan *) full;
			plan = plan->lefttree;
			sort_above = true;
			continue;
		}
		if (IsA(plan, Sort))
			sort_above = true;
		parent = plan;
		plan = plan->lefttree;
	}
	if (plan == NULL || !IsA(plan, WindowAgg))
		return false;
	if (original->sortClause != NIL && !sort_above)
		return false;

	locus = gp_locus_plan(plan, stmt->rtable, stmt->subplans);
	if (locus.kind == GP_LOCUS_COORDINATOR)
		return false;
	if (list_length(plan->targetlist) != list_length(original->targetList))
		return false;
	cscan = gp_slice_make(plan, original,
						  locus.kind == GP_LOCUS_ONE_SEGMENT, false,
						  original->sortClause);
	if (parent == NULL)
		stmt->planTree = &cscan->scan.plan;
	else
		parent->lefttree = &cscan->scan.plan;
	stmt->parallelModeNeeded = false;
	return true;
}

/* A DISTINCT query is local when its output rows share one distribution key */
Query *
gp_slice_distinct_query(Query *parse)
{
	RangeTblEntry *rte;
	GpPolicy	policy;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		parse->distinctClause == NIL || parse->hasWindowFuncs ||
		parse->hasSubLinks || parse->hasTargetSRFs || parse->hasRowSecurity ||
		parse->setOperations != NULL || parse->cteList != NIL ||
		parse->groupingSets != NIL || parse->rowMarks != NIL)
		return NULL;
	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef) ||
		parse->jointree->quals != NULL)
		return NULL;
	rte = rt_fetch(linitial_node(RangeTblRef, parse->jointree->fromlist)->rtindex,
					 parse->rtable);
	if (rte->rtekind != RTE_RELATION || !gp_policy_get(rte->relid, &policy))
		return NULL;
	return gp_slice_query_copy(parse);
}

/* Replace a Unique or a distinct aggregate whose keys are all local */
bool
gp_slice_distinct_plan(Query *original, PlannedStmt *stmt)
{
	Plan	   *parent = NULL;
	Plan	   *plan = stmt->planTree;
	bool		sort_above = false;
	GpLocus	locus;
	CustomScan *cscan;

	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit) ||
							IsA(plan, Unique)))
	{
		if (IsA(plan, Sort))
			sort_above = true;
		parent = plan;
		plan = plan->lefttree;
	}
	if (plan == NULL)
		return false;
	if (original->sortClause != NIL && !sort_above)
		return false;

	locus = gp_locus_plan(plan, stmt->rtable, stmt->subplans);
	if (locus.kind == GP_LOCUS_COORDINATOR)
		return false;
	if (list_length(plan->targetlist) != list_length(original->targetList))
		return false;
	cscan = gp_slice_make(plan, original,
						  locus.kind == GP_LOCUS_ONE_SEGMENT, false,
						  original->sortClause);
	if (parent == NULL)
		stmt->planTree = &cscan->scan.plan;
	else
		parent->lefttree = &cscan->scan.plan;
	stmt->parallelModeNeeded = false;
	return true;
}

static bool
gp_slice_grouping_key(Query *parse, const GpPolicy *policy, GroupingSet *gs)
{
	ListCell   *lc;

	if (gs->kind == GROUPING_SET_SETS)
	{
		/* GROUPING SETS ((a), (a)) has one extra list wrapper */
		foreach(lc, gs->content)
		{
			if (!gp_slice_grouping_key(parse, policy,
									   lfirst_node(GroupingSet, lc)))
				return false;
		}
		return true;
	}
	if (gs->kind != GROUPING_SET_SIMPLE || gs->content == NIL)
		return false;
	for (int k = 0; k < policy->nkeys; k++)
	{
		bool		found = false;

		foreach(lc, gs->content)
		{
			Index		ref = lfirst_int(lc);
			TargetEntry *tle = get_sortgroupref_tle(ref, parse->targetList);
			Var		   *var;

			if (!IsA(tle->expr, Var))
				return false;
			var = (Var *) tle->expr;
			if (var->varattno == policy->keys[k])
			{
				found = true;
				break;
			}
		}
		if (!found)
			return false;
	}
	return true;
}

/* Every grouping set must contain the whole distribution key and be nonempty */
static bool
gp_slice_grouping_keys(Query *parse, const GpPolicy *policy)
{
	ListCell   *lc;

	foreach(lc, parse->groupingSets)
	{
		if (!gp_slice_grouping_key(parse, policy,
								   lfirst_node(GroupingSet, lc)))
			return false;
	}
	return true;
}

/* A GROUPING SETS query whose every set keeps its groups on one segment */
Query *
gp_slice_grouping_query(Query *parse)
{
	RangeTblEntry *rte;
	GpPolicy	policy;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		!parse->hasAggs || parse->groupingSets == NIL ||
		parse->hasWindowFuncs || parse->hasSubLinks || parse->hasTargetSRFs ||
		parse->hasRowSecurity || parse->setOperations != NULL ||
		parse->cteList != NIL || parse->distinctClause != NIL ||
		parse->rowMarks != NIL)
		return NULL;
	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef) ||
		parse->jointree->quals != NULL)
		return NULL;
	rte = rt_fetch(linitial_node(RangeTblRef, parse->jointree->fromlist)->rtindex,
					 parse->rtable);
	if (rte->rtekind != RTE_RELATION || !gp_policy_get(rte->relid, &policy) ||
		!gp_slice_grouping_keys(parse, &policy))
		return NULL;
	return gp_slice_query_copy(parse);
}

/* Replace an aggregate whose every grouping set covers the distribution key */
bool
gp_slice_grouping_plan(Query *original, PlannedStmt *stmt)
{
	Plan	   *parent = NULL;
	Plan	   *plan = stmt->planTree;
	bool		sort_above = false;
	Agg		   *agg;
	GpLocus	locus;
	CustomScan *cscan;

	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit)))
	{
		if (IsA(plan, Sort))
			sort_above = true;
		parent = plan;
		plan = plan->lefttree;
	}
	if (plan == NULL || !IsA(plan, Agg))
		return false;
	if (original->sortClause != NIL && !sort_above)
		return false;
	agg = (Agg *) plan;
	locus = gp_locus_plan(&agg->plan, stmt->rtable, stmt->subplans);
	if (locus.kind == GP_LOCUS_COORDINATOR)
		return false;
	if (list_length(agg->plan.targetlist) != list_length(original->targetList))
		return false;
	cscan = gp_slice_make(&agg->plan, original,
						  locus.kind == GP_LOCUS_ONE_SEGMENT, false,
						  original->sortClause);
	if (parent == NULL)
		stmt->planTree = &cscan->scan.plan;
	else
		parent->lefttree = &cscan->scan.plan;
	stmt->parallelModeNeeded = false;
	return true;
}

/* Whether the DISTINCT of an arm of a set operation rides in its slice */
static bool gp_slice_arm_distinct_ok = false;
/* The fragment of a query whose window groups at a level below the top
 * travels to its segment as the plan the coordinator makes, and the
 * segment replays it instead of planning the query of the fragment by
 * the default estimates of its own.  The serialization happens at the
 * load, outside the planner, where no arena of another planning
 * overlaps the plan of the query */
static bool gp_slice_deep_load = false;

/* A UNION ALL leaf reads one distributed table and nothing else */
static bool
gp_slice_union_leaf(Query *query)
{
	RangeTblEntry *rte;
	GpPolicy	policy;

	if (query->commandType != CMD_SELECT || query->setOperations != NULL ||
		query->hasAggs || query->hasWindowFuncs || query->hasSubLinks ||
		query->hasTargetSRFs || query->hasRowSecurity || query->cteList != NIL ||
		query->groupClause != NIL || query->groupingSets != NIL ||
		query->distinctClause != NIL || query->rowMarks != NIL ||
		query->sortClause != NIL || query->limitCount != NULL ||
		query->limitOffset != NULL)
		return false;
	if (!IsA(query->jointree, FromExpr) ||
		list_length(query->jointree->fromlist) != 1 ||
		!IsA(linitial(query->jointree->fromlist), RangeTblRef) ||
		query->jointree->quals != NULL)
		return false;
	rte = rt_fetch(linitial_node(RangeTblRef, query->jointree->fromlist)->rtindex,
					 query->rtable);
	return rte->rtekind == RTE_RELATION && gp_policy_get(rte->relid, &policy);
}

/* Every operation of the tree must be UNION ALL over such a leaf */
static bool
gp_slice_union_tree(Query *parse, Node *node)
{
	SetOperationStmt *setop;
	RangeTblEntry *rte;

	if (IsA(node, RangeTblRef))
	{
		rte = rt_fetch(((RangeTblRef *) node)->rtindex, parse->rtable);
		return rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			gp_slice_union_leaf(rte->subquery);
	}
	if (!IsA(node, SetOperationStmt))
		return false;
	setop = (SetOperationStmt *) node;
	return (setop->op == SETOP_UNION || setop->op == SETOP_INTERSECT ||
			setop->op == SETOP_EXCEPT) &&
		gp_slice_union_tree(parse, setop->larg) &&
		gp_slice_union_tree(parse, setop->rarg);
}

Query *
gp_slice_union_query(Query *parse)
{
	bool		above = false;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		parse->hasWindowFuncs || parse->hasSubLinks || parse->hasTargetSRFs ||
		parse->hasRowSecurity || parse->cteList != NIL ||
		parse->groupClause != NIL || parse->groupingSets != NIL ||
		parse->rowMarks != NIL)
		return NULL;
	if (parse->setOperations == NULL)
	{
		RangeTblEntry *rte;

		/*
		 * The operation rides in the only subquery of the FROM, and an
		 * aggregate of the query reads the whole answer of it: the
		 * machinery lifts the operation here, the aggregate of the
		 * coordinator reads the pairs whole
		 */
		if (parse->jointree == NULL || !IsA(parse->jointree, FromExpr) ||
			list_length(parse->jointree->fromlist) != 1 ||
			parse->jointree->quals != NULL ||
			!IsA(linitial(parse->jointree->fromlist), RangeTblRef))
			return NULL;
		rte = rt_fetch(linitial_node(RangeTblRef,
									 parse->jointree->fromlist)->rtindex,
					   parse->rtable);
		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
			rte->subquery->setOperations == NULL)
			return NULL;
		parse = rte->subquery;
		above = true;
	}
	if (above && !parse->hasAggs)
		return NULL;
	if (parse->hasWindowFuncs || parse->hasSubLinks || parse->hasTargetSRFs ||
		parse->hasRowSecurity || parse->groupClause != NIL ||
		parse->groupingSets != NIL || parse->rowMarks != NIL)
		return NULL;
	if (!above && (parse->hasAggs || parse->distinctClause != NIL))
		return NULL;
	if (!gp_slice_union_tree(parse, parse->setOperations))
		return NULL;
	return gp_slice_query_copy(parse);
}

/* A branch of a UNION ALL and the entry of its leaf in the range table */
typedef struct GpUnionBranch
{
	int			leaf_rti;
	int			nrtes;			/* the entries of the range table of the branch */
	int			offset;			/* the entries of the branch in the statement */
	Query	   *raw;			/* a copy of the branch, NULL when not answerable */
	bool		ctemulti;		/* the branch is a join of the answers */
	List	   *cteprobes;		/* the CTEs the WHERE probes of the arm read */
} GpUnionBranch;

/* Whether an expression tree holds a sublink */
static bool
gp_slice_tree_has_sublink_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
		return true;
	return expression_tree_walker(node, gp_slice_tree_has_sublink_walker,
								  context);
}

/*
 * Whether the sublinks of the query live in its HAVING alone, and read
 * nothing of the levels above: the copy of such a query without its
 * HAVING proves the join of it, and the machinery of the partial
 * aggregates answers the arm, whose combine keeps the HAVING whole
 */
static bool
gp_slice_having_sublinks_only(Query *query)
{
	if (!query->hasSubLinks)
		return true;
	if (gp_slice_tree_has_sublink_walker((Node *) query->jointree->quals,
										 NULL) ||
		gp_slice_tree_has_sublink_walker((Node *) query->targetList, NULL))
		return false;
	if (query->havingQual == NULL)
		return false;
	return !contain_vars_of_level(query->havingQual, 1);
}

/* Whether every operation of the tree is UNION ALL */
static bool
gp_slice_setop_all_union(Node *node)
{
	if (IsA(node, RangeTblRef))
		return true;
	if (!IsA(node, SetOperationStmt))
		return false;
	return ((SetOperationStmt *) node)->op == SETOP_UNION &&
		((SetOperationStmt *) node)->all &&
		gp_slice_setop_all_union(((SetOperationStmt *) node)->larg) &&
		gp_slice_setop_all_union(((SetOperationStmt *) node)->rarg);
}

/* Every leaf of the tree of the set operations, in their order */
static bool
gp_slice_setop_tree(Query *parse, Node *node, List **rtis)
{
	SetOperationStmt *setop;
	RangeTblEntry *rte;

	if (IsA(node, RangeTblRef))
	{
		rte = rt_fetch(((RangeTblRef *) node)->rtindex, parse->rtable);
		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL)
			return false;
		*rtis = lappend_int(*rtis, ((RangeTblRef *) node)->rtindex);
		return true;
	}
	if (!IsA(node, SetOperationStmt))
		return false;
	setop = (SetOperationStmt *) node;
	return gp_slice_setop_tree(parse, setop->larg, rtis) &&
		gp_slice_setop_tree(parse, setop->rarg, rtis);
}

/* Every operation of the tree is UNION ALL; the leaves in their order */
static bool
gp_slice_union_all_tree(Query *parse, Node *node, List **rtis)
{
	SetOperationStmt *setop;
	RangeTblEntry *rte;

	if (IsA(node, RangeTblRef))
	{
		rte = rt_fetch(((RangeTblRef *) node)->rtindex, parse->rtable);
		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL)
			return false;
		*rtis = lappend_int(*rtis, ((RangeTblRef *) node)->rtindex);
		return true;
	}
	if (!IsA(node, SetOperationStmt))
		return false;
	setop = (SetOperationStmt *) node;
	return setop->op == SETOP_UNION && setop->all &&
		gp_slice_union_all_tree(parse, setop->larg, rtis) &&
		gp_slice_union_all_tree(parse, setop->rarg, rtis);
}

/*
 * A WHERE probe of a branch reads the answer of one CTE of the query: the
 * peer SQL of the body answers every segment the answer whole, and the
 * probe rides the fragment of the branch against it
 */
typedef struct GpCteProbe
{
	char	   *name;			/* the name the references read */
	Query	   *body;			/* the query of the body */
	List	   *colnames;		/* the names of the columns of the answer */
	List	   *depnames;		/* the CTEs the having of the body reads */
} GpCteProbe;

/*
 * The probes of a branch whose machinery rides the answers of the CTEs:
 * the walker of the sublinks keeps them out of the tables of the join, and
 * the plan of the join keeps the init plans the probes answer whole in the
 * fragment
 */
static bool gp_slice_cteprobe_rides = false;

static void gp_slice_cteprobe_fix_refs(Query *query);

static bool
gp_slice_cteprobe_ref_walker(Node *node, void *context)
{
	if (node != NULL && IsA(node, Query))
		gp_slice_cteprobe_fix_refs((Query *) node);
	return false;
}

/*
 * The copy of an arm reads the CTEs of the query at no level: the fragment
 * carries the answers of the WITH of its own, and the deparse names a CTE
 * where the reference stands
 */
static void
gp_slice_cteprobe_fix_refs(Query *query)
{
	ListCell   *lc;

	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_CTE)
			rte->ctelevelsup = 0;
	}
	(void) query_tree_walker(query, gp_slice_cteprobe_ref_walker, NULL, 0);
}

/* Every sublink of the tree, the subselects of the probes among them */
static bool
gp_slice_cteprobe_sublink_walker(Node *node, void *context)
{
	List	  **sublinks = context;

	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
		*sublinks = lappend(*sublinks, node);
	return expression_tree_walker(node, gp_slice_cteprobe_sublink_walker,
								  context);
}

/* The entry of the CTE of the name, among the entries the walk keeps */
static GpCteProbe *
gp_slice_cteprobe_named(List *entries, const char *name)
{
	ListCell   *lc;

	foreach(lc, entries)
	{
		GpCteProbe *m = lfirst(lc);

		if (strcmp(m->name, name) == 0)
			return m;
	}
	return NULL;
}

/* The CTE of the name of the list of the query above the arm */
static CommonTableExpr *
gp_slice_cteprobe_cte_of(List *outer_ctes, const char *name)
{
	ListCell   *lc;

	foreach(lc, outer_ctes)
	{
		CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);

		if (strcmp(cte->ctename, name) == 0)
			return cte;
	}
	return NULL;
}

/*
 * Whether the body answers one aggregate the peer SQL answers whole: a
 * select over base tables alone, grouped or aggregated, with the probes of
 * its having reading the CTEs of the query alone.  The names of the
 * columns of the answer name the columns of the peer SQL
 */
static GpCteProbe *
gp_slice_cteprobe_entry(const char *name, List *outer_ctes, List *colnames)
{
	CommonTableExpr *cte;
	Query	   *body;
	GpCteProbe *m;
	List	   *sublinks = NIL;
	ListCell   *lc;
	int			arity = 0;
	int			gi;
	int			gj;
	GpPolicy	policy;

	cte = gp_slice_cteprobe_cte_of(outer_ctes, name);
	if (cte == NULL || cte->cterecursive || !IsA(cte->ctequery, Query))
		return NULL;
	body = (Query *) cte->ctequery;
	if (body->commandType != CMD_SELECT ||
		body->setOperations != NULL || body->cteList != NIL ||
		body->groupingSets != NIL || body->rowMarks != NIL ||
		body->hasWindowFuncs || body->hasTargetSRFs ||
		body->distinctClause != NIL || body->sortClause != NIL ||
		body->limitCount != NULL || body->limitOffset != NULL ||
		body->jointree == NULL || !IsA(body->jointree, FromExpr))
		return NULL;
	if (!body->hasAggs && body->groupClause == NIL)
		return NULL;

	/*
	 * The body reads no CTE of its own FROM, and no sublink of its list or
	 * of its WHERE: the probes of its having alone name the CTEs of the
	 * query, and their answers ride the WITH of the fragment
	 */
	if (gp_slice_tree_has_sublink_walker((Node *) body->targetList, NULL) ||
		gp_slice_tree_has_sublink_walker((Node *) body->jointree->quals,
										 NULL))
		return NULL;
	(void) gp_slice_cteprobe_sublink_walker(body->havingQual, &sublinks);
	if (body->hasSubLinks && sublinks == NIL)
		return NULL;
	foreach_node(RangeTblEntry, rte, body->rtable)
		if (rte->rtekind == RTE_CTE)
			return NULL;

	/* The names of the columns of the answer, one per column, all distinct */
	if (colnames == NIL)
	{
		foreach(lc, body->targetList)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);

			if (tle->resjunk)
				continue;
			if (tle->resname == NULL)
				return NULL;
			colnames = lappend(colnames, makeString(pstrdup(tle->resname)));
		}
	}
	foreach(lc, body->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		if (!tle->resjunk)
			arity++;
	}
	if (arity != list_length(colnames))
		return NULL;
	for (gi = 0; gi < arity; gi++)
		for (gj = gi + 1; gj < arity; gj++)
			if (strcmp(strVal(list_nth(colnames, gi)),
					   strVal(list_nth(colnames, gj))) == 0)
				return NULL;

	/*
	 * The partial aggregate of the body rides the local join of its own
	 * tables, and the hash partners the segments do not hold whole ride
	 * the pulls of the peers (the plan phase replaces their entries with
	 * the scans of the fragments of the peers).  The replicated partners
	 * are whole on every segment already
	 */
	if (!gp_slice_branch_hash_policy(body, &policy))
		return NULL;
	m = palloc0(sizeof(GpCteProbe));
	m->name = pstrdup(name);
	m->body = body;
	m->colnames = colnames;
	foreach(lc, sublinks)
	{
		SubLink    *sublink = lfirst(lc);
		Query	   *probe;
		ListCell   *lr;

		if (!IsA(sublink->subselect, Query))
			return NULL;
		probe = (Query *) sublink->subselect;
		if (probe->hasSubLinks || probe->commandType != CMD_SELECT ||
			probe->setOperations != NULL ||
			contain_vars_of_level((Node *) probe, 1) ||
			!IsA(probe->jointree, FromExpr))
			return NULL;
		foreach(lr, probe->jointree->fromlist)
		{
			RangeTblEntry *prte;

			if (!IsA(lfirst(lr), RangeTblRef))
				return NULL;
			prte = rt_fetch(((RangeTblRef *) lfirst(lr))->rtindex,
							probe->rtable);
			if (prte->rtekind != RTE_CTE || prte->self_reference)
				return NULL;
			m->depnames = lappend(m->depnames, pstrdup(prte->ctename));
		}
	}
	return m;
}

/* Whether the probe of an arm reads the replicated tables alone */
static bool
gp_slice_cteprobe_replica_probe(Query *probe)
{
	ListCell   *lr;

	if (probe->hasSubLinks || probe->commandType != CMD_SELECT ||
		probe->setOperations != NULL ||
		contain_vars_of_level((Node *) probe, 1) ||
		!IsA(probe->jointree, FromExpr) ||
		probe->jointree->quals != NULL)
		return false;
	foreach(lr, probe->jointree->fromlist)
	{
		RangeTblEntry *rte;
		GpPolicy	policy;

		if (!IsA(lfirst(lr), RangeTblRef))
			return false;
		rte = rt_fetch(((RangeTblRef *) lfirst(lr))->rtindex, probe->rtable);
		if (rte->rtekind != RTE_RELATION ||
			!gp_policy_get(rte->relid, &policy) ||
			!policy.replicated)
			return false;
	}
	return true;
}

/*
 * Whether every sublink of the WHERE of the arm reads the replicated
 * tables alone, uncorrelated: the probes ride the fragment as they
 * stand, and the segments filter the local rows against the local
 * answers
 */
static bool	gp_slice_cteprobe_gate = true;
static bool
gp_slice_cteprobe_replica_analyze(Query *braw)
{
	List	   *sublinks = NIL;
	ListCell   *lc;

	if (!braw->hasSubLinks || braw->jointree == NULL ||
		!IsA(braw->jointree, FromExpr))
		return false;
	if (gp_slice_tree_has_sublink_walker((Node *) braw->targetList, NULL) ||
		gp_slice_tree_has_sublink_walker(braw->havingQual, NULL))
		return false;
	(void) gp_slice_cteprobe_sublink_walker((Node *) braw->jointree->quals,
											&sublinks);
	foreach(lc, sublinks)
	{
		SubLink    *sublink = lfirst(lc);

		if (!IsA(sublink->subselect, Query) ||
			!gp_slice_cteprobe_replica_probe((Query *) sublink->subselect))
			return false;
	}
	return true;
}

/*
 * The CTEs the WHERE probes of an arm read: every probe reads the answers
 * of the CTEs of the query alone and names no variable of the arm, and
 * every body answers one aggregate the peer SQL of the machinery of the
 * branches answers whole.  The CTEs the havings of the bodies read come
 * along: the peer SQL of a body names them in the WITH of the fragment
 */
static List *
gp_slice_cteprobe_analyze(Query *braw, List *outer_ctes)
{
	List	   *sublinks = NIL;
	List	   *entries = NIL;
	ListCell   *lc;
	bool		grew;

	if (!braw->hasSubLinks || braw->jointree == NULL ||
		!IsA(braw->jointree, FromExpr))
		return NIL;

	/*
	 * The probes live in the WHERE of the arm: a sublink of the list or of
	 * the having keeps the arm here
	 */
	if (gp_slice_tree_has_sublink_walker((Node *) braw->targetList, NULL) ||
		gp_slice_tree_has_sublink_walker(braw->havingQual, NULL))
		return NIL;
	(void) gp_slice_cteprobe_sublink_walker((Node *) braw->jointree->quals,
											&sublinks);

	/* Every probe reads the answers of the CTEs alone, uncorrelated */
	foreach(lc, sublinks)
	{
		SubLink    *sublink = lfirst(lc);
		Query	   *probe;
		ListCell   *lr;

		if (!IsA(sublink->subselect, Query))
			return NIL;
		probe = (Query *) sublink->subselect;
		if (probe->hasSubLinks || probe->commandType != CMD_SELECT ||
			probe->setOperations != NULL ||
			contain_vars_of_level((Node *) probe, 1) ||
			!IsA(probe->jointree, FromExpr))
			return NIL;
		foreach(lr, probe->jointree->fromlist)
		{
			RangeTblEntry *rte;
			GpCteProbe *m;

			if (!IsA(lfirst(lr), RangeTblRef))
				return NIL;
			rte = rt_fetch(((RangeTblRef *) lfirst(lr))->rtindex,
						   probe->rtable);
			if (rte->rtekind != RTE_CTE || rte->self_reference ||
				rte->eref == NULL)
				return NIL;
			m = gp_slice_cteprobe_named(entries, rte->ctename);
			if (m == NULL)
			{
				m = gp_slice_cteprobe_entry(rte->ctename, outer_ctes,
											rte->eref->colnames);
				if (m == NULL)
					return NIL;
				entries = lappend(entries, m);
			}
		}
	}

	/* The CTEs the havings of the bodies read, levels of them among these */
	grew = true;
	while (grew)
	{
		grew = false;
		foreach(lc, entries)
		{
			GpCteProbe *m = lfirst(lc);
			ListCell   *ld;

			foreach(ld, m->depnames)
			{
				const char *name = lfirst(ld);
				GpCteProbe *dep = gp_slice_cteprobe_named(entries, name);
				CommonTableExpr *dcte;
				List	   *dcolnames = NIL;

				if (dep != NULL)
					continue;
				dcte = gp_slice_cteprobe_cte_of(outer_ctes, name);
				if (dcte == NULL)
					return NIL;
				if (dcte->aliascolnames != NIL)
					dcolnames = dcte->aliascolnames;
				dep = gp_slice_cteprobe_entry(name, outer_ctes, dcolnames);
				if (dep == NULL)
					return NIL;
				entries = lappend(entries, dep);
				grew = true;
			}
		}
	}
	return entries;
}

/*
 * The branches of a UNION ALL, in the order of the leaves of the tree of
 * the set operations, when the segments can answer at least one of them.
 * The planner flattens such a union into an appendrel, and the plan of
 * every branch is replaced on its own: an aggregate or a join of a branch
 * is the slice of the machinery of the aggregates and the joins, and a
 * branch the machinery does not take keeps the plan of the coordinator.
 * NIL when no branch is answerable.
 */
static List *
gp_slice_union_branches_of(Query *query, bool union_all,
							   List *outer_ctes, int cte_depth)
{
	List	   *rtis = NIL;
	List	   *branches = NIL;
	ListCell   *lc;
	bool		sliceable = false;

	if (!(union_all ? gp_slice_union_all_tree(query, query->setOperations, &rtis) :
		  gp_slice_setop_tree(query, query->setOperations, &rtis)))
	{
		return NIL;
	}
	foreach(lc, rtis)
	{
		RangeTblEntry *rte = rt_fetch(lfirst_int(lc), query->rtable);
		GpUnionBranch *branch = palloc0(sizeof(GpUnionBranch));

		branch->leaf_rti = lfirst_int(lc);
		branch->nrtes = list_length(rte->subquery->rtable);

		/*
		 * A sublink of a branch reads the branch by the outer vars of
		 * its query, and the move of the branch to the entries of the
		 * statement does not reach them: such a branch keeps the plan
		 * of the coordinator
		 */
		/*
		 * A branch that reads the answers of the CTEs of the query,
		 * joined the way the answers join by one fragment: the CTEs of
		 * the query ride on the branch, and its references point that
		 * many levels up to them.  A reference of any other level keeps
		 * the branch unread.  The machinery of the answers reads the
		 * branch before the machinery of the joins: a join of the
		 * answers broadcast would aggregate the share of one segment
		 * alone
		 */
		if (!rte->subquery->hasSubLinks && outer_ctes != NIL)
		{
			Query	   *braw = gp_slice_query_copy(rte->subquery);
			ListCell   *lr;
			bool		mine = true;

			foreach(lr, braw->rtable)
			{
				RangeTblEntry *r = lfirst_node(RangeTblEntry, lr);

				if (r->rtekind == RTE_CTE &&
					(r->self_reference || r->ctelevelsup != cte_depth))
				{
					mine = false;
					break;
				}
			}
			if (mine)
			{
				braw->cteList = copyObject(outer_ctes);
				foreach(lr, braw->rtable)
				{
					RangeTblEntry *r = lfirst_node(RangeTblEntry, lr);

					if (r->rtekind == RTE_CTE)
						r->ctelevelsup = 0;
				}
				/*
				 * Only a join of the answers pairs the rows on the
					 * segments: a lone answer read by one segment would
					 * aggregate its share alone
					 */
				branch->raw = gp_slice_ctemulti_join_query(braw);
				branch->ctemulti = branch->raw != NULL;
				sliceable = sliceable || branch->raw != NULL;
			}
		}
		if (branch->raw == NULL && !rte->subquery->hasSubLinks)
		{
			branch->raw = gp_slice_agg_query(rte->subquery);
			if (branch->raw == NULL)
			{
				/*
				 * The distinct of the arm rides in its slice: the set
				 * operation above the arms deduplicates the rows the
				 * segments answer anyway
				 */
				gp_slice_arm_distinct_ok = rte->subquery->distinctClause != NIL;
				branch->raw = gp_slice_join_query(rte->subquery);
				gp_slice_arm_distinct_ok = false;
			}
			sliceable = sliceable || branch->raw != NULL;
		}

		/*
		 * An arm whose sublinks live in the HAVING alone: the copy of
		 * the arm without its HAVING proves the join of it, for the
		 * conditions of the HAVING ride the pairs of the aggregates the
		 * machinery of the partials answers, and the combine of the
		 * coordinator keeps the HAVING whole
		 */
		if (branch->raw == NULL && rte->subquery->hasSubLinks &&
			gp_slice_having_sublinks_only(rte->subquery))
		{
			Query	   *probe = copyObject(rte->subquery);

			probe->hasSubLinks = false;
			probe->havingQual = NULL;
			if (gp_slice_join_query(probe) != NULL)
			{
				branch->raw = gp_slice_query_copy(rte->subquery);
				sliceable = sliceable || branch->raw != NULL;
			}
		}

		/*
		 * An arm whose WHERE probes read the answers of the CTEs of the
		 * query alone: the peer SQLs of the bodies answer every segment
		 * the answers whole, and the probes ride the fragment against
		 * them.  The proof of the bodies rides the plan phase
		 */
		/*
		 * The probes ride the replicated tables the reads of the CTEs
		 * land in.  The gate of this path stood closed over the era of
		 * the broadcast line: the replicas its materialization built on
		 * some platforms carried the plans the locus tests read, and
		 * the line is gone since.  The proof of the bodies rides the
		 * plan phase, and the analyze reads the parse alone
		 */
		if (gp_slice_cteprobe_gate && branch->raw == NULL &&
			rte->subquery->hasSubLinks && outer_ctes != NIL)
		{
			Query	   *braw = gp_slice_query_copy(rte->subquery);

			if (braw != NULL)
			{
				braw->cteList = NIL;
				gp_slice_cteprobe_fix_refs(braw);
				branch->cteprobes = gp_slice_cteprobe_analyze(braw,
															  outer_ctes);
				if (branch->cteprobes != NIL)
				{
					branch->raw = braw;
					sliceable = true;
				}
			}
		}

		/*
		 * An arm whose WHERE probes read the replicated tables the
		 * answers of the CTEs ride: every segment holds the tables whole,
		 * and the probes filter the local rows against the local answers.
		 * The fragments read them as they stand, and no body of the query
		 * rides the arm
		 */
		if (branch->raw == NULL && rte->subquery->hasSubLinks &&
			outer_ctes != NIL)
		{
			Query	   *braw = gp_slice_query_copy(rte->subquery);

			if (braw != NULL &&
				gp_slice_cteprobe_replica_analyze(braw))
			{
				branch->raw = braw;
				sliceable = true;
			}
		}
		branches = lappend(branches, branch);
	}
	return sliceable ? branches : NIL;
}

/*
 * The branches of a set operation of the query itself, or of a UNION ALL
 * that is the one subquery of the FROM clause: the planner flattens the
 * FROM union into an appendrel of the branches, the way it flattens a
 * top-level UNION ALL
 */
List *
gp_slice_union_branches_query(Query *parse)
{
	RangeTblEntry *rte;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT)
		return NIL;
	if (parse->setOperations != NULL)
		return gp_slice_union_branches_of(parse, false, parse->cteList, 1);
	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef))
		return NIL;
	rte = rt_fetch(linitial_node(RangeTblRef, parse->jointree->fromlist)->rtindex,
				   parse->rtable);
	if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
		rte->subquery->setOperations == NULL)
		return NIL;

	/*
	 * The planner flattens a UNION ALL of the subquery into an appendrel,
	 * and keeps the SetOp nodes of an INTERSECT or an EXCEPT: the walks of
	 * the two shapes read the leaves of their own trees
	 */
	return gp_slice_union_branches_of(rte->subquery,
									  gp_slice_setop_all_union(rte->subquery->setOperations),
									  parse->cteList, 2);
}

/*
 * The query of the aggregate of one join under the wrappers of an arm of
 * a union: every wrapper reads the one subquery of its FROM clause, and
 * the aggregate reads the join the machinery answers.  A wrapper that
 * keeps a limit, a set operation, a CTE or a sublink of its own answers
 * for the arm whole, and the arm keeps the plan of the coordinator
 */
static Query *
gp_slice_union_arm_candidate(Query *query)
{
	while (query != NULL)
	{
		RangeTblEntry *rte;

		if (gp_slice_join_query(query) != NULL)
			return query;
		if (query->commandType != CMD_SELECT ||
			query->setOperations != NULL || query->cteList != NIL ||
			query->hasSubLinks || query->hasRowSecurity ||
			query->limitCount != NULL || query->limitOffset != NULL ||
			!IsA(query->jointree, FromExpr) ||
			list_length(query->jointree->fromlist) != 1 ||
			!IsA(linitial(query->jointree->fromlist), RangeTblRef))
			return NULL;
		rte = rt_fetch(linitial_node(RangeTblRef,
									 query->jointree->fromlist)->rtindex,
					   query->rtable);
		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
			rte->lateral || rte->self_reference)
			return NULL;
		query = rte->subquery;
	}
	return NULL;
}

/*
 * The arms of a union that reads as the one subquery of the FROM clause,
 * or that is the set operation of the query itself, when every arm reads
 * the aggregate of one join under its wrappers: the windows, the filters
 * and the union keep the coordinator above the slices of the arms.  The
 * arms stand in the order of the tree of the set operation.  NIL when an
 * arm carries no sliceable inner
 */
List *
gp_slice_union_arms_query(Query *parse)
{
	Query	   *union_query;
	RangeTblEntry *rte;
	List	   *rtis = NIL;
	ListCell   *lc;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		parse->hasAggs || parse->hasSubLinks || parse->hasTargetSRFs ||
		parse->hasRowSecurity || parse->groupingSets != NIL ||
		parse->rowMarks != NIL)
		return NIL;
	if (parse->setOperations != NULL)
		union_query = parse;
	else
	{
		if (!IsA(parse->jointree, FromExpr) ||
			list_length(parse->jointree->fromlist) != 1 ||
			!IsA(linitial(parse->jointree->fromlist), RangeTblRef))
			return NIL;
		rte = rt_fetch(linitial_node(RangeTblRef,
									 parse->jointree->fromlist)->rtindex,
					   parse->rtable);
		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
			rte->lateral || rte->self_reference ||
			rte->subquery->setOperations == NULL)
			return NIL;
		union_query = rte->subquery;
	}
	if (!gp_slice_setop_tree(union_query, union_query->setOperations, &rtis))
		return NIL;
	foreach(lc, rtis)
	{
		RangeTblEntry *arm = rt_fetch(lfirst_int(lc), union_query->rtable);

		if (gp_slice_union_arm_candidate(arm->subquery) == NULL)
			return NIL;
	}
	return rtis;
}

/* Whether the FROM clause reads the appendrel of a flattened UNION ALL */
static bool
gp_slice_from_union_parent(Query *parse, Node *node)
{
	ListCell   *lc;

	if (node == NULL)
		return false;
	if (IsA(node, RangeTblRef))
	{
		RangeTblEntry *rte = rt_fetch(((RangeTblRef *) node)->rtindex,
									  parse->rtable);

		return rte->rtekind == RTE_SUBQUERY && rte->inh;
	}
	if (IsA(node, FromExpr))
	{
		foreach(lc, ((FromExpr *) node)->fromlist)
			if (gp_slice_from_union_parent(parse, lfirst(lc)))
				return true;
		return false;
	}
	if (IsA(node, JoinExpr))
		return gp_slice_from_union_parent(parse, ((JoinExpr *) node)->larg) ||
			gp_slice_from_union_parent(parse, ((JoinExpr *) node)->rarg);
	return false;
}

/* The vars of a branch move by the offset of its entries in the statement */
typedef struct GpUnionRemap
{
	int			offset;
} GpUnionRemap;

static Node *
gp_slice_union_remap_var(Node *node, GpUnionRemap *map)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		if (var->varlevelsup == 0 && !IS_SPECIAL_VARNO(var->varno))
		{
			var->varno += map->offset;
			if (var->varnosyn > 0 && !IS_SPECIAL_VARNO(var->varnosyn))
				var->varnosyn += map->offset;
		}
		return node;
	}
	return expression_tree_mutator(node, gp_slice_union_remap_var, map);
}

static void
gp_slice_union_remap_jointree(Node *node, GpUnionRemap *map)
{
	ListCell   *lc;

	if (node == NULL)
		return;
	if (IsA(node, RangeTblRef))
	{
		((RangeTblRef *) node)->rtindex += map->offset;
		return;
	}
	if (IsA(node, FromExpr))
	{
		FromExpr   *from = (FromExpr *) node;

		foreach(lc, from->fromlist)
			gp_slice_union_remap_jointree(lfirst(lc), map);
		from->quals = gp_slice_union_remap_var(from->quals, map);
		return;
	}
	if (IsA(node, JoinExpr))
	{
		JoinExpr   *join = (JoinExpr *) node;

		gp_slice_union_remap_jointree(join->larg, map);
		gp_slice_union_remap_jointree(join->rarg, map);
		join->rtindex += map->offset;
		join->quals = gp_slice_union_remap_var(join->quals, map);
	}
}

/*
 * The planner pulls the branches of a flattened UNION ALL up into the
 * range table of the statement: the vars of the plan of a branch name the
 * entries of the statement, and the vars of the copy of the branch name
 * the entries of the branch.  Move the copy to the entries of the
 * statement, so the machinery of the slices reads one range table.  The
 * entries of the statement before the branch ride along, unreferenced by
 * the jointree of the branch
 */
static void
gp_slice_union_remap(Query *raw, PlannedStmt *stmt, int offset)
{
	GpUnionRemap map;
	List	   *rtable = NIL;
	ListCell   *lc;
	int			i = 0;

	foreach(lc, stmt->rtable)
	{
		i++;
		if (i > offset)
			break;
		rtable = lappend(rtable, lfirst(lc));
	}
	rtable = copyObject(rtable);

	/*
	 * The flat range table of the statement keeps no alias vars of a
	 * join entry, and the deparse of the query walks every entry of the
	 * range table, referenced or not: an entry of a join before the
	 * branch stands as an empty subquery, the way the copy of the query
	 * keeps the entries the planner dropped
	 */
	foreach(lc, rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		RangeTblEntry *stand;
		Query	   *empty;

		if (rte->rtekind != RTE_JOIN &&
			!(rte->rtekind == RTE_SUBQUERY && rte->subquery == NULL))
			continue;
		empty = makeNode(Query);
		empty->commandType = CMD_SELECT;
		empty->jointree = makeFromExpr(NIL, NULL);
		stand = makeNode(RangeTblEntry);
		stand->rtekind = RTE_SUBQUERY;
		stand->subquery = empty;
		stand->eref = rte->eref;
		stand->alias = rte->alias;
		lfirst(lc) = stand;
	}
	raw->rtable = list_concat(rtable, raw->rtable);
	raw->rteperminfos = copyObject(stmt->permInfos);
	map.offset = offset;
	gp_slice_union_remap_jointree((Node *) raw->jointree, &map);
	raw->targetList = (List *) gp_slice_union_remap_var((Node *) raw->targetList,
														&map);
	raw->havingQual = gp_slice_union_remap_var(raw->havingQual, &map);
	raw->limitCount = gp_slice_union_remap_var(raw->limitCount, &map);
	raw->limitOffset = gp_slice_union_remap_var(raw->limitOffset, &map);

	/* The grouping and the join entries of the branch name its own tables */
	i = 0;
	foreach_node(RangeTblEntry, rte, raw->rtable)
	{
		i++;
		if (i <= offset)
			continue;
		if (rte->rtekind == RTE_GROUP)
			rte->groupexprs = (List *) gp_slice_union_remap_var((Node *) rte->groupexprs,
																&map);
		else if (rte->rtekind == RTE_JOIN)
			rte->joinaliasvars = (List *) gp_slice_union_remap_var((Node *) rte->joinaliasvars,
																   &map);
	}
}

/*
 * EXPLAIN deparses the descriptor of a slice against the range table of
 * the whole statement, and the columns of the slice name the entries of
 * the range table of its branch: name every column as the column of the
 * branch in the range table of the statement
 */
static void
gp_slice_union_branch_rename(Plan *plan, Index child_rti)
{
	CustomScan *cscan;
	ListCell   *lc;

	while (plan != NULL && !IsA(plan, CustomScan))
	{
		if (plan->righttree != NULL)
			return;
		plan = plan->lefttree;
	}
	if (plan == NULL)
		return;
	cscan = (CustomScan *) plan;
	if (cscan->methods != &gp_slice_plan_methods)
		return;
	foreach(lc, cscan->custom_scan_tlist)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Var		   *var = makeVar(child_rti, tle->resno,
									 exprType((Node *) tle->expr),
									 exprTypmod((Node *) tle->expr),
									 exprCollation((Node *) tle->expr), 0);

		tle->expr = (Expr *) var;
	}
}

/* Whether the entries of the branch stand in the flat range table there */
static bool
gp_slice_union_branch_block(Query *raw, PlannedStmt *stmt, int offset,
							int nrtes)
{
	int			k;

	if (offset + nrtes > list_length(stmt->rtable))
		return false;
	for (k = 1; k <= nrtes; k++)
	{
		RangeTblEntry *merged = rt_fetch(offset + k, stmt->rtable);
		RangeTblEntry *local = rt_fetch(k, raw->rtable);

		if (merged->rtekind != local->rtekind ||
			(merged->rtekind == RTE_RELATION &&
			 merged->relid != local->relid))
			return false;
	}
	return true;
}

/* The walk of the having of a body onto the columns of the peer answer */
typedef struct GpCteProbeRemap
{
	Query	   *body;
	bool		ok;
} GpCteProbeRemap;

static Node *
gp_slice_cteprobe_having_mutator(Node *node, void *context)
{
	GpCteProbeRemap *remap = context;
	ListCell   *lc;

	if (node == NULL)
		return NULL;
	if (IsA(node, Aggref))
	{
		Aggref	   *aggref = (Aggref *) node;

		foreach(lc, remap->body->targetList)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);

			if (!tle->resjunk && equal(tle->expr, node))
				return (Node *) makeVar(1, tle->resno, aggref->aggtype,
										exprTypmod(node), aggref->aggcollid,
										0);
		}
		remap->ok = false;
		return node;
	}
	return expression_tree_mutator(node, gp_slice_cteprobe_having_mutator,
								   context);
}

/*
 * The condition of the having of a body over the columns of the peer
 * answer: every aggregate of the having names the column of the answer the
 * body keeps it in, and the sublinks of the having ride whole, for the
 * names of their CTEs stand in the WITH of the fragment
 */
static char *
gp_slice_cteprobe_having_sql(Query *body, List *colnames)
{
	GpCteProbeRemap remap;
	Node	   *having;
	Query	   *wrap;
	RangeTblEntry *rte;
	RangeTblRef *ref;
	char	   *text;
	const char *cut;

	remap.body = body;
	remap.ok = true;
	having = gp_slice_cteprobe_having_mutator(copyObject(body->havingQual),
											  &remap);
	if (!remap.ok)
		return NULL;

	/*
	 * The deparse of the condition names the columns of the answer behind
	 * the alias of a stand-in range entry, and the text of the condition
	 * stands before the marker of its own entry in the deparse
	 */
	wrap = makeNode(Query);
	wrap->commandType = CMD_SELECT;
	rte = makeNode(RangeTblEntry);
	rte->rtekind = RTE_VALUES;
	rte->values_lists = list_make1(list_make1(makeConst(INT4OID, -1,
														InvalidOid, 4,
														Int32GetDatum(0),
														false, true)));
	rte->coltypes = list_make1_oid(INT4OID);
	rte->coltypmods = list_make1_int(-1);
	rte->colcollations = list_make1_oid(InvalidOid);
	rte->eref = makeAlias("gp_probe_body", colnames);
	rte->inFromCl = true;
	wrap->rtable = list_make1(rte);
	ref = makeNode(RangeTblRef);
	ref->rtindex = 1;
	wrap->jointree = makeFromExpr(list_make1(ref), NULL);
	wrap->targetList = list_make1(makeTargetEntry((Expr *) having, 1,
												  "gp_probe_having", false));
	text = pg_get_querydef(gp_slice_time_copy(wrap), false);
	cut = strstr(text, " AS gp_probe_having");
	if (cut == NULL)
		return NULL;
	text = pnstrdup(text, cut - text);

	/*
	 * The deparse names the whole select of the stand-in: the condition
	 * stands behind its keyword
	 */
	while (*text == ' ')
		text++;
	if (pg_strncasecmp(text, "SELECT ", 7) == 0)
		text += 7;
	return text;
}

static void gp_slice_cteprobe_pulls(Query *raw);
static bool gp_slice_join_load_policies(Query *parse, List *tables);

/*
 * The peer SQL of the answer of one CTE: the SQL of the machinery of the
 * branches answers the body whole on every segment, and the having of the
 * body filters the answer the wrapper keeps whole
 */
static char *
gp_slice_cteprobe_entry_sql(GpCteProbe *m)
{
	Query	   *raw = gp_slice_query_copy(m->body);
	StringInfoData sql;
	char	   *having;

	if (raw == NULL)
		return NULL;

	/*
	 * The body answers one aggregate over a grouped derived table (the
	 * max of query23 rides the sums of the customers): the segments
	 * answer the derived whole, and the aggregate of the body rides the
	 * answer the wrapper keeps whole.  The peer SQL of the derived rides
	 * the subquery of the wrapper, and the list of the body names the
	 * columns of the answer behind the alias of a stand-in range entry
	 */
	{
		RangeTblEntry *dt;
		Query	   *inner;
		GpCteProbe	inner_probe;
		char	   *inner_sql;
		char	   *tlist;
		Query	   *wrap;
		RangeTblEntry *rte;
		RangeTblRef *ref;
		char	   *text;
		const char *cut;
		StringInfoData cols;
		ListCell   *lc;

		if (raw->hasAggs && raw->groupClause == NIL &&
			IsA(raw->jointree, FromExpr) &&
			list_length(raw->jointree->fromlist) == 1 &&
			IsA(linitial(raw->jointree->fromlist), RangeTblRef))
		{
			dt = rt_fetch(linitial_node(RangeTblRef,
										raw->jointree->fromlist)->rtindex,
						  raw->rtable);
			inner = dt->rtekind == RTE_SUBQUERY ? dt->subquery : NULL;
			if (inner != NULL && inner->groupClause != NIL &&
				dt->eref != NULL && dt->eref->colnames != NIL)
			{
				inner_probe.name = dt->eref->aliasname != NULL ?
					dt->eref->aliasname : "gp_probe_inner";
				inner_probe.body = inner;
				inner_probe.colnames = dt->eref->colnames;
				inner_probe.depnames = NIL;
				inner_sql = gp_slice_cteprobe_entry_sql(&inner_probe);
				if (inner_sql == NULL)
					return NULL;
				wrap = makeNode(Query);
				wrap->commandType = CMD_SELECT;
				rte = makeNode(RangeTblEntry);
				rte->rtekind = RTE_VALUES;
				rte->values_lists = list_make1(list_make1(makeConst(INT4OID,
												-1, InvalidOid, 4,
												Int32GetDatum(0), false, true)));
				rte->coltypes = list_make1_oid(INT4OID);
				rte->coltypmods = list_make1_int(-1);
				rte->colcollations = list_make1_oid(InvalidOid);
				rte->eref = makeAlias("gp_probe_body", dt->eref->colnames);
				rte->inFromCl = true;
				wrap->rtable = list_make1(rte);
				ref = makeNode(RangeTblRef);
				ref->rtindex = 1;
				wrap->jointree = makeFromExpr(list_make1(ref), NULL);
				wrap->targetList = copyObject(raw->targetList);
				text = pg_get_querydef(gp_slice_time_copy(wrap), false);
				cut = strstr(text, " FROM (VALUES");
				if (cut == NULL)
					return NULL;
				tlist = pnstrdup(text, cut - text);
				while (*tlist == ' ')
					tlist++;
				if (pg_strncasecmp(tlist, "SELECT ", 7) == 0)
					tlist += 7;
				initStringInfo(&cols);
				foreach(lc, dt->eref->colnames)
					appendStringInfo(&cols, "%s%s", cols.len > 0 ? ", " : "",
									 strVal(lfirst(lc)));
				return psprintf("SELECT %s FROM (%s) AS gp_probe_body(%s)",
								tlist, inner_sql, cols.data);
			}
		}
	}

	gp_slice_cteprobe_pulls(raw);
	initStringInfo(&sql);
	if (!gp_slice_selfjoin_branch_sql(raw, NIL, m->colnames, 100000,
									  true, &sql))
		return NULL;
	if (m->body->havingQual == NULL)
		return pstrdup(sql.data);
	having = gp_slice_cteprobe_having_sql(m->body, m->colnames);
	if (having == NULL)
		return NULL;
	return psprintf("SELECT * FROM (%s) AS gp_probe_body WHERE %s",
					sql.data, having);
}

/*
 * The WITH clause of the fragment of a branch whose probes ride the
 * answers: the peer SQL of the answer of every CTE, the CTEs the havings
 * of the bodies name before the bodies that name them
 */
static char *
gp_slice_cteprobe_sql(List *entries)
{
	List	   *ordered = NIL;
	StringInfoData defs;
	bool		grew;
	int			i = 0;
	ListCell   *lc;
	ListCell   *ld;

	if (gp_dispatch_in_xact())
		return NULL;
	grew = true;
	while (grew && list_length(ordered) < list_length(entries))
	{
		grew = false;
		foreach(lc, entries)
		{
			GpCteProbe *m = lfirst(lc);
			bool		ok = true;

			if (list_member_ptr(ordered, m))
				continue;
			foreach(ld, m->depnames)
			{
				if (gp_slice_cteprobe_named(ordered, lfirst(ld)))
					continue;
				ok = false;
				break;
			}
			if (ok)
			{
				ordered = lappend(ordered, m);
				grew = true;
			}
		}
	}
	if (list_length(ordered) != list_length(entries))
		return NULL;
	initStringInfo(&defs);
	foreach(lc, ordered)
	{
		GpCteProbe *m = lfirst(lc);
		char	   *sql = gp_slice_cteprobe_entry_sql(m);

		if (sql == NULL)
			return NULL;
		appendStringInfo(&defs, "%s%s AS (%s)", i > 0 ? ", " : "WITH ",
						 quote_identifier(m->name), sql);
		i++;
	}
	if (i == 0)
		return NULL;
	appendStringInfoChar(&defs, ' ');
	return defs.data;
}

/* The WITH clause rides the SQL of the slice the branch answers */
static bool
gp_slice_cteprobe_patch(Plan *plan, const char *defs)
{
	CustomScan *cscan;

	while (plan != NULL && !IsA(plan, CustomScan))
	{
		if (plan->righttree != NULL)
			return false;
		plan = plan->lefttree;
	}
	if (plan == NULL)
		return false;
	cscan = (CustomScan *) plan;
	if (cscan->methods != &gp_slice_plan_methods ||
		cscan->custom_private == NIL ||
		!IsA(linitial(cscan->custom_private), String))
		return false;
	linitial(cscan->custom_private) =
		makeString(psprintf("%s%s", defs,
							strVal(linitial(cscan->custom_private))));
	return true;
}

/* The walker of the entries the plan of a branch reads */
static bool
gp_slice_union_place_walker(Node *node, int *place)
{
	if (node == NULL || IsA(node, Query))
		return false;
	if (IsA(node, Var))
	{
		int			rti = ((Var *) node)->varno;

		if (rti > 0 && !IS_SPECIAL_VARNO(rti) &&
			(*place == 0 || rti < *place))
			*place = rti;
		return false;
	}
	return expression_tree_walker(node, gp_slice_union_place_walker, place);
}

/* The lowest entry the plan of a branch reads, its scans among them */
static void
gp_slice_union_plan_place(Plan *plan, int *place)
{
	ListCell   *lc;

	if (plan == NULL)
		return;
	if ((IsA(plan, SeqScan) || IsA(plan, IndexScan) ||
		 IsA(plan, IndexOnlyScan) || IsA(plan, BitmapHeapScan) ||
		 IsA(plan, TidScan) || IsA(plan, FunctionScan) ||
		 IsA(plan, ValuesScan) || IsA(plan, CteScan) ||
		 IsA(plan, WorkTableScan)) &&
		((Scan *) plan)->scanrelid > 0 &&
		(*place == 0 || ((Scan *) plan)->scanrelid < *place))
		*place = ((Scan *) plan)->scanrelid;
	gp_slice_union_place_walker((Node *) plan->targetlist, place);
	gp_slice_union_place_walker((Node *) plan->qual, place);
	gp_slice_union_plan_place(plan->lefttree, place);
	gp_slice_union_plan_place(plan->righttree, place);
	if (IsA(plan, Append))
		foreach(lc, ((Append *) plan)->appendplans)
			gp_slice_union_plan_place(lfirst(lc), place);
	if (IsA(plan, MergeAppend))
		foreach(lc, ((MergeAppend *) plan)->mergeplans)
			gp_slice_union_plan_place(lfirst(lc), place);
	if (IsA(plan, SubqueryScan))
		gp_slice_union_plan_place(((SubqueryScan *) plan)->subplan, place);
	if (IsA(plan, BitmapAnd))
		foreach(lc, ((BitmapAnd *) plan)->bitmapplans)
			gp_slice_union_plan_place(lfirst(lc), place);
	if (IsA(plan, BitmapOr))
		foreach(lc, ((BitmapOr *) plan)->bitmapplans)
			gp_slice_union_plan_place(lfirst(lc), place);
	if (IsA(plan, CustomScan))
		foreach(lc, ((CustomScan *) plan)->custom_plans)
			gp_slice_union_plan_place(lfirst(lc), place);
}

/*
 * Replace the plans of the branches of a flattened UNION ALL with the
 * slices of the machinery of the aggregates and the joins.  The appendrel
 * of the union keeps the order of the leaves of the tree of the set
 * operations, and the replacement is made only when the range table of
 * the statement proves it.  The entries of the level of the union stand
 * in the flat range table of the statement behind the entries of the
 * levels above: the base of the level is the place of the appendrel
 * parent before the leftmost leaf, and level_rtable_len of them belong
 * to the level itself, the copy of the leftmost leaf of the planner
 * among them
 */
static bool
gp_slice_union_branches_apply(List *branches, PlannedStmt *stmt,
							  Plan *plantree, int min_base,
							  int level_rtable_len)
{
	Plan	   *plan;
	Append	   *append;
	List	   *children = NIL;
	ListCell   *lc;
	ListCell   *la;
	GpUnionBranch *first;
	RangeTblEntry *parent;
	bool		replaced = false;
	bool		placed = false;
	int			base = 0;
	int			offset;
	int			i;

	if (list_length(branches) < 2)
		return false;
	first = (GpUnionBranch *) linitial(branches);

	/*
	 * The appendrel of the union among the appendrels of the statement:
	 * the entry of its parent names the base of the level of the union,
	 * and the entries of the children stand in the order of the leaves,
	 * the copy of the leftmost leaf first
	 */
	foreach(lc, stmt->appendRelations)
	{
		AppendRelInfo *appinfo = lfirst_node(AppendRelInfo, lc);
		List	   *found = NIL;
		bool		ok = true;
		int			k = 0;

		base = appinfo->parent_relid - first->leaf_rti;
		if (base < min_base || appinfo->parent_relid > list_length(stmt->rtable))
			continue;
		parent = rt_fetch(appinfo->parent_relid, stmt->rtable);
		if (parent->rtekind != RTE_SUBQUERY || !parent->inh)
			continue;
		foreach(la, stmt->appendRelations)
		{
			AppendRelInfo *child = lfirst_node(AppendRelInfo, la);

			if (child->parent_relid == appinfo->parent_relid)
				found = lappend_int(found, child->child_relid);
		}
		if (list_length(found) != list_length(branches))
			continue;
		foreach(la, found)
		{
			GpUnionBranch *branch = list_nth(branches, k);

			k++;
			if (k > 1 && lfirst_int(la) != base + branch->leaf_rti)
			{
				ok = false;
				break;
			}
		}
		if (!ok)
			continue;

		/*
		 * The entries of the first branch prove the appendrel is of this
		 * union: the branches of another union of the same tables stand
		 * in the same order, and only their places tell them apart
		 */
		if (first->raw != NULL &&
			!gp_slice_union_branch_block(first->raw, stmt,
										 base + level_rtable_len,
										 first->nrtes))
			continue;
		children = found;
		break;
	}
	if (children == NIL)
	{
		/*
		 * The planner pulled the leaves of the union of the subquery up
		 * into the statement: the entries of the leaves stand for the
		 * children of the appendrel, and the entries of a branch stand
		 * behind the wrappers of the leaves, in the order of the leaves.
		 * The place of the entries of a branch is the lowest entry the
		 * plan of the branch reads, and the block of the branch proves
		 * it below
		 */
		int			wrap = 0;
		int			prev = 0;
		int			bi = 0;
		int			floor_place = 0;
		bool		ok = true;

		plan = plantree;
		while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit) ||
								IsA(plan, Result) || IsA(plan, Agg)))
			plan = plan->lefttree;
		if (plan == NULL || !IsA(plan, Append))
			return false;
		append = (Append *) plan;
		if (list_length(append->appendplans) != list_length(branches))
			return false;
		foreach(lc, stmt->appendRelations)
		{
			AppendRelInfo *appinfo = lfirst_node(AppendRelInfo, lc);
			List	   *found = NIL;

			parent = rt_fetch(appinfo->parent_relid, stmt->rtable);
			if (parent->rtekind != RTE_SUBQUERY || !parent->inh)
				continue;
			foreach(la, stmt->appendRelations)
			{
				AppendRelInfo *child = lfirst_node(AppendRelInfo, la);

				if (child->parent_relid == appinfo->parent_relid)
					found = lappend_int(found, child->child_relid);
			}
			if (list_length(found) != list_length(branches))
				continue;
			prev = 0;
			ok = true;
			foreach_int(c, found)
			{
				if (c <= prev)
				{
					ok = false;
					break;
				}
				prev = c;
			}
			if (!ok)
				continue;
			children = found;
			wrap = prev;
			break;
		}
		if (children == NIL)
			return false;

		/*
		 * The entries of a branch stand behind the wrappers of the
		 * leaves, and the plan of a branch reads its own entries alone:
		 * the lowest entry of the plan proves the place, from the
		 * wrappers up to the lowest entry of the plan
		 */
		foreach(la, children)
		{
			GpUnionBranch *branch = list_nth(branches, bi);
			Plan	   *child = list_nth(append->appendplans, bi);
			int			place = 0;
			int			o;

			bi++;
			if (branch->raw == NULL)
				continue;
			gp_slice_union_plan_place(child, &place);
			for (o = wrap > floor_place ? wrap : floor_place; o < place; o++)
			{
				if (!gp_slice_union_branch_block(branch->raw, stmt, o,
												 branch->nrtes))
					continue;
				branch->offset = o;
				break;
			}
			if (branch->offset == 0)
				return false;
			floor_place = branch->offset + branch->nrtes;
		}
		placed = true;
	}

	/*
	 * The branches were planned apart, and the range tables of the
	 * branches stand in the flat range table of the statement behind the
	 * entries of the level of the union, in the order of the leaves: the
	 * entries of a branch prove the place of its tables there
	 */
	offset = base + level_rtable_len;
	foreach(lc, branches)
	{
		GpUnionBranch *branch = lfirst(lc);

		if (!placed)
		{
			branch->offset = offset;
			offset += branch->nrtes;
		}
		if (branch->raw == NULL)
			continue;
		if (!gp_slice_union_branch_block(branch->raw, stmt, branch->offset,
										 branch->nrtes))
		{
			branch->raw = NULL;
			continue;
		}
		if (!branch->ctemulti)
			gp_slice_union_remap(branch->raw, stmt, branch->offset);
	}

	/* The append of the branches, below the sort and the limit of the
	 * union and below the aggregate that finishes over its answer */
	plan = plantree;
	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit) ||
							IsA(plan, Result) || IsA(plan, Agg)))
		plan = plan->lefttree;
	if (plan == NULL || !IsA(plan, Append))
		return false;
	append = (Append *) plan;
	if (list_length(append->appendplans) != list_length(branches))
		return false;

	i = 0;
	foreach(lc, append->appendplans)
	{
		GpUnionBranch *branch = list_nth(branches, i);
		PlannedStmt sub;
		Query	   *cand = NULL;
		bool		done = false;
		char	   *defs = NULL;

		if (branch->raw != NULL)
		{
			memcpy(&sub, stmt, sizeof(PlannedStmt));
			sub.planTree = lfirst(lc);

			/*
			 * The peer SQLs of the answers the probes of the arm read: a
			 * body the machinery does not answer keeps the arm here
			 */
			if (branch->cteprobes != NIL)
			{
				defs = gp_slice_cteprobe_sql(branch->cteprobes);
				if (defs == NULL)
					branch->raw = NULL;
			}
		}
		if (branch->raw != NULL)
		{
			gp_slice_cteprobe_rides = defs != NULL;
			if (branch->ctemulti)
				done = gp_slice_ctemulti_plan(branch->raw, &sub);
			if (!done)
				cand = gp_slice_agg_query(branch->raw);
			if (cand != NULL)
				done = gp_slice_agg_plan(cand, branch->raw, &sub);
			if (!done)
			{
				cand = gp_slice_join_query(branch->raw);
				if (cand != NULL)
				{
					gp_slice_machinery_rides = true;
					done = gp_slice_join_plan(cand, &sub, 0, 0);
					gp_slice_machinery_rides = false;
				}
			}
			gp_slice_cteprobe_rides = false;
			if (done && defs != NULL)
			{
				done = gp_slice_cteprobe_patch(sub.planTree, defs);
			}
			if (done)
			{
				lfirst(lc) = sub.planTree;
				gp_slice_union_branch_rename(sub.planTree,
											 list_nth_int(children, i));
				replaced = true;
			}
		}
		i++;
	}
	return replaced;
}

/* Whether the plan's target list holds an aggregate function */
static bool
gp_slice_plan_has_aggref(Plan *plan)
{
	ListCell   *lc;

	if (plan == NULL)
		return false;
	foreach(lc, plan->targetlist)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		if (IsA(tle->expr, Aggref))
			return true;
	}
	return false;
}

/*
 * The lift of the gate of the DISTINCT: an arm of a set operation
 * carries the DISTINCT of its own target list, and answers the distinct
 * rows of its share, while the set operation above the slice pairs the
 * distinct rows whole.  No other query may push a DISTINCT past its
 * slice: the concatenation of the distinct shares of the segments keeps
 * the rows two segments answer alike
 */
/*
 * The lift of the gate of the DISTINCT for the body of a broadcast: the
 * segments answer the rows of the join with the duplicates of their
 * shares, and the dedup above the slice gathers the distinct rows
 * whole
 */
static bool gp_bcast_distinct_ok = false;

/*
 * The plan of one arm whose sublinks live in its HAVING: the machinery
 * of the partial aggregates answers the join of the arm by the pairs of
 * its aggregates, and the combine of the coordinator keeps the HAVING
 * of the query whole, whose threshold the init plans name
 */
static bool
gp_slice_arm_partial_plan(Query *original, PlannedStmt *stmt)
{
	Plan	   *parent = NULL;
	Plan	   *plan = stmt->planTree;
	bool		sort_above = false;

	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit)))
	{
		if (IsA(plan, Sort))
			sort_above = true;
		parent = plan;
		plan = plan->lefttree;
	}
	if (plan == NULL || !IsA(plan, Agg))
		return false;
	if (list_length(plan->targetlist) != list_length(original->targetList))
		return false;
	{
		ListCell   *lt;
		ListCell   *lo;

		forboth(lt, plan->targetlist, lo, original->targetList)
		{
			TargetEntry *ptle = lfirst_node(TargetEntry, lt);
			TargetEntry *otle = lfirst_node(TargetEntry, lo);

			if (exprType((Node *) ptle->expr) != exprType((Node *) otle->expr))
			{
				return false;
			}
		}
	}
	return gp_slice_join_partial(original, stmt, plan, parent, sort_above,
								 false);
}

/*
 * Replace the plan of one branch of a set operation with its slice.  The
 * branch plan stands below the sort of the set operation and below the
 * scan of the subquery the planner did not pull up; both stay
 */
static bool
gp_slice_setop_branch_apply(Query *raw, PlannedStmt *stmt, Plan **slot,
							Index child_rti)
{
	Plan	   *node = *slot;
	Plan	  **inner = slot;
	PlannedStmt sub;
	Query	   *cand;
	bool		done = false;

	while (node != NULL && (IsA(node, Sort) || IsA(node, IncrementalSort)))
	{
		inner = &node->lefttree;
		node = node->lefttree;
	}
	if (node == NULL)
		return false;
	if (IsA(node, SubqueryScan))
	{
		inner = &((SubqueryScan *) node)->subplan;
		node = ((SubqueryScan *) node)->subplan;
	}
	memcpy(&sub, stmt, sizeof(PlannedStmt));
	sub.planTree = node;
	cand = gp_slice_agg_query(raw);
	if (cand != NULL)
		done = gp_slice_agg_plan(cand, raw, &sub);
	if (!done)
	{
		gp_slice_arm_distinct_ok = raw->distinctClause != NIL;
		cand = gp_slice_join_query(raw);
		gp_slice_arm_distinct_ok = false;
		if (cand != NULL)
		{
			gp_slice_machinery_rides = true;
			done = gp_slice_join_plan(cand, &sub, 0, 0);
			gp_slice_machinery_rides = false;
		}
	}
	if (!done && raw->hasSubLinks && gp_slice_having_sublinks_only(raw))
	{
		Query	   *probe = copyObject(raw);

		probe->hasSubLinks = false;
		probe->havingQual = NULL;
		if (gp_slice_join_query(probe) != NULL)
			done = gp_slice_arm_partial_plan(raw, &sub);
	}
	if (done)
	{
		*inner = sub.planTree;
		gp_slice_union_branch_rename(sub.planTree, child_rti);
	}
	return done;
}

/* The Append of a UNION ALL the planner did not flatten */
static bool
gp_slice_setop_append_apply(List *branches, PlannedStmt *stmt, Append *append,
							int base)
{
	ListCell   *lc;
	bool		replaced = false;
	int			i = 0;

	if (list_length(append->appendplans) != list_length(branches))
		return false;
	foreach(lc, append->appendplans)
	{
		GpUnionBranch *branch = list_nth(branches, i);

		if (branch->raw != NULL)
			replaced |= gp_slice_setop_branch_apply(branch->raw, stmt, (Plan **) &lfirst(lc),
												base + branch->leaf_rti);
		i++;
	}
	return replaced;
}

/*
 * The apply of the branches along the tree of the set operations of the
 * query: the plan mirrors the tree one to one, and the slot of every
 * branch is written through the parent chain of the plan, never through
 * a copy of a pointer
 */
static bool
gp_slice_setop_tree_apply(Query *parse, Node *node, Plan **slot,
						  PlannedStmt *stmt, List *branches, int *pos,
						  int base)
{
	if (IsA(node, RangeTblRef))
	{
		GpUnionBranch *branch = list_nth(branches, *pos);

		(*pos)++;
		if (branch->raw == NULL)
			return true;
		return gp_slice_setop_branch_apply(branch->raw, stmt, slot,
										   base + branch->leaf_rti);
	}
	if (!IsA(node, SetOperationStmt) || slot == NULL || *slot == NULL ||
		!IsA(*slot, SetOp))
		return false;
	return gp_slice_setop_tree_apply(parse,
									 ((SetOperationStmt *) node)->larg,
									 &((SetOp *) *slot)->plan.lefttree, stmt,
									 branches, pos, base) &&
		gp_slice_setop_tree_apply(parse,
								  ((SetOperationStmt *) node)->rarg,
								  &((SetOp *) *slot)->plan.righttree, stmt,
								  branches, pos, base);
}


static bool
gp_slice_setop_plan_slots(Plan **slot, List **slots)
{
	if (*slot == NULL)
		return false;
	if (IsA(*slot, SetOp))
		return gp_slice_setop_plan_slots(&((SetOp *) *slot)->plan.lefttree,
										 slots) &&
			gp_slice_setop_plan_slots(&((SetOp *) *slot)->plan.righttree,
									  slots);
	*slots = lappend(*slots, slot);
	return true;
}

/*
 * The branches answer the leaves of the plan of the set operation: a
 * branch the machinery claims has its plan replaced by the slice, and
 * a branch it does not claim keeps the plan of the coordinator.  The
 * leaves of the plan and the branches pair in the order of the walk
 */
static bool
gp_slice_setop_branches_apply(Query *parse, Plan *plan, PlannedStmt *stmt,
							  List *branches)
{
	List	   *slots = NIL;
	ListCell   *lc;
	int			pos = 0;
	bool		replaced = false;

	if (!gp_slice_setop_plan_slots(&plan, &slots))
		return false;
	if (list_length(slots) != list_length(branches))
		return false;
	foreach(lc, slots)
	{
		GpUnionBranch *branch = list_nth(branches, pos);

		if (branch->raw != NULL)
			replaced |= gp_slice_setop_branch_apply(branch->raw, stmt,
													(Plan **) lfirst(lc),
													branch->leaf_rti);
		pos++;
	}
	return replaced;
}

/*
 * The appendrel of a UNION ALL that is the one subquery of the FROM
 * clause: the parent of the appendrel is the entry of the subquery, and
 * the entries of the branches stand behind the entries of the statement
 * at the offset the planner merged the range table of the subquery at
 */
static bool
gp_slice_from_union_apply(Query *parse, List *branches, PlannedStmt *stmt)
{
	Plan	   *plan;
	Append	   *append;
	List	   *children = NIL;
	ListCell   *lc;
	RangeTblEntry *parent = NULL;
	Index		parent_rti = 0;
	int			offset = -1;
	bool		replaced = false;
	int			i;

	/* The entry of the subquery of the FROM clause is an appendrel now */
	i = 0;
	foreach_node(RangeTblEntry, rte, parse->rtable)
	{
		i++;
		if (rte->rtekind == RTE_SUBQUERY && rte->inh)
		{
			parent = rte;
			parent_rti = i;
			break;
		}
	}
	if (parent == NULL)
		return false;

	/*
	 * The planner pushes the conditions of the outer query into the plans
	 * of the branches, not into their queries: a slice of a branch would
	 * answer without them.  A query of the outer query with no conditions
	 * of its own pushes nothing
	 */
	if (parse->jointree->quals != NULL)
		return false;
	foreach(lc, stmt->appendRelations)
	{
		AppendRelInfo *appinfo = lfirst_node(AppendRelInfo, lc);

		if (appinfo->parent_relid == parent_rti)
			children = lappend_int(children, appinfo->child_relid);
	}
	if (list_length(children) != list_length(branches))
		return false;

	/* The children stand behind the entries of the statement at one offset */
	i = 0;
	foreach(lc, children)
	{
		GpUnionBranch *branch = list_nth(branches, i);
		int			child_offset = lfirst_int(lc) - branch->leaf_rti;

		i++;
		if (offset < 0)
			offset = child_offset;
		else if (child_offset != offset)
			return false;
	}
	if (offset < list_length(parse->rtable) - list_length(children))
		return false;

	/* The append of the branches, below the plan of the outer query */
	plan = stmt->planTree;
	while (plan != NULL && (IsA(plan, Agg) || IsA(plan, Sort) ||
							IsA(plan, Limit) || IsA(plan, Result) ||
							IsA(plan, SubqueryScan) ||
							IsA(plan, IncrementalSort)))
	{
		if (IsA(plan, SubqueryScan))
			plan = ((SubqueryScan *) plan)->subplan;
		else
			plan = plan->lefttree;
	}
	if (plan == NULL || !IsA(plan, Append))
		return false;
	append = (Append *) plan;
	if (list_length(append->appendplans) != list_length(branches))
		return false;

	i = 0;
	foreach(lc, append->appendplans)
	{
		GpUnionBranch *branch = list_nth(branches, i);
		RangeTblEntry *leaf;

		i++;
		if (branch->raw == NULL)
			continue;

		/*
		 * The planner pushes the conditions of the outer query into the
		 * queries of the branches: the copy of the branch is of the
		 * entry of the leaf, as the planner left it
		 */
		leaf = rt_fetch(offset + branch->leaf_rti, parse->rtable);
		if (leaf->rtekind != RTE_SUBQUERY || leaf->subquery == NULL)
			continue;
		/*
		 * A branch that reads the answers of the CTEs of the query, or
		 * their bodies the rewriter has inlined, joined the way the
		 * answers join by one fragment: the CTEs of the query ride on
		 * the branch, and its references point one level up to them.
		 * The machinery of the answers reads the branch before the
		 * machinery of the joins: a join of the answers broadcast would
		 * aggregate the share of one segment alone
		 */
		{
			Query	   *braw = gp_slice_query_copy(leaf->subquery);
			ListCell   *lr;
			bool		mine = true;

			foreach(lr, braw->rtable)
			{
				RangeTblEntry *r = lfirst_node(RangeTblEntry, lr);

				if (r->rtekind == RTE_CTE &&
					(r->self_reference || r->ctelevelsup != 1))
				{
					mine = false;
					break;
				}
			}
			if (mine)
			{
				if (parse->cteList != NIL)
				{
					braw->cteList = copyObject(parse->cteList);
					foreach(lr, braw->rtable)
					{
						RangeTblEntry *r = lfirst_node(RangeTblEntry, lr);

						if (r->rtekind == RTE_CTE)
							r->ctelevelsup = 0;
					}
				}
				branch->raw = gp_slice_ctemulti_query(braw);
				branch->ctemulti = branch->raw != NULL;
			}
		}
		if (branch->raw == NULL)
			branch->raw = gp_slice_query_copy(leaf->subquery);
		if (branch->raw == NULL)
			continue;
		if (branch->ctemulti)
		{
			PlannedStmt sub;

			memcpy(&sub, stmt, sizeof(PlannedStmt));
			sub.planTree = lfirst(lc);
			if (gp_slice_ctemulti_plan(branch->raw, &sub))
			{
				lfirst(lc) = sub.planTree;
				gp_slice_union_branch_rename(sub.planTree,
											 offset + branch->leaf_rti);
				replaced = true;
			}
			continue;
		}
		replaced |= gp_slice_setop_branch_apply(branch->raw, stmt,
										(Plan **) &lfirst(lc),
										offset + branch->leaf_rti);
	}
	return replaced;
}

bool
gp_slice_union_branches_plan(Query *parse, List *branches, PlannedStmt *stmt)
{
	Plan	   *plan;

	if (parse->setOperations != NULL)
	{
		/*
		 * A set operation the planner did not flatten: the SetOp of an
		 * INTERSECT or an EXCEPT, or the Append of a UNION ALL of
		 * branches it did not pull up, stays on the coordinator above
		 * the slices of the branches
		 */
		plan = stmt->planTree;
		while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit) ||
								IsA(plan, Result) ||
								(parse->hasAggs && IsA(plan, Agg) &&
								 plan->righttree == NULL)))
			plan = plan->lefttree;
		if (plan == NULL)
			return false;
		if (IsA(plan, Append))
			return gp_slice_setop_append_apply(branches, stmt,
											   (Append *) plan, 0);
		if (IsA(plan, SetOp))
			return gp_slice_setop_branches_apply(parse, plan, stmt, branches);
		return false;
	}

	/* A UNION ALL that is the one subquery of the FROM clause */
	if (IsA(parse->jointree, FromExpr) &&
		list_length(parse->jointree->fromlist) == 1 &&
		IsA(linitial(parse->jointree->fromlist), RangeTblRef))
	{
		RangeTblEntry *rte = rt_fetch(linitial_node(RangeTblRef,
													parse->jointree->fromlist)->rtindex,
									  parse->rtable);

		if (rte->rtekind == RTE_SUBQUERY && rte->inh)
		{
			/*
			 * A top-level UNION ALL flattens the same way, and its
			 * appendrel is of the leftmost leaf: the machinery of the
			 * appendrel answers it before the machinery of the FROM
			 * clause
			 */
			if (gp_slice_union_branches_apply(branches, stmt, stmt->planTree,
											  0, list_length(parse->rtable)))
				return true;
			return gp_slice_from_union_apply(parse, branches, stmt);
		}
		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			rte->subquery->setOperations != NULL)
		{
			/*
			 * The planner folds the subquery of the FROM and keeps the
			 * SetOp nodes of an INTERSECT or an EXCEPT: an aggregate of
			 * the query rides above the SetOp, the slices of the branches
			 * pair under it
			 */
			plan = stmt->planTree;
			while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit) ||
									IsA(plan, Result) ||
									(parse->hasAggs && IsA(plan, Agg) &&
									 plan->righttree == NULL)))
				plan = plan->lefttree;
			if (plan == NULL || !IsA(plan, SetOp))
				return false;
			return gp_slice_setop_branches_apply(parse, plan, stmt, branches);
		}
		return false;
	}

	/* The planner flattens the union into an appendrel of the branches */
	return gp_slice_union_branches_apply(branches, stmt, stmt->planTree, 0,
										 list_length(parse->rtable));
}

/*
 * The scan of the query the machinery answers, under the wrappers of an
 * arm of the union: every scan names the entry of the statement it reads,
 * and the query of a candidate names the join the machinery answers.  The
 * wrappers between keep their plans: the windows, the filters and the
 * projections read the answer the segments bring
 */
static Plan **
gp_slice_union_arm_slot(Plan *plan, Query *level, PlannedStmt *stmt,
						Query *(*candidate_of)(Query *), Query **cand_p,
						Index *rti_p)
{
	while (plan != NULL)
	{
		if (IsA(plan, SubqueryScan))
		{
			SubqueryScan *scan = (SubqueryScan *) plan;
			RangeTblEntry *rte;

			if (!IsA(level->jointree, FromExpr) ||
				list_length(level->jointree->fromlist) != 1 ||
				!IsA(linitial(level->jointree->fromlist), RangeTblRef))
				return NULL;
			rte = rt_fetch(linitial_node(RangeTblRef,
										 level->jointree->fromlist)->rtindex,
						   level->rtable);
			if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL)
				return NULL;
			level = rte->subquery;
			if (rt_fetch(scan->scan.scanrelid, stmt->rtable)->rtekind !=
				RTE_SUBQUERY)
				return NULL;
			{
				Query	   *cand = candidate_of(level);

				if (cand != NULL)
				{
					*cand_p = cand;
					*rti_p = scan->scan.scanrelid;
					return &scan->subplan;
				}
			}
			plan = scan->subplan;
			continue;
		}
		if (plan->righttree != NULL || plan->lefttree == NULL ||
			!(IsA(plan, Sort) || IsA(plan, IncrementalSort) ||
			  IsA(plan, Limit) || IsA(plan, Result) || IsA(plan, WindowAgg)))
			return NULL;
		plan = plan->lefttree;
	}
	return NULL;
}

/*
 * Run the aggregate of every arm of the union on the segments.  The
 * wrappers of every arm, the windows among them, keep the plan of the
 * coordinator above the slice, and the union keeps the append of the
 * answers.  An arm whose slice the machinery refuses keeps its plan, and
 * the union reads its rows whole either way
 */
static Query *gp_slice_union_arms_ranked(Query *parse);
static void gp_slice_arm_slice_rename(Plan *tree, Index rti, PlannedStmt *stmt);

bool
gp_slice_union_arms_plan(Query *parse, List *rtis, PlannedStmt *stmt)
{
	Plan	   *plan = stmt->planTree;
	Query	   *ranked;
	Append	   *append;
	ListCell   *lc;
	int			i;
	bool		replaced = false;

	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit) ||
							IsA(plan, IncrementalSort) || IsA(plan, Result) ||
							IsA(plan, Unique)))
		plan = plan->lefttree;
	if (plan == NULL || !IsA(plan, Append))
		return false;
	append = (Append *) plan;
	if (list_length(append->appendplans) != list_length(rtis))
		return false;
	ranked = gp_slice_union_arms_ranked(parse);
	if (ranked == NULL)
		return false;

	i = 0;
	foreach(lc, append->appendplans)
	{
		Plan	  **slot;
		Query	   *arm;
		Query	   *cand = NULL;
		Index		rti = 0;
		PlannedStmt sub;
		bool		done;

		if (i >= list_length(rtis))
			break;
		arm = rt_fetch(list_nth_int(rtis, i), ranked->rtable)->subquery;
		i++;
		if (arm == NULL)
			continue;
		slot = gp_slice_union_arm_slot(lfirst(lc), arm, stmt,
									   gp_slice_join_query, &cand, &rti);
		if (slot == NULL)
			continue;
		memcpy(&sub, stmt, sizeof(PlannedStmt));
		sub.planTree = *slot;
		gp_slice_machinery_rides = true;
		done = gp_slice_join_plan(cand, &sub, 0, 0);
		gp_slice_machinery_rides = false;
		if (done)
		{
			gp_slice_arm_slice_rename(sub.planTree, rti, stmt);
			*slot = sub.planTree;
			replaced = true;
		}
	}
	return replaced;
}

/*
 * The descriptor of the slice that replaced the query names its columns by
 * the entry the scan reads, the way every slice of an arm does
 */
static void
gp_slice_arm_slice_rename(Plan *tree, Index rti, PlannedStmt *stmt)
{
	Plan	   *walk = tree;
	CustomScan *cscan = NULL;

	while (walk != NULL && !IsA(walk, CustomScan))
	{
		if (walk->righttree != NULL)
			return;
		walk = walk->lefttree;
	}
	if (walk == NULL)
		return;
	cscan = (CustomScan *) walk;
	if (cscan->methods != &gp_slice_plan_methods)
		return;
	gp_slice_descriptor_rename(cscan, rti, rt_fetch(rti, stmt->rtable));
}

/*
 * The query whose set operation is the union the machinery answers: the
 * set operation of the query itself, or of the one subquery of its FROM
 * clause
 */
static Query *
gp_slice_union_arms_ranked(Query *parse)
{
	RangeTblEntry *rte;

	if (parse->setOperations != NULL)
		return parse;
	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef))
		return NULL;
	rte = rt_fetch(linitial_node(RangeTblRef,
								 parse->jointree->fromlist)->rtindex,
				   parse->rtable);
	if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
		rte->lateral || rte->self_reference ||
		rte->subquery->setOperations == NULL)
		return NULL;
	return rte->subquery;
}

/* Whether any operation of the tree of the set operations is UNION ALL */
static bool
gp_slice_setop_any_union_all(Node *node)
{
	if (node == NULL || !IsA(node, SetOperationStmt))
		return false;
	if (((SetOperationStmt *) node)->op == SETOP_UNION &&
		((SetOperationStmt *) node)->all)
		return true;
	return gp_slice_setop_any_union_all(((SetOperationStmt *) node)->larg) ||
		gp_slice_setop_any_union_all(((SetOperationStmt *) node)->rarg);
}

/*
 * Give a query the DISTINCT over its whole target list: the set
 * operations of a query compare their inputs by every column, so an arm
 * that answers the distinct rows of its own share keeps the answer of
 * the set operation whole, and the operation above pairs small sets
 */
static bool
gp_slice_arm_distinct(Query *query)
{
	ListCell   *lc;

	if (query->distinctClause != NIL || query->targetList == NIL)
		return false;
	foreach(lc, query->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Oid			eqop;
		bool		hashable;

		if (tle->resjunk)
			continue;
		get_sort_group_operators(exprType((Node *) tle->expr),
								 false, true, false,
								 NULL, &eqop, NULL, &hashable);
		if (!OidIsValid(eqop))
			return false;
	}
	query->distinctClause = NIL;
	foreach(lc, query->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		SortGroupClause *clause;
		Oid			eqop;
		bool		hashable;

		if (tle->resjunk)
			continue;
		get_sort_group_operators(exprType((Node *) tle->expr),
								 false, true, false,
								 NULL, &eqop, NULL, &hashable);
		clause = makeNode(SortGroupClause);
		clause->tleSortGroupRef = assignSortGroupRef(tle, query->targetList);
		clause->eqop = eqop;
		clause->sortop = InvalidOid;
		clause->nulls_first = false;
		clause->hashable = hashable;
		query->distinctClause = lappend(query->distinctClause, clause);
	}
	return query->distinctClause != NIL;
}

/*
 * Give the arms of a set operation their DISTINCT: every operation but
 * the UNION ALL answers distinct rows, so the arms of a tree without a
 * UNION ALL answer the distinct rows of their shares
 */
static void
gp_slice_arm_distinct_pushdown(List *branches)
{
	ListCell   *lc;

	foreach(lc, branches)
	{
		GpUnionBranch *branch = lfirst(lc);

		if (branch->raw == NULL || branch->raw->hasAggs ||
			branch->raw->groupClause != NIL)
			continue;
		gp_slice_arm_distinct(branch->raw);
	}
}

/*
 * The set operation inside the one derived table of the body of a CTE:
 * cross_items of TPC-DS q14 joins the item table with the intersection
 * of the three joins of the facts, and the body of the CTE is a join
 * whose one derived table carries the set operation.  The query of the
 * set operation when the shape matches, NULL when it does not
 */
static Query *
gp_slice_cte_body_setop(Query *body)
{
	RangeTblEntry *setop_rte = NULL;
	ListCell   *lc;

	if (body->setOperations != NULL || body->hasAggs || body->hasSubLinks ||
		body->hasWindowFuncs || body->hasTargetSRFs || body->hasRowSecurity ||
		body->groupClause != NIL || body->groupingSets != NIL ||
		body->distinctClause != NIL || body->limitCount != NULL ||
		body->limitOffset != NULL || body->sortClause != NIL ||
		!IsA(body->jointree, FromExpr))
		return NULL;
	foreach(lc, body->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			rte->subquery->setOperations != NULL)
		{
			if (setop_rte != NULL)
				return NULL;
			setop_rte = rte;
		}
	}
	if (setop_rte == NULL)
		return NULL;
	return setop_rte->subquery;
}

/*
 * The place of the leaves of the set operation in the flat range table
 * of the statement: the planner copies the entries of the query into
 * the flat table, and the tables of the arms stand behind the leaves in
 * the order of the leaves, so the blocks of the tables prove the place
 * of the leaves, which stands before the first block
 */
static int
gp_slice_flat_setop_base(PlannedStmt *stmt, Query *setop_query,
						 List *branches)
{
	int			n = list_length(setop_query->rtable);
	int			total = list_length(stmt->rtable);
	int			arm_len = 0;
	ListCell   *lc;

	foreach(lc, branches)
	{
		GpUnionBranch *branch = lfirst(lc);

		if (branch->raw == NULL || branch->raw->rtable == NIL)
			return -1;
		arm_len += list_length(branch->raw->rtable);
	}
	for (int f = 1; f + n + arm_len - 1 <= total; f++)
	{
		int			at = f + n;
		bool		ok = true;

		foreach(lc, branches)
		{
			GpUnionBranch *branch = lfirst(lc);
			int			nrtes = list_length(branch->raw->rtable);

			if (at + nrtes - 1 > total)
			{
				ok = false;
				break;
			}
			for (int m = 1; m <= nrtes; m++)
			{
				RangeTblEntry *flat = rt_fetch(at + m - 1, stmt->rtable);
				RangeTblEntry *want = rt_fetch(m, branch->raw->rtable);

				if (flat->rtekind != want->rtekind ||
					(flat->rtekind == RTE_RELATION &&
					 flat->relid != want->relid))
				{
					ok = false;
					break;
				}
			}
			if (!ok)
				break;
			at += nrtes;
		}
		if (ok)
			return f - 1;
	}
	return -1;
}

/*
 * The one SetOp node of a plan, found below the unary nodes and the
 * joins the body of the CTE reads above it: the set operation inside a
 * derived table plans as the one SetOp of the subplan of the CTE
 */
static Plan *
gp_slice_plan_setop_find(Plan *plan, int *count)
{
	Plan	   *found;

	if (plan == NULL)
		return NULL;
	if (IsA(plan, SetOp))
	{
		(*count)++;
		return plan;
	}
	found = gp_slice_plan_setop_find(plan->lefttree, count);
	if (found != NULL)
		return found;
	found = gp_slice_plan_setop_find(plan->righttree, count);
	if (found != NULL)
		return found;
	if (IsA(plan, Append))
	{
		foreach_ptr(Plan, child, ((Append *) plan)->appendplans)
		{
			found = gp_slice_plan_setop_find(child, count);
			if (found != NULL)
				return found;
		}
	}
	if (IsA(plan, MergeAppend))
	{
		foreach_ptr(Plan, child, ((MergeAppend *) plan)->mergeplans)
		{
			found = gp_slice_plan_setop_find(child, count);
			if (found != NULL)
				return found;
		}
	}
	return NULL;
}

/* The slices of the body of one CTE of the query */
typedef struct GpCteSlice
{
	Query	   *cand;			/* the body: an aggregate or a join */
	List	   *branches;		/* the body: a set operation */
	bool		union_all;		/* the body is a UNION ALL */
	bool		subagg;			/* the body: a scalar aggregate over an append */
	Query	   *setop_query;	/* the query whose set operations the plan mirrors */
	bool		body_setop;		/* the set operation rides a derived table of the body */
} GpCteSlice;

/*
 * The body of a CTE that answers one splittable aggregate over the union
 * all of the plain arms of one table each: the segments replay the body
 * over their shares and answer the partial pair of every aggregate, and
 * the combine of the coordinator finishes the aggregate over the pairs
 * of the segments
 */
static Query *
gp_slice_cte_subagg_candidate(Query *body)
{
	RangeTblEntry *rte;
	Query	   *append;
	List	   *rtis = NIL;
	ListCell   *lc;
	ListCell   *lc2;
	int			nagg = 0;
	int			nhash = 0;

	if (body->commandType != CMD_SELECT || !body->hasAggs ||
		body->hasWindowFuncs || body->hasSubLinks ||
		body->setOperations != NULL || body->cteList != NIL ||
		body->groupingSets != NIL || body->groupClause != NIL ||
		body->havingQual != NULL || body->distinctClause != NIL ||
		body->rowMarks != NIL || body->sortClause != NIL ||
		body->limitCount != NULL || body->limitOffset != NULL)
		return NULL;
	if (!IsA(body->jointree, FromExpr) ||
		list_length(body->jointree->fromlist) != 1 ||
		!IsA(linitial(body->jointree->fromlist), RangeTblRef))
		return NULL;
	rte = rt_fetch(linitial_node(RangeTblRef,
								 body->jointree->fromlist)->rtindex,
				   body->rtable);
	if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
		rte->lateral || rte->self_reference)
		return NULL;
	append = rte->subquery;

	/*
	 * The append of the body is a union all whose every arm reads one
	 * hashed table with the copies of the tables every segment holds:
	 * the share of a segment joins the copies whole, and answers the
	 * partial of the whole arm
	 */
	if (append->hasWindowFuncs || append->hasSubLinks ||
		append->cteList != NIL || append->groupingSets != NIL ||
		append->groupClause != NIL || append->distinctClause != NIL ||
		append->limitCount != NULL || append->limitOffset != NULL)
		return NULL;
	if (!gp_slice_union_all_tree(append, append->setOperations, &rtis))
		return NULL;
	foreach_int(rti, rtis)
	{
		RangeTblEntry *arm = rt_fetch(rti, append->rtable);

		nhash = 0;
		if (arm->rtekind != RTE_SUBQUERY || arm->subquery == NULL ||
			arm->lateral || arm->self_reference)
			return NULL;
		if (arm->subquery->hasWindowFuncs || arm->subquery->hasSubLinks ||
			arm->subquery->setOperations != NULL ||
			arm->subquery->cteList != NIL ||
			arm->subquery->groupingSets != NIL ||
			arm->subquery->groupClause != NIL ||
			arm->subquery->havingQual != NULL ||
			arm->subquery->distinctClause != NIL ||
			arm->subquery->limitCount != NULL ||
			arm->subquery->limitOffset != NULL)
			return NULL;
		if (!IsA(arm->subquery->jointree, FromExpr))
			return NULL;
		foreach(lc2, arm->subquery->rtable)
		{
			RangeTblEntry *r = lfirst_node(RangeTblEntry, lc2);
			GpPolicy	policy;

			if (r->rtekind != RTE_RELATION || r->relid == 0)
				return NULL;
			if (!gp_policy_get(r->relid, &policy))
				return NULL;
			if (policy.replicated)
				continue;
			if (policy.nbuckets <= 0 || gp_policy_has_coordinator(&policy))
				return NULL;
			nhash++;
		}
		if (nhash != 1)
			return NULL;
	}
	foreach(lc, body->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		if (tle->resjunk)
			continue;
		if (!IsA(tle->expr, Aggref) ||
			!gp_partial_splittable((Aggref *) tle->expr))
			return NULL;
		if (++nagg > 1)
			return NULL;
	}
	if (nagg != 1)
		return NULL;
	if (gp_slice_initplan_outer_vars((Node *) body, NULL))
		return NULL;
	return body;
}

/* The guard of the recursion of the broadcast materialization */
void gp_slice_cte_broadcast(Query *parse);
bool		gp_bcast_busy = false;

/* The machinery of the CTE bodies answers the wrapped body of a
 * broadcast: the machine of the broadcast stays out of its planning */
static bool gp_bcast_wrapped = false;
static int	gp_bcast_counter = 0;

/* The broadcast table of the previous statement, to drop */
static char *gp_bcast_stale = NULL;

/* Whether the expression tree holds a sublink that reads the CTE named */
static bool
gp_bcast_sublink_of(Node *node, void *ctename_void)
{
	const char *ctename = (const char *) ctename_void;

	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
	{
		SubLink   *sub = (SubLink *) node;

		if (IsA(sub->subselect, Query))
		{
			Query	   *sq = (Query *) sub->subselect;

			if (IsA(sq->jointree, FromExpr))
			{
				ListCell   *lc;

				foreach(lc, sq->jointree->fromlist)
				{
					if (IsA(lfirst(lc), RangeTblRef))
					{
						RangeTblEntry *rte = rt_fetch(
							((RangeTblRef *) lfirst(lc))->rtindex, sq->rtable);

						if (rte->rtekind == RTE_CTE &&
							rte->ctename != NULL &&
							strcmp(rte->ctename, ctename) == 0)
							return true;
					}
				}
			}
		}
	}
	return expression_tree_walker(node, gp_bcast_sublink_of,
								  unconstify(char *, ctename));
}

/* Whether the query holds a sublink whose subselect reads the CTE named */
static bool
gp_bcast_query_sublink_of(Query *query, const char *ctename)
{
	ListCell   *lc;

	if (gp_bcast_sublink_of((Node *) query->jointree->quals,
							unconstify(char *, ctename)) ||
		gp_bcast_sublink_of((Node *) query->targetList,
							unconstify(char *, ctename)))
		return true;
	if (query->setOperations != NULL &&
		gp_bcast_sublink_of(query->setOperations, unconstify(char *, ctename)))
		return true;

	/*
	 * The readers of the CTE live in the subqueries of the query too: the
	 * arms of a union of the one derived table of the FROM clause read it
	 * by the conditions of their own levels (query14).  The bodies of the
	 * CTEs of the level carry readers of their own: the threshold of
	 * best_ss_customer of query23 reads max_store_sales by its own select
	 */
	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			gp_bcast_query_sublink_of(rte->subquery, ctename))
			return true;
	}
	return false;
}

static bool gp_bcast_cte_read_query(Query *query, const char *ctename);

static bool gp_bcast_cte_read_query(Query *query, const char *ctename);

/*
 * Whether any entry of the from lists of the query, at any level and in
 * any body of its CTEs, reads the CTE named
 */
static bool
gp_bcast_query_from_of(Query *query, const char *ctename)
{
	ListCell   *lc;

	if (query == NULL)
		return false;
	if (IsA(query->jointree, FromExpr))
	{
		foreach(lc, query->jointree->fromlist)
		{
			if (!IsA(lfirst(lc), RangeTblRef))
				continue;
			{
				RangeTblEntry *rte = rt_fetch(
					((RangeTblRef *) lfirst(lc))->rtindex, query->rtable);

				if (rte->rtekind == RTE_CTE && rte->ctename != NULL &&
					strcmp(rte->ctename, ctename) == 0)
					return true;
			}
		}
	}
	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			gp_bcast_query_from_of(rte->subquery, ctename))
			return true;
	}
	foreach(lc, query->cteList)
	{
		CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);

		if (cte->ctequery != NULL && IsA(cte->ctequery, Query) &&
			gp_bcast_query_from_of((Query *) cte->ctequery, ctename))
			return true;
	}
	return false;
}

/* Whether an expression tree holds a sublink whose query reads the CTE named */
static bool
gp_bcast_sublink_cte_read(Node *node, const char *ctename)
{
	if (node == NULL)
		return false;
	if (IsA(node, SubLink) && IsA(((SubLink *) node)->subselect, Query) &&
		gp_bcast_cte_read_query((Query *) ((SubLink *) node)->subselect,
								ctename))
		return true;
	return expression_tree_walker(node, gp_bcast_sublink_cte_read,
								  unconstify(char *, ctename));
}

/*
 * Whether any entry of the range tables of the query, at any level and
 * inside any sublink, reads the CTE named
 */
static bool
gp_bcast_cte_read_query(Query *query, const char *ctename)
{
	ListCell   *lc;

	if (query == NULL)
		return false;
	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_CTE && rte->ctename != NULL &&
			strcmp(rte->ctename, ctename) == 0)
			return true;
		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			gp_bcast_cte_read_query(rte->subquery, ctename))
			return true;
	}
	if (IsA(query->jointree, FromExpr) &&
		(gp_bcast_sublink_cte_read((Node *) query->jointree->quals, ctename) ||
		 gp_bcast_sublink_cte_read((Node *) query->targetList, ctename)))
		return true;
	if ((query->havingQual != NULL &&
		 gp_bcast_sublink_cte_read(query->havingQual, ctename)) ||
		(query->setOperations != NULL &&
		 gp_bcast_sublink_cte_read(query->setOperations, ctename)))
		return true;
	foreach(lc, query->cteList)
	{
		CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);

		if (cte->ctequery != NULL && IsA(cte->ctequery, Query) &&
			gp_bcast_cte_read_query((Query *) cte->ctequery, ctename))
			return true;
	}
	return false;
}

/*
 * The remap of the conditions of a reader after a fold: the columns of
 * the table of the fold name the columns of the set, which took them
 * past the columns of its own
 */
typedef struct GpBcastRemap
{
	Index		fromrti;
	Index		torti;
	int			shift;
} GpBcastRemap;

static bool
gp_bcast_fold_remap_walker(Node *node, GpBcastRemap *map)
{
	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		if (var->varno == map->fromrti && var->varlevelsup == 0 &&
			var->varattno > 0)
		{
			var->varno = map->torti;
			if (var->varnosyn > 0)
				var->varnosyn = map->torti;
			var->varattno += map->shift;
			if (var->varattnosyn > 0)
				var->varattnosyn += map->shift;
		}
		return false;
	}
	return expression_tree_walker(node, gp_bcast_fold_remap_walker, map);
}

/*
 * The per-arm queries of a body whose one derived table is a UNION ALL
 * of the plain selects of single tables: the set of every arm answers
 * on the segments by the slices of the join of its own (the join of
 * the arm's table with the tables of the body), and the sets of the
 * arms gather to the coordinator, whose dedup carries the whole set.
 * NIL when the body holds no such union or an arm reads more than its
 * one table
 */
typedef struct GpBcastArm
{
	Index		derived_rti;	/* the entry of the union in the body */
	Query	   *arm_select;		/* the select of the arm */
	List	   *arm_tlist;		/* its target list, the column map */
} GpBcastArm;

static bool
gp_bcast_arm_remap_walker(Node *node, GpBcastArm *map)
{
	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		if (var->varno == map->derived_rti && var->varlevelsup == 0 &&
			var->varattno > 0 &&
			var->varattno <= list_length(map->arm_tlist))
		{
			TargetEntry *tle = list_nth(map->arm_tlist, var->varattno - 1);

			if (IsA(tle->expr, Var))
			{
				Var		   *av = (Var *) copyObject(tle->expr);

				av->varno = map->derived_rti;
				if (av->varnosyn > 0)
					av->varnosyn = map->derived_rti;
				*(Var *) var = *av;
			}
		}
		return false;
	}
	return expression_tree_walker(node, gp_bcast_arm_remap_walker, map);
}

/* Whether the select of an arm reads one table and nothing else */
static bool
gp_bcast_arm_is_plain(Query *arm)
{
	RangeTblEntry *rte;

	if (arm->setOperations != NULL || arm->hasAggs || arm->hasSubLinks ||
		arm->hasWindowFuncs || arm->groupClause != NIL ||
		arm->distinctClause != NIL || arm->limitCount != NULL ||
		!IsA(arm->jointree, FromExpr) ||
		list_length(arm->jointree->fromlist) != 1 ||
		!IsA(linitial(arm->jointree->fromlist), RangeTblRef))
		return false;
	rte = rt_fetch(linitial_node(RangeTblRef,
								 arm->jointree->fromlist)->rtindex,
				   arm->rtable);
	return rte->rtekind == RTE_RELATION;
}

/*
 * The arms of the UNION ALL of the one derived table of the body: the
 * leaves of the tree of the set operations, each a plain select of one
 * table.  NIL when a leaf reads more than its one table
 */
static List *
gp_bcast_arm_selects(Query *unionq, List *union_rtable)
{
	List	   *arms = NIL;

	if (unionq->setOperations == NULL ||
		!gp_slice_setop_all_union(unionq->setOperations))
		return NIL;
	{
		SetOperationStmt *setop = (SetOperationStmt *) unionq->setOperations;
		ListCell   *lc;

		foreach(lc, list_make2(setop->larg, setop->rarg))
		{
			Node	   *ref = lfirst(lc);
			RangeTblEntry *rte;

			if (!IsA(ref, RangeTblRef))
				return NIL;
			rte = rt_fetch(((RangeTblRef *) ref)->rtindex, union_rtable);
			if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
				!gp_bcast_arm_is_plain(rte->subquery))
				return NIL;
			arms = lappend(arms, rte->subquery);
		}
	}
	return arms;
}

/*
 * The queries of the arms of the body: the body's own query, in which
 * the entry of the union took the table of the arm, and the conditions
 * that named the columns of the union name the columns of the arm's
 * table, by the target list of the arm's select.  NIL when no union of
 * plain single-table arms is found, or an arm's column is named that
 * the arm's select does not answer
 */
static List *
gp_bcast_arms_split(Query *body)
{
	ListCell   *lc;
	RangeTblEntry *derived = NULL;
	Index		derived_rti = 0;
	int			i = 0;
	List	   *arm_selects;
	ListCell   *la;
	List	   *armqs = NIL;

	if (!IsA(body->jointree, FromExpr))
		return NIL;
	foreach(lc, body->jointree->fromlist)
	{
		RangeTblEntry *rte;

		i++;
		if (!IsA(lfirst(lc), RangeTblRef))
			continue;
		rte = rt_fetch(((RangeTblRef *) lfirst(lc))->rtindex, body->rtable);
		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			rte->subquery->setOperations != NULL &&
			gp_slice_setop_all_union(rte->subquery->setOperations))
		{
			if (derived != NULL)
				return NIL;
			derived = rte;
			derived_rti = i;
		}
	}
	if (derived == NULL)
		return NIL;
	arm_selects = gp_bcast_arm_selects(derived->subquery,
									   derived->subquery->rtable);
	if (arm_selects == NIL)
		return NIL;

	/* one query of the body per arm */
	foreach(la, arm_selects)
	{
		Query	   *armq = copyObject(body);
		Query	   *arm_select = lfirst(la);
		RangeTblEntry *repl;
		RangeTblEntry *srce;
		GpBcastArm	arm;

		/* the entry of the union takes the table of the arm */
		srce = linitial_node(RangeTblEntry, arm_select->rtable);
		repl = copyObject(srce);
		{
			ListCell   *rc = list_nth_cell(armq->rtable, derived_rti - 1);

			lfirst(rc) = repl;
		}
		arm.derived_rti = derived_rti;
		arm.arm_tlist = arm_select->targetList;
		gp_bcast_arm_remap_walker((Node *) armq->jointree->quals, &arm);
		armqs = lappend(armqs, armq);
	}
	return armqs;
}

/*
 * The fold of one join of a reader of the materialization: the reader
 * joins the set with a table by the key of the distribution of that
 * table, and the columns of the table the rest of the reader's
 * conditions name move into the body of the materialization, for a
 * replicated set joins a sharded table whole only by the key of the
 * shard, and the columns of another table would miss the rows of the
 * shards they do not live on (query54 joins its customers with the
 * addresses keyed by the address, and reads the county and the state
 * of the address)
 */
typedef struct GpBcastFold
{
	Oid			relid;			/* the table the fold moves */
	Index		rte_rti;		/* its entry in the range table of the level */
	AttrNumber	keyattno;		/* its column of the join, the key of the shard */
	AttrNumber	cteattno;		/* the column of the set it is joined by */
	Query	   *level;			/* the level that holds the join */
	Index		cte_rti;		/* the entry of the CTE in the same level */
	int			nctecols;		/* the columns of the set before the fold */
	int			ctecols;		/* the same count, the shift of the remap */
	Node	   *joinqual;		/* the condition of the join that folds */
	Node	   *skip;			/* the condition the readers' walk steps over */
} GpBcastFold;

static bool
gp_bcast_fold_var_walker(Node *node, GpBcastFold *fold)
{
	if (node == NULL)
		return false;
	if (fold->skip != NULL && node == fold->skip)
		return false;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		return var->varno == fold->rte_rti && var->varlevelsup == 0;
	}
	return expression_tree_walker(node, gp_bcast_fold_var_walker, fold);
}

/* Whether an expression names a column of the table of the fold */
static bool
gp_bcast_fold_names_table(Node *node, GpBcastFold *fold)
{
	return gp_bcast_fold_var_walker(node, fold);
}

/*
 * The fold of the reader of the CTE named, at one level: the level
 * joins the CTE with a table the CTE's own column is joined by the key
 * of the distribution of, and other conditions of the level name the
 * columns of that table.  TRUE when such a join is found
 */
static bool
gp_bcast_fold_find_qual(Node *qual, Query *level, Index cte_rti,
						GpBcastFold *fold)
{
	if (qual == NULL)
		return false;
	if (IsA(qual, BoolExpr) && ((BoolExpr *) qual)->boolop == AND_EXPR)
	{
		ListCell   *lc;
		bool		found = false;

		/*
		 * The conditions that name no columns of the table of the fold
		 * keep the walk going: the fold lives in one leaf of the tree,
		 * and the rest of the leaves hide it from a walk that stops
		 */
		foreach(lc, ((BoolExpr *) qual)->args)
			found |= gp_bcast_fold_find_qual(lfirst(lc), level, cte_rti,
											 fold);
		return found;
	}
	if (!IsA(qual, OpExpr) || list_length(((OpExpr *) qual)->args) != 2)
		return false;
	{
		OpExpr	   *op = (OpExpr *) qual;
		Node	   *a = linitial(op->args);
		Node	   *b = lsecond(op->args);
		Var		   *keyvar;
		Var		   *ctevar;
		RangeTblEntry *rte;
		GpPolicy	policy;
		int			k;
		ListCell   *lc;

		if (!IsA(a, Var) || !IsA(b, Var))
			return false;
		keyvar = (Var *) a;
		ctevar = (Var *) b;
		if (ctevar->varno != cte_rti || ctevar->varlevelsup != 0)
		{
			keyvar = (Var *) b;
			ctevar = (Var *) a;
			if (ctevar->varno != cte_rti || ctevar->varlevelsup != 0)
				return false;
		}
		if (keyvar->varlevelsup != 0 || keyvar->varattno <= 0)
			return false;
		rte = rt_fetch(keyvar->varno, level->rtable);
		if (rte->rtekind != RTE_RELATION)
			return false;
		if (!gp_policy_get(rte->relid, &policy) || policy.replicated)
			return false;
		for (k = 0; k < policy.nkeys; k++)
			if (policy.keys[k] == keyvar->varattno)
				break;
		if (k >= policy.nkeys)
			return false;

		/*
		 * The rest of the conditions of the level must name the columns
		 * of the table, or the fold moves a table nobody reads
		 */
		foreach(lc, ((BoolExpr *) level->jointree->quals)->args)
		{
			Node	   *other = lfirst(lc);

			if (other == qual)
				continue;
			if (gp_bcast_fold_names_table(other, &(GpBcastFold)
										 {.rte_rti = keyvar->varno}))
			{
				bool		used;

				fold->relid = rte->relid;
				fold->rte_rti = keyvar->varno;
				fold->keyattno = keyvar->varattno;
				fold->cteattno = ctevar->varattno;
				fold->level = level;
				fold->cte_rti = cte_rti;
				fold->joinqual = qual;
				fold->skip = qual;
				used = gp_bcast_fold_names_table(level->jointree->quals,
												 fold);
				fold->skip = NULL;
				if (used)
					return true;
			}
		}
	}
	return false;
}

static bool
gp_bcast_fold_find_level(Query *level, const char *ctename,
						 GpBcastFold *fold)
{
	ListCell   *lc;
	RangeTblEntry *cter = NULL;
	Index		cte_rti = 0;
	List	   *joins = NIL;

	if (!IsA(level->jointree, FromExpr))
		return false;
	foreach(lc, level->jointree->fromlist)
	{
		RangeTblEntry *rte;

		if (!IsA(lfirst(lc), RangeTblRef))
			continue;
		rte = rt_fetch(((RangeTblRef *) lfirst(lc))->rtindex, level->rtable);
		if (rte->rtekind == RTE_CTE && rte->ctename != NULL &&
			strcmp(rte->ctename, ctename) == 0)
		{
			cter = rte;
			cte_rti = ((RangeTblRef *) lfirst(lc))->rtindex;
		}
		else if (rte->rtekind == RTE_RELATION)
			joins = lappend(joins, rte);
	}
	if (cter != NULL)
	{
		char	   *dump = nodeToString(level->jointree->quals);
		FILE	   *f = fopen("/tmp/gp6pp_quals.txt", "a");

		if (f != NULL)
		{
			fprintf(f, "rti=%d cols=%d joins=%d\n", (int) cte_rti,
					(int) list_length(cter->eref->colnames),
					(int) list_length(joins));
			fprintf(f, "%s\n", dump);
			fclose(f);
		}
	}
	if (cter == NULL || joins == NIL || cter->eref == NULL ||
		list_length(cter->eref->colnames) <= 0)
	{
		list_free(joins);
		return false;
	}
	fold->nctecols = list_length(cter->eref->colnames);
	fold->ctecols = fold->nctecols;
	if (!gp_bcast_fold_find_qual(level->jointree->quals, level, cte_rti,
								 fold))
	{
		list_free(joins);
		return false;
	}
	list_free(joins);
	return true;
}

/* The fold at any level of the query, its subqueries and its CTEs */
static bool
gp_bcast_fold_find(Query *query, const char *ctename, GpBcastFold *fold)
{
	ListCell   *lc;

	if (query == NULL)
		return false;
	if (gp_bcast_fold_find_level(query, ctename, fold))
		return true;
	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			gp_bcast_fold_find(rte->subquery, ctename, fold))
			return true;
	}
	foreach(lc, query->cteList)
	{
		CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);

		if (cte->ctequery != NULL && IsA(cte->ctequery, Query) &&
			gp_bcast_fold_find((Query *) cte->ctequery, ctename, fold))
			return true;
	}
	return false;
}

/*
 * The body of the materialization takes the table of the fold: its
 * entry joins the from list by the key of the fold, and every column
 * of the table joins the columns of the answer
 */
static Query *
gp_bcast_body_extend(Query *body, GpBcastFold *fold)
{
	Query	   *extended = copyObject(body);
	RangeTblEntry *rte;
	RangeTblRef *ref;
	TargetEntry *ctetle;
	Var		   *keyvar;
	Var		   *colvar;
	OpExpr	   *join;
	ListCell   *lc;
	int			rti;

	rte = makeNode(RangeTblEntry);
	rte->rtekind = RTE_RELATION;
	rte->relid = fold->relid;
	rte->relkind = RELKIND_RELATION;
	rte->rellockmode = AccessShareLock;
	rte->inFromCl = true;
	{
		Relation	rel = table_open(fold->relid, AccessShareLock);

		rte->eref = makeAlias(pstrdup(NameStr(RelationGetForm(rel)->relname)),
							  NIL);
		table_close(rel, NoLock);
	}
	extended->rtable = lappend(extended->rtable, rte);
	rti = list_length(extended->rtable);
	addRTEPermissionInfo(&extended->rteperminfos, rte)->requiredPerms =
		ACL_SELECT;
	ref = makeNode(RangeTblRef);
	ref->rtindex = rti;
	extended->jointree->fromlist = lappend(extended->jointree->fromlist, ref);
	{
		char	   *d = nodeToString(extended->jointree->fromlist);
		FILE	   *f = fopen("/tmp/gp6pp_fromlist.txt", "a");

		if (f != NULL)
		{
			fprintf(f, "fromlist: %s\n", d);
			fclose(f);
		}
	}


	/* the join: the key of the table against the column of the set */
	ctetle = list_nth(extended->targetList, fold->cteattno - 1);
	if (!IsA(ctetle->expr, Var))
		return NULL;
	keyvar = makeVar(rti, fold->keyattno, INT4OID, -1, InvalidOid, 0);
	keyvar->vartype = exprType((Node *) ctetle->expr);
	colvar = (Var *) copyObject(ctetle->expr);
	join = makeNode(OpExpr);
	join->opno = LookupOperName(NULL, list_make1(makeString((char *) "=")),
								keyvar->vartype, keyvar->vartype,
								true, -1);
	if (!OidIsValid(join->opno))
		return NULL;
	join->opfuncid = get_opcode(join->opno);
	join->opresulttype = BOOLOID;
	join->opcollid = InvalidOid;
	join->inputcollid = InvalidOid;
	join->location = -1;
	join->args = list_make2(colvar, keyvar);
	extended->jointree->quals = make_and_qual(extended->jointree->quals,
											  (Node *) join);

	/* every column of the table joins the columns of the answer */
	foreach(lc, extended->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		fold->nctecols = Max(fold->nctecols, tle->resno);
	}
	{
		Relation	rel = table_open(fold->relid, AccessShareLock);
		TupleDesc	tupdesc = RelationGetDescr(rel);
		int			k;

		for (k = 0; k < tupdesc->natts; k++)
		{
			Form_pg_attribute attr = TupleDescAttr(tupdesc, k);

			if (attr->attisdropped)
				continue;
			colvar = makeVar(rti, attr->attnum, attr->atttypid,
							 attr->atttypmod, attr->attcollation, 0);
			ctetle = makeTargetEntry((Expr *) colvar,
									 ++fold->nctecols, NULL, false);
			extended->targetList = lappend(extended->targetList, ctetle);
		}
		table_close(rel, NoLock);
	}
	return extended;
}

/*
 * The level of the reader gives the table of the fold away: its place
 * in the from list goes, the condition of the join goes with it, and
 * the rest of the conditions name the columns of the set, which took
 * the columns of the table past the columns of its own
 */
static void
gp_bcast_fold_apply(GpBcastFold *fold)
{
	Query	   *level = fold->level;
	List	   *fromlist = NIL;
	List	   *quals;
	ListCell   *lc;

	foreach(lc, level->jointree->fromlist)
	{
		RangeTblRef *ref = lfirst(lc);

		if (IsA(ref, RangeTblRef) && ref->rtindex == fold->rte_rti)
			continue;
		fromlist = lappend(fromlist, ref);
	}
	level->jointree->fromlist = fromlist;
	{
		List	   *kept = NIL;
		ListCell   *lc2;

		quals = ((BoolExpr *) level->jointree->quals)->args;
		foreach(lc, quals)
		{
			Node	   *qual = lfirst(lc);

			/*
			 * The condition of the fold's join goes with the table, and
			 * the rest of the conditions keep naming the columns of the
			 * set, which took the columns of the table past its own
			 */
			if (qual != fold->joinqual)
				kept = lappend(kept, qual);
		}
		{
			GpBcastRemap map = {.fromrti = fold->rte_rti,.torti = fold->cte_rti,.shift = fold->ctecols };

			foreach(lc2, kept)
				gp_bcast_fold_remap_walker(lfirst(lc2), &map);
		}
		level->jointree->quals = list_length(kept) > 1 ?
			(Node *) makeBoolExpr(AND_EXPR, kept, -1) :
			(Node *) linitial(kept);
	}
}

/* The walk of the expressions of the having of a reader of the keep mode */
typedef struct GpBcastKeepCtx
{
	Query	   *query;
	const char *ctename;
	Oid			relid;
	const char *relname;
	bool	   *rewritten;
} GpBcastKeepCtx;

static Node *gp_bcast_qual_rewrite(Node *node, Query *query,
								   const char *ctename, Index set_rti,
								   AttrNumber set_attno, bool *rewritten,
								   Oid relid, const char *relname,
								   bool keep_sublinks);

static Node *
gp_bcast_keep_mutator(Node *node, void *context)
{
	GpBcastKeepCtx *ctx = context;

	if (node == NULL)
		return NULL;
	if (IsA(node, SubLink))
		return gp_bcast_qual_rewrite(node, ctx->query, ctx->ctename, 0, 1,
									 ctx->rewritten, ctx->relid,
									 ctx->relname, true);
	return expression_tree_mutator(node, gp_bcast_keep_mutator, context);
}

/*
 * The sublink that reads the CTE named, at one level of the query: the
 * walk rebuilds the condition of the level without it, and returns the
 * sublink's own comparison for the join against the materialization
 */
static Node *
gp_bcast_qual_rewrite(Node *node, Query *query, const char *ctename,
					  Index set_rti, AttrNumber set_attno, bool *rewritten,
					  Oid relid, const char *relname, bool keep_sublinks)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, SubLink))
	{
		SubLink   *sub = (SubLink *) node;
		Var		   *outer = NULL;
		Var		   *setvar;
		OpExpr	   *join;

		if (!IsA(sub->subselect, Query))
			return node;
		if (keep_sublinks)
		{
			/*
			 * The probe keeps the semi-join of its own: the set holds the
			 * keys of a group more than once, and a join against it would
			 * answer the rows of the reader once per key of the set.  The
			 * subselect reads the materialization behind its own select
			 */
			Query	   *sq = (Query *) sub->subselect;
			ListCell   *lr;

			if (IsA(sq->jointree, FromExpr))
				foreach(lr, sq->jointree->fromlist)
				{
					RangeTblEntry *rte;

					if (!IsA(lfirst(lr), RangeTblRef))
						continue;
					rte = rt_fetch(((RangeTblRef *) lfirst(lr))->rtindex,
								   sq->rtable);
					if (rte->rtekind != RTE_CTE || rte->ctename == NULL ||
						strcmp(rte->ctename, ctename) != 0)
						continue;
					rte->rtekind = RTE_RELATION;
					rte->relid = relid;
					rte->relkind = RELKIND_RELATION;
					rte->rellockmode = AccessShareLock;
					rte->ctename = NULL;
					rte->ctelevelsup = 0;
					rte->self_reference = false;
					addRTEPermissionInfo(&sq->rteperminfos,
										 rte)->requiredPerms = ACL_SELECT;
					LockRelationOid(relid, AccessShareLock);
					*rewritten = true;
			}
			return node;
		}
		{
			Query	   *sq = (Query *) sub->subselect;
			RangeTblEntry *rte = NULL;

			if (!IsA(sq->jointree, FromExpr) ||
				list_length(sq->jointree->fromlist) != 1 ||
				!IsA(linitial(sq->jointree->fromlist), RangeTblRef))
				return node;
			rte = rt_fetch(linitial_node(RangeTblRef,
										 sq->jointree->fromlist)->rtindex,
						   sq->rtable);
			if (rte->rtekind != RTE_CTE || rte->ctename == NULL ||
				strcmp(rte->ctename, ctename) != 0)
				return node;
			if (list_length(sq->targetList) != 1 ||
				!IsA(linitial_node(TargetEntry, sq->targetList)->expr, Var))
				return node;
			setvar = (Var *) linitial_node(TargetEntry,
										   sq->targetList)->expr;

			/*
			 * The parse of the IN holds the comparison of the query's
			 * column with the parameter of the sublink, and the column
			 * rides the arguments of that comparison
			 */
			if (IsA(sub->testexpr, OpExpr))
			{
				OpExpr	   *op = (OpExpr *) sub->testexpr;
				Node	   *a;
				Node	   *b;

				if (list_length(op->args) == 2)
				{
					a = linitial(op->args);
					b = lsecond(op->args);
					if (IsA(a, Var) && IsA(b, Param) &&
						((Param *) b)->paramkind == PARAM_SUBLINK)
						outer = (Var *) copyObject(a);
					else if (IsA(b, Var) && IsA(a, Param) &&
							 ((Param *) a)->paramkind == PARAM_SUBLINK)
						outer = (Var *) copyObject(b);
				}
			}
			else
				outer = (Var *) copyObject(sub->testexpr);
			if (!IsA(outer, Var))
				return node;
			join = makeNode(OpExpr);
			join->opno = LookupOperName(NULL, list_make1(makeString((char *) "=")),
										outer->vartype, setvar->vartype,
										true, -1);
			if (!OidIsValid(join->opno))
				return node;
			join->opfuncid = get_opcode(join->opno);
			join->opresulttype = BOOLOID;
			join->opcollid = InvalidOid;
			join->inputcollid = InvalidOid;
			join->location = -1;
			if (set_rti == 0)
			{
				RangeTblEntry *rep = makeNode(RangeTblEntry);
				RangeTblRef *ref;
				Relation	rel;
				TupleDesc	tupdesc;
				List	   *cols = NIL;
				int			k;

				rel = table_open(relid, AccessShareLock);
				tupdesc = RelationGetDescr(rel);
				for (k = 0; k < tupdesc->natts; k++)
				{
					Form_pg_attribute attr = TupleDescAttr(tupdesc, k);

					if (attr->attisdropped)
						continue;
					cols = lappend(cols,
								   makeString(pstrdup(NameStr(attr->attname))));
				}
				table_close(rel, NoLock);
				rep->rtekind = RTE_RELATION;
				rep->relid = relid;
				rep->relkind = RELKIND_RELATION;
				rep->rellockmode = AccessShareLock;
				rep->eref = makeAlias(relname, cols);
				rep->inh = false;
				rep->inFromCl = true;
				query->rtable = lappend(query->rtable, rep);
				addRTEPermissionInfo(&query->rteperminfos, rep)->requiredPerms =
					ACL_SELECT;
				set_rti = (Index) list_length(query->rtable);
				ref = makeNode(RangeTblRef);
				ref->rtindex = set_rti;
				query->jointree->fromlist = lappend(query->jointree->fromlist,
													ref);
				LockRelationOid(relid, AccessShareLock);
			}
			setvar = (Var *) copyObject(setvar);
			setvar->varno = set_rti;
			setvar->varnosyn = set_rti;
			join->args = list_make2(outer, setvar);
			*rewritten = true;
			return (Node *) join;
		}
	}
	if (IsA(node, BoolExpr))
	{
		BoolExpr   *and = (BoolExpr *) node;
		List	   *kept = NIL;
		ListCell   *lc;
		bool		any = false;

		if (and->boolop != AND_EXPR)
			return node;
		foreach(lc, and->args)
		{
			Node	   *arg = gp_bcast_qual_rewrite(lfirst(lc), query, ctename,
													set_rti, set_attno,
													rewritten, relid,
												relname, keep_sublinks);

			if (arg != NULL)
				kept = lappend(kept, arg);
			any = any || arg != lfirst(lc);
		}
		if (*rewritten)
		{
			if (kept == NIL)
				return NULL;
			if (list_length(kept) == 1)
				return linitial(kept);
			{
				BoolExpr   *newand = makeNode(BoolExpr);

				newand->boolop = AND_EXPR;
				newand->args = kept;
				newand->location = and->location;
				return (Node *) newand;
			}
		}
		return node;
	}
	if (keep_sublinks)
	{
		GpBcastKeepCtx ctx;

		ctx.query = query;
		ctx.ctename = ctename;
		ctx.relid = relid;
		ctx.relname = relname;
		ctx.rewritten = rewritten;
		return expression_tree_mutator(node, gp_bcast_keep_mutator, &ctx);
	}
	return node;
}

/*
 * The mutation of one level of the query: the sublinks that read the CTE
 * named become the conditions of a join against the replicated table,
 * whose entry the level's range table takes at the index of the CTE
 */
static void
gp_bcast_query_rewrite_mode(Query *query, const char *ctename, Oid relid,
							const char *relname, bool keep_sublinks)
{
	ListCell   *lc;
	Index		cte_rti = 0;

	/* the range table entry of the CTE becomes the replicated table */
	if (IsA(query->jointree, FromExpr))
	{
		foreach(lc, query->jointree->fromlist)
		{
			RangeTblEntry *rte;

			if (!IsA(lfirst(lc), RangeTblRef))
				continue;
			rte = rt_fetch(((RangeTblRef *) lfirst(lc))->rtindex,
						   query->rtable);
			if (rte->rtekind != RTE_CTE || rte->ctename == NULL ||
				strcmp(rte->ctename, ctename) != 0)
				continue;
			rte->rtekind = RTE_RELATION;
			rte->relid = relid;
			rte->relkind = RELKIND_RELATION;
			rte->rellockmode = AccessShareLock;
			rte->ctename = NULL;
			rte->ctelevelsup = 0;
			rte->self_reference = false;
			addRTEPermissionInfo(&query->rteperminfos, rte)->requiredPerms =
				ACL_SELECT;
			cte_rti = ((RangeTblRef *) lfirst(lc))->rtindex;
			LockRelationOid(relid, AccessShareLock);
		}
	}

	/*
	 * The condition of the level: the sublinks become the join conditions.
	 * The column of the materialization names the entry the CTE of this
	 * level took: the Var of the sublink names that entry, not a place of
	 * its own subselect
	 */
	if (IsA(query->jointree, FromExpr) && query->jointree->quals != NULL)
	{
		bool		rewritten = false;
		AttrNumber	set_attno = 1;
		Node	   *newquals = gp_bcast_qual_rewrite(query->jointree->quals,
													 query, ctename, cte_rti,
													 set_attno, &rewritten,
													 relid, relname,
													 keep_sublinks);

		query->jointree->quals = newquals;
	}

	/*
	 * The having of the level carries the deeper levels too: the threshold
	 * of best_ss_customer of query23 reads max_store_sales by its own
	 * select.  The readers of the other shapes ride no fragment of the
	 * having, and their walk stays out
	 */
	if (query->havingQual != NULL && keep_sublinks)
	{
		bool		rewritten = false;
		AttrNumber	set_attno = 1;

		query->havingQual = gp_bcast_qual_rewrite(query->havingQual, query,
												  ctename, 0, set_attno,
												  &rewritten, relid, relname,
												  keep_sublinks);
	}

	/* the subqueries of the level carry the deeper levels */
	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL)
			gp_bcast_query_rewrite_mode(rte->subquery, ctename, relid,
										relname, keep_sublinks);
	}

	/*
	 * The bodies of the CTEs of the level carry the deeper levels too:
	 * my_revenue of query54 reads my_customers by its own from list
	 */
	foreach(lc, query->cteList)
	{
		CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);

		if (cte->ctequery != NULL && IsA(cte->ctequery, Query) &&
			(Query *) cte->ctequery != query)
			gp_bcast_query_rewrite_mode((Query *) cte->ctequery, ctename,
										relid, relname, keep_sublinks);
	}
}

/*
 * The CTEs of the query whose bodies are set operations, read by the
 * sublinks of other subqueries: the sets are small, and the arms of the
 * query join them whole.  The set is materialized into a replicated
 * table, and the sublinks become the conditions of the join against it,
 * so every arm answers on the segment it reads
 */
/*
 * The tables of the replicas of past sessions live on: a session drops
 * the table of its own previous statement alone, and a session that
 * never plans again leaves its table behind.  The cleanup reads the
 * names of the replicas and the backends that live, and takes the
 * tables of the backends that left.  A role that does not read every
 * row of pg_stat_activity keeps the tables of the others, for their
 * death would be invisible to it.  The count of the tables taken comes
 * back
 */
static int	gp_bcast_cleanup_work(void);

PG_FUNCTION_INFO_V1(gp_bcast_cleanup);

Datum
gp_bcast_cleanup(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT32(gp_bcast_cleanup_work());
}

static int
gp_bcast_cleanup_work(void)
{
	List	   *pids = NIL;
	char	   *sql;
	ListCell   *lc;
	int			taken = 0;
	int			r;

	if (!superuser())
		return 0;
	SPI_connect();
	sql = "SELECT pid FROM pg_catalog.pg_stat_activity";
	if (SPI_execute(sql, true, 0) == SPI_OK_SELECT)
	{
		for (r = 0; r < (int) SPI_processed; r++)
		{
			char	   *v = SPI_getvalue(SPI_tuptable->vals[r],
										 SPI_tuptable->tupdesc, 1);
			char	   *end;

			if (v != NULL)
				pids = lappend_int(pids, (int) strtol(v, &end, 10));
		}
	}
	sql = "SELECT n.nspname, c.relname FROM pg_catalog.pg_class c "
		  "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
		  "WHERE c.relkind = 'r' AND c.relname ~ '^gp_(any|bcast)_[0-9]+'";
	if (SPI_execute(sql, true, 0) == SPI_OK_SELECT)
	{
		int			n = (int) SPI_processed;
		List	   *names = NIL;

		/*
		 * The names ride into a list of their own before the drops run,
		 * for the result of the read does not survive the next query
		 * of SPI
		 */
		for (r = 0; r < n; r++)
		{
			char	   *nsp = SPI_getvalue(SPI_tuptable->vals[r],
										   SPI_tuptable->tupdesc, 1);
			char	   *rel = SPI_getvalue(SPI_tuptable->vals[r],
										   SPI_tuptable->tupdesc, 2);

			if (nsp == NULL || rel == NULL)
				continue;
			names = lappend(names,
							psprintf("%s.%s",
									 quote_identifier(nsp),
									 quote_identifier(rel)));
		}
		foreach(lc, names)
		{
			const char *p;
			char	   *end;
			long		pid;
			bool		live = false;
			int			k;

			p = lfirst(lc);
			while (*p == '_' || *p == '.' ||
				   (*p >= 'a' && *p <= 'z'))
				p++;
			pid = strtol(p, &end, 10);
			if (end == p || pid <= 0)
				continue;
			for (k = 0; k < list_length(pids); k++)
				if (list_nth_int(pids, k) == (int) pid)
				{
					live = true;
					break;
			}
			if (live)
				continue;
			sql = psprintf("DROP TABLE IF EXISTS %s",
						   (char *) lfirst(lc));
			SPI_execute(sql, false, 0);
			taken++;
		}
	}
	SPI_finish();
	return taken;
}

/* Whether the body answers one aggregate the machinery answers whole */
static bool
gp_bcast_body_aggregate(Query *q)
{
	if (!IsA(q->jointree, FromExpr))
		return false;
	if (q->groupingSets != NIL || q->distinctClause != NIL ||
		q->hasWindowFuncs || q->hasTargetSRFs || q->rowMarks != NIL)
		return false;
	if (!q->hasAggs && q->groupClause == NIL)
		return false;
	/* the sublinks of the having ride the machinery's answer whole */
	if (q->hasSubLinks && !gp_slice_having_sublinks_only(q))
		return false;
	return true;
}

static void gp_bcast_query_rewrite_mode(Query *query, const char *ctename,
										Oid relid, const char *relname,
										bool keep_sublinks);

/*
 * The rows of the answer of one CTE reach the segments by the insert of
 * the replication, and the references of the query read the table.  The
 * body of an aggregate answers through the machinery whole, and the
 * sublinks of the readers keep the semi-join of their own against the
 * materialization
 */
static bool
gp_bcast_cte_materialize(Query *parse, CommonTableExpr *the_cte,
						 Query *body, bool aggregate)
{
	char	   *name;
	char	   *sql;
	GpBcastFold fold = {0};
	bool		has_fold = false;
	bool		any = false;
	StringInfoData ins;

	/*
	 * The fold of a reader: a table the reader joins the set with by
	 * the key of its own distribution, whose columns the rest of the
	 * reader's conditions name.  The columns of such a table would miss
	 * the shards they do not live on, and the body of the
	 * materialization takes the table in, the way the set answers whole
	 * on every segment
	 */
	if (gp_bcast_fold_find(parse, the_cte->ctename, &fold))
	{
		Query	   *extended = gp_bcast_body_extend(body, &fold);

		if (extended != NULL)
		{
			body = extended;
			has_fold = true;
		}
	}

	gp_bcast_busy = true;
	name = psprintf("gp_bcast_%d_%d", MyProcPid, gp_bcast_counter++);
	/*
	 * Phase A: the segments compute the rows of the set.  The machinery
	 * of the slices answers the body of the broadcast: every segment
	 * joins its own share of the tables (the moves see the tables of
	 * the query, committed), the duplicates of the shares gather here,
	 * and the dedup of the DISTINCT keeps the set whole.  The body with
	 * a union of plain single-table arms answers by the arms, whose
	 * joins slice on their own, and the rows of the arms dedup here
	 */
	{
		bool		distinct_saved = gp_bcast_distinct_ok;
		List	   *armqs = gp_bcast_arms_split(body);
		List	   *seen = NIL;
		int			r;
		ListCell   *lcq;

		/*
		 * A body that rides no arm of its own rides as the one arm, and
		 * its SQL reads the machinery of the CTE bodies: the segments
		 * answer the arms of the set operation, the set operation pairs
		 * them here, and the read of this session costs the small set
		 * alone
		 */

		gp_bcast_busy = false;
		gp_bcast_distinct_ok = true;

		SPI_connect();
		initStringInfo(&ins);
		appendStringInfo(&ins, "INSERT INTO %s SELECT * FROM (VALUES ",
						 quote_identifier(name));
		foreach(lcq, armqs != NIL ? armqs : list_make1(body))
		{
			Query	   *q = (Query *) lfirst(lcq);

			sql = pg_get_querydef(gp_slice_time_copy(q), false);
			if (armqs == NIL)
			{
				/*
				 * The body rides as the one arm: a set operation, or the
				 * join of a table with one.  The machinery of the bodies
				 * of the CTEs answers it whole: the segments answer the
				 * arms of the set, the set operation pairs them here,
				 * and the read of this session costs the small set
				 * alone, where the read of the body whole would gather
				 * every fact to this session and join it here
				 */
				if (aggregate)
				{
					/*
					 * The body of an aggregate reads the answers of the
					 * CTEs of the query by the names of its own having
					 * (the threshold of best reads max): the read of this
					 * session names the bodies of the list of the query
					 * in its own WITH, and the plan of the session
					 * answers them by the full copies of the tables this
					 * session holds
					 */
					StringInfoData deps;
					ListCell   *lcd;

					initStringInfo(&deps);
					foreach(lcd, parse->cteList)
					{
						CommonTableExpr *dcte = lfirst_node(CommonTableExpr,
															lcd);

						if (dcte == the_cte || dcte->ctequery == NULL ||
							!IsA(dcte->ctequery, Query))
							continue;
						appendStringInfo(&deps, "%s%s AS (%s)",
										 deps.len > 0 ? ", " : "",
										 quote_identifier(dcte->ctename),
										 pg_get_querydef(gp_slice_time_copy(
											 (Query *) dcte->ctequery),
											 false));
					}
					sql = psprintf("%s%s%s setbody AS MATERIALIZED (%s) "
								   "SELECT * FROM setbody",
								   deps.len > 0 ? "WITH " : "",
								   deps.data,
								   deps.len > 0 ? ", " : "",
								   sql);
				}
				else
					sql = psprintf("WITH setbody AS MATERIALIZED (%s) "
								   "SELECT * FROM setbody",
								   sql);
			}
			{
				/*
				 * The rows of the arm ride into the memory of this
				 * session, and a body of millions of them costs more
				 * than the join it spares: a body that answers more
				 * rows than the machines keep turns the machinery away
				 */
				int			fired;

				/*
				 * The rows of the arm come back bounded: the machine keeps
				 * sets of a hundred thousand rows, and an arm that answers
				 * more turns the machinery away before the rows of it
				 * reach this session, where the read of them would cost
				 * more than the join it spares
				 */
				if (armqs == NIL)
					gp_bcast_wrapped = true;

				/*
				 * The body of an aggregate rides the plain plans of this
				 * session: the answers of the aggregates of the machinery
				 * ride the reads of the peers behind the reads of this
				 * session, whose rows the segments gather twice, and the
				 * read of the body whole costs the gather of the facts
				 * once, and the rows of the answer stay true.  The wrap
				 * keeps the broadcast of the read off
				 */
				if (aggregate)
					gp_bcast_busy = true;
				fired = SPI_execute(sql, true, 100001);
				gp_bcast_busy = false;
				gp_bcast_wrapped = false;
				if (fired != SPI_OK_SELECT)
					goto bail;
				if ((int) SPI_processed > 100000)
					goto bail;
			}
			for (r = 0; r < (int) SPI_processed; r++)
			{
				StringInfoData row;
				int			c;
				char		   *rowstr;
				ListCell   *ls;
				bool		seen_it = false;

				initStringInfo(&row);
				appendStringInfoString(&row, "(");
				for (c = 1; c <= (int) SPI_tuptable->tupdesc->natts; c++)
				{
					char	   *v = SPI_getvalue(SPI_tuptable->vals[r],
										 SPI_tuptable->tupdesc, c);
					char	   *typ = format_type_with_typemod(
						TupleDescAttr(SPI_tuptable->tupdesc,
									  c - 1)->atttypid,
						TupleDescAttr(SPI_tuptable->tupdesc,
									  c - 1)->atttypmod);

					appendStringInfoString(&row, c > 1 ? ", " : "");
					if (v == NULL)
						appendStringInfo(&row, "NULL::%s", typ);
					else
						appendStringInfo(&row, "%s::%s",
										 quote_literal_cstr(v), typ);
				}
				appendStringInfoString(&row, ")");
				rowstr = row.data;

				/* the duplicates of the arms leave the set */
				foreach(ls, seen)
					if (strcmp(lfirst(ls), rowstr) == 0)
					{
						seen_it = true;
						break;
				}
				if (seen_it)
				{
					pfree(rowstr);
					continue;
				}
				seen = lappend(seen, rowstr);
				if (list_length(seen) > 100000)
				{
					pfree(rowstr);
					goto bail;
				}
				if (any)
					appendStringInfoString(&ins, ", ");
				any = true;
				appendStringInfoString(&ins, rowstr);
			}
		}
		appendStringInfoString(&ins, ") q");
		gp_bcast_distinct_ok = distinct_saved;
		gp_bcast_busy = true;
	}

	/*
	 * Phase B: the empty table takes the policy of the replication
	 * first, and the rows of the answer reach the segments by the insert
	 * of the replication.  The body rode the parentheses of a subquery
	 * in the emptiness, for the WHERE would land behind the last arm of
	 * a set operation alone
	 */
	/*
	 * The table of the replica lives in the schema the path of the
	 * session names first, and a session that names the schema of the
	 * catalog first grants no creation: the machinery of the query
	 * leaves such a query to the planner of the server
	 */
	{
		volatile bool errored = false;
		volatile bool ok = true;
		MemoryContext oldcxt = CurrentMemoryContext;
		char	   *msg = NULL;
		char	   *detail = NULL;

		/*
		 * The phase runs in a subtransaction of its own.  An error of it
		 * dies with the subtransaction, and the table of the replica with
		 * it: the statement keeps the plan of the coordinator.  An error
		 * caught bare would leave the snapshot of the failed statement on
		 * the stack of the session, and the statement would end on the
		 * assertion of the portal
		 */
		BeginInternalSubTransaction("gp broadcast");

		PG_TRY();
		{
			if (aggregate)
			{
				/*
				 * The shape of the answer rides the columns of the read
				 * of this session: the body of an aggregate names the
				 * answers of the CTEs of the query by the names of its
				 * own having, and the deparse of the body alone would
				 * name an answer this session holds no body of
				 */
				StringInfoData cols;
				TupleDesc	tupdesc = SPI_tuptable->tupdesc;
				int			c;

				initStringInfo(&cols);
				for (c = 0; c < tupdesc->natts; c++)
				{
					Form_pg_attribute attr = TupleDescAttr(tupdesc, c);

					appendStringInfo(&cols, "%s%s %s",
									 c > 0 ? ", " : "",
									 quote_identifier(NameStr(attr->attname)),
									 format_type_with_typemod(attr->atttypid,
															  attr->atttypmod));
				}
				sql = psprintf("CREATE TABLE %s (%s)", name, cols.data);
			}
			else
				sql = psprintf("CREATE TABLE %s AS SELECT * FROM (%s) q WHERE false",
							   name, pg_get_querydef(gp_slice_time_copy(body), false));
			if (SPI_execute(sql, false, 0) != SPI_OK_UTILITY)
				ok = false;
			sql = psprintf("SELECT gp.distribute('%s', NULL)", name);
			if (ok && SPI_execute(sql, false, 0) != SPI_OK_SELECT)
				ok = false;
			if (ok && any)
			{
				if (SPI_execute(ins.data, false, 0) != SPI_OK_INSERT)
				{
					pfree(ins.data);
					ok = false;
				}
			}
			sql = psprintf("SELECT count(*) FROM %s", quote_identifier(name));
			if (ok && (SPI_execute(sql, false, 0) != SPI_OK_SELECT ||
					   SPI_processed != 1))
				ok = false;
		}
		PG_CATCH();
		{
			ErrorData  *edata;

			/* The words of the error live past the subtransaction */
			MemoryContextSwitchTo(TopMemoryContext);
			edata = CopyErrorData();
			msg = pstrdup(edata->message);
			if (edata->detail != NULL)
				detail = pstrdup(edata->detail);
			FreeErrorData(edata);
			FlushErrorState();
			RollbackAndReleaseCurrentSubTransaction();
			errored = true;
		}
		PG_END_TRY();
		if (!errored)
			ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldcxt);

		/*
		 * The statement goes on with the plan of the coordinator, and the
		 * session learns what turned the machinery away: the words of the
		 * error tell whether a name was taken, a grant was missing, or a
		 * segment was away
		 */
		if (errored)
		{
			ereport(WARNING,
					errmsg("the CTE %s keeps the plan of the coordinator: its broadcast failed",
						   the_cte->ctename),
					errdetail("%s%s%s", msg,
							  detail != NULL ? ": " : "",
							  detail != NULL ? detail : ""));
			pfree(msg);
			if (detail != NULL)
				pfree(detail);
		}
		if (errored || !ok)
			goto bail;
	}

	{
		/*
		 * The join against the materialization runs on every segment: a
		 * set past this size costs the replication more than the
		 * semi-join it spares, and the query keeps the plans of the
		 * coordinator
		 */
		bool		isnull;
		int64		rows;

		rows = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
										   SPI_tuptable->tupdesc, 1,
										   &isnull));
		if (isnull || rows > 10000000)
			goto bail;
	}
	SPI_finish();
	gp_bcast_busy = false;


	/*
	 * The name outlives the statement: the memory context of the query
	 * dies with it, and the next statement of the session drops the
	 * table by the name
	 */
	{
		MemoryContext oldcontext = MemoryContextSwitchTo(TopMemoryContext);

		gp_bcast_stale = pstrdup(name);
		MemoryContextSwitchTo(oldcontext);
	}

	gp_bcast_query_rewrite_mode(parse, the_cte->ctename,
								DatumGetObjectId(DirectFunctionCall1(
									regclassin, CStringGetDatum(name))),
								name, aggregate);

	/*
	 * No reader of the CTE is left: the entry goes off the list, for a
	 * CTE no query reads plans no scan, and the machinery of the slices
	 * of the CTEs pairs the list of the CTEs with the scans of the plan
	 */
	if (has_fold)
		gp_bcast_fold_apply(&fold);
	if (!gp_bcast_cte_read_query(parse, the_cte->ctename))
	{
		ListCell   *lc2;

		foreach(lc2, parse->cteList)
		{
			CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc2);

			if (cte == the_cte)
			{
				parse->cteList = list_delete_cell(parse->cteList, lc2);
				break;
			}
		}
	}
	return true;

bail:
	SPI_finish();
	gp_bcast_busy = false;
	return false;
}

/*
 * The CTEs of the query the segments hold the answers of: one
 * materialization per CTE, the list in its order, for the body of a CTE
 * may read the answers of the CTEs before it
 */
void
gp_slice_cte_broadcast(Query *parse)
{
	bool		saved;
	char	   *sql;
	List	   *snapshot;
	ListCell   *lc;

	if (gp_bcast_busy || gp_bcast_wrapped)
		return;
	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		parse->cteList == NIL)
		return;

	/*
	 * The functions of the extension live in one database: a database
	 * they do not live in takes no materialization, and the tests of
	 * PostgreSQL keep their answers (the tables of a broadcast would
	 * move the numbers of the relations of their own)
	 */
	if (get_extension_oid("gp", true) == InvalidOid)
		return;

	/* the table of the previous statement goes */
	if (gp_bcast_stale != NULL)
	{
		saved = gp_bcast_busy;
		gp_bcast_busy = true;
		SPI_connect();
		sql = psprintf("DROP TABLE IF EXISTS %s", gp_bcast_stale);
		SPI_execute(sql, false, 0);
		SPI_finish();
		gp_bcast_busy = saved;
		pfree(gp_bcast_stale);
		gp_bcast_stale = NULL;
	}

	snapshot = list_copy(parse->cteList);
	foreach(lc, snapshot)
	{
		CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);
		Query	   *q;
		bool		aggregate;

		if (cte->cterecursive || cte->ctequery == NULL ||
			!IsA(cte->ctequery, Query))
			continue;
		q = (Query *) cte->ctequery;

		/*
		 * The body answers a small set: a set operation, or a join whose
		 * one derived table carries the set operation (the cross_items of
		 * query14 joins the item table with the intersection of the three
		 * joins of the facts).  The bodies of one aggregate answer the
		 * coordinator whole by its own full plans, and the reads of them
		 * cost the full joins of the coordinator: the materialization of
		 * such a body rides the line the answers of the machinery of the
		 * aggregates answer true for on every plan the platforms build
		 */
		aggregate = gp_bcast_body_aggregate(q) &&
			gp_slice_cte_body_setop(q) &&
			false;
		if (!gp_slice_cte_body_setop(q) && !aggregate &&
			!(q->distinctClause != NIL && !q->hasDistinctOn &&
			  q->groupClause == NIL && q->groupingSets == NIL &&
			  !q->hasAggs && IsA(q->jointree, FromExpr)))
			continue;
		if (q->hasWindowFuncs || (q->hasSubLinks && !aggregate) ||
			q->limitCount != NULL || q->limitOffset != NULL ||
			q->sortClause != NIL)
			continue;
		/*
		 * The references: the sublinks of the query read the set, or the
		 * from lists of its levels take the CTE as the partner of a join
		 */
		if (!gp_bcast_query_sublink_of(parse, cte->ctename) &&
			!gp_bcast_query_from_of(parse, cte->ctename))
			continue;
		(void) gp_bcast_cte_materialize(parse, cte, q, aggregate);
	}
}

/*
 * The bodies of the CTEs of the query the segments can answer, in the
 * order of the list of the CTEs: an aggregate or a join of a body is the
 * slice of the machinery of the aggregates and the joins, and a UNION
 * ALL of a body is the slices of its branches.  The outer query stays on
 * the coordinator above the scans of the CTEs.  A CTE the query reads
 * once the planner inlines, and the plan of an inlined body hides in the
 * plan of its reader, where no slice replaces it, so a body taken here
 * is marked to materialize, and its subplan stays its own.  NIL when no
 * body is answerable.
 */

/*
 * Whether the body of a CTE is a set operation, or the plain wrapper
 * over one derived table that is a set operation: the shapes the planner
 * inlines into the plan of a reader, and the arms the machinery of the
 * union-derived tables reads
 */
static bool
gp_slice_cte_body_setopish(Query *ctequery)
{
	RangeTblEntry *rte;

	if (ctequery->setOperations != NULL)
		return true;
	if (!IsA(ctequery->jointree, FromExpr) ||
		list_length(ctequery->jointree->fromlist) != 1 ||
		!IsA(linitial(ctequery->jointree->fromlist), RangeTblRef))
		return false;
	rte = rt_fetch(((RangeTblRef *) linitial(ctequery->jointree->fromlist))->rtindex,
				   ctequery->rtable);
	return rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
		rte->subquery->setOperations != NULL;
}

/*
 * The copy of the body of a CTE with the references to the set-operation
 * CTEs of the query above it swapped for the derived tables of their
 * bodies.  The planner inlines such a CTE the way it inlines any CTE the
 * query reads once, and the plan of the reader answers the union, while
 * the copy the detection reads still names the CTE, which no segment
 * holds.  The swap names the same rows by the SQL the segment replays:
 * the reference keeps its place in the range table, so the numbering of
 * the columns stands, and the machinery of the union-derived tables
 * reads the arms the way it reads the plan.  NULL when no reference took
 * the swap, and the body works as it is.
 */
static Query *
gp_slice_cte_body_inlined(Query *body, List *ctelist, List **consumed)
{
	Query	   *copy;
	ListCell   *lc;
	ListCell   *lc2;
	int			ctepos;
	bool		swapped = false;

	copy = gp_slice_query_copy(body);
	if (copy == NULL)
		return NULL;
	foreach(lc, copy->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		CommonTableExpr *cte;

		if (rte->rtekind != RTE_CTE || rte->ctelevelsup != 1 ||
			rte->self_reference || rte->ctename == NULL)
			continue;
		ctepos = -1;
		foreach(lc2, ctelist)
		{
			cte = lfirst_node(CommonTableExpr, lc2);

			if (strcmp(cte->ctename, rte->ctename) == 0)
			{
				ctepos = foreach_current_index(lc2);
				break;
			}
		}
		if (ctepos < 0)
			continue;
		if (cte->cterecursive || !gp_slice_cte_body_setopish(
				castNode(Query, cte->ctequery)))
			continue;

		/*
		 * The derived table answers the same rows the CTE answers, under
		 * the same alias and the same numbers of the columns
		 */
		rte->rtekind = RTE_SUBQUERY;
		rte->subquery = copyObject(castNode(Query, cte->ctequery));
		rte->ctename = NULL;
		rte->ctelevelsup = 0;
		swapped = true;
		if (!list_member_int(*consumed, ctepos))
			*consumed = lappend_int(*consumed, ctepos);
	}
	return swapped ? copy : NULL;
}

List *
gp_slice_cte_slices_query(Query *parse)
{
	List	   *slices = NIL;
	List	   *consumed = NIL;
	bool		any = false;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		parse->cteList == NIL)
		return NIL;
	foreach_node(CommonTableExpr, cte, parse->cteList)
	{
		GpCteSlice *slice = NULL;

		if (!cte->cterecursive)
		{
			Query	   *body = castNode(Query, cte->ctequery);

			if (body->setOperations != NULL)
			{
				bool		union_all = gp_slice_setop_all_union(body->setOperations);
				List	   *branches = gp_slice_union_branches_of(body, union_all,
												   NIL, 0);

				if (branches != NIL)
				{
					slice = palloc0(sizeof(GpCteSlice));
					slice->branches = branches;
					slice->union_all = union_all;
					slice->setop_query = body;

					/*
					 * The arms of a tree without a UNION ALL answer the
					 * distinct rows of their shares: every operation of
					 * such a tree pairs distinct rows
					 */
					if (!union_all &&
						!gp_slice_setop_any_union_all(body->setOperations))
						gp_slice_arm_distinct_pushdown(branches);
				}
			}
			else
			{
				Query	   *inner = gp_slice_cte_body_setop(body);

				if (inner != NULL &&
					!gp_slice_setop_any_union_all(inner->setOperations))
				{
					List	   *branches = gp_slice_union_branches_of(inner,
															   false, NIL, 0);

					if (branches != NIL)
					{
						gp_slice_arm_distinct_pushdown(branches);
						slice = palloc0(sizeof(GpCteSlice));
						slice->branches = branches;
						slice->setop_query = inner;
						slice->body_setop = true;
					}
				}
			}
			if (slice == NULL && body->setOperations == NULL)
			{
				List	   *mine = NIL;
				Query	   *probe = gp_slice_cte_body_inlined(body,
															   parse->cteList,
															   &mine);
				Query	   *cand;

				if (probe == NULL)
					probe = body;
				cand = gp_slice_agg_query(probe);
				if (cand == NULL)
					cand = gp_slice_join_query(probe);
				/*
				 * A body over base tables alone takes the slice: a body
				 * that reads a derived table or a CTE of its own plans
				 * with index variables the replacement leaves unresolved,
				 * and the explain of the query fails on them.  The body
				 * that reads a set-operation CTE takes the slice through
				 * the copy the swap above made: the planner inlines that
				 * CTE, and the machinery of the union-derived tables
				 * reads the arms
				 */
				if (cand != NULL)
				{
					ListCell   *lm;

					/* DEBUG: derived-body guard off */

					/*
					 * The CTEs the swap named plan into the SQL of the
					 * fragment: a mark to materialize them would keep
					 * their rows on the coordinator, where the CteScan
					 * of the reader stands in the way of the gathers
					 * the machinery of the join reads
					 */
					foreach(lm, mine)
						if (!list_member_int(consumed, lfirst_int(lm)))
							consumed = lappend_int(consumed, lfirst_int(lm));
					slice = palloc0(sizeof(GpCteSlice));
					slice->cand = cand;
				}
				else
				{
					Query	   *sub = gp_slice_cte_subagg_candidate(body);

					if (sub != NULL)
					{
						slice = palloc0(sizeof(GpCteSlice));
						slice->cand = gp_slice_query_copy(sub);
						slice->subagg = true;
					}
				}
			}
		}
		slices = lappend(slices, slice);
		any = any || slice != NULL;
	}

	/*
	 * One sliceable body of the query makes every CTE of it materialize:
	 * the planner inlines a CTE the query reads once, and the plan of an
	 * inlined body hides in the plan of its reader, where no slice
	 * replaces it and the scans of the CTEs miss one, which keeps every
	 * body of the query on the coordinator.  A CTE the swap of a taken
	 * candidate names stays unmarked: the planner inlines it into the
	 * plan of its reader, whose slice carries the SQL of the CTE, and a
	 * CteScan of the materialized rows would stand between the reader
	 * and the gathers the machinery reads
	 */
	if (any)
	{
		int			i = 0;

		foreach_node(CommonTableExpr, cte, parse->cteList)
		{
			/*
			 * The CTEs the query names no more ride no plan of their own:
			 * the rewrite of a broadcast has taken their readers, and a
			 * mark to materialize them would wait for a scan that never
			 * comes and break the numbers of the scans that do
			 */
			if (!list_member_int(consumed, i) &&
				gp_slice_cte_referenced(parse, cte->ctename))
				cte->ctematerialized = CTEMaterializeAlways;
			i++;
		}
	}

	return any ? slices : NIL;
}

/* The numbers of the subplans the CteScans of the plan read */
static void
gp_slice_cte_scan_ids(Plan *plan, List **ids)
{
	if (plan == NULL)
		return;
	if (IsA(plan, CteScan))
	{
		int			id = ((CteScan *) plan)->ctePlanId;

		if (!list_member_int(*ids, id))
			*ids = lappend_int(*ids, id);
	}
	gp_slice_cte_scan_ids(plan->lefttree, ids);
	gp_slice_cte_scan_ids(plan->righttree, ids);
	if (IsA(plan, SubqueryScan))
		gp_slice_cte_scan_ids(((SubqueryScan *) plan)->subplan, ids);
	if (IsA(plan, Append))
	{
		foreach_ptr(Plan, child, ((Append *) plan)->appendplans)
			gp_slice_cte_scan_ids(child, ids);
	}
	if (IsA(plan, MergeAppend))
	{
		foreach_ptr(Plan, child, ((MergeAppend *) plan)->mergeplans)
			gp_slice_cte_scan_ids(child, ids);
	}
}

static int
gp_slice_int_compare(const ListCell *a, const ListCell *b)
{
	return lfirst_int(a) - lfirst_int(b);
}

/*
 * Replace the plans of the bodies of the CTEs with their slices.  The
 * subplans of the CTEs stand in the list of the subplans in the order of
 * the list of the CTEs: the scans of the CTEs name their numbers, and
 * every CTE of the query must be read.  A CTE the swap of a taken
 * candidate named stays unmarked: the planner inlined it into the plan
 * of its reader, and no scan of it stands in the plan, so the scans pair
 * with the marked CTEs of the list alone
 */
bool
gp_slice_cte_slices_plan(Query *parse, List *slices, PlannedStmt *stmt)
{
	List	   *ids = NIL;
	List	   *marked = NIL;
	ListCell   *lc;
	ListCell   *lm;
	bool		replaced = false;
	int			i = 0;

	gp_slice_cte_scan_ids(stmt->planTree, &ids);
	foreach_ptr(Plan, sub, stmt->subplans)
		gp_slice_cte_scan_ids(sub, &ids);
	list_sort(ids, gp_slice_int_compare);
	foreach_node(CommonTableExpr, cte, parse->cteList)
	{
		i++;
		if (cte->ctematerialized == CTEMaterializeAlways)
			marked = lappend_int(marked, i);
	}
	if (list_length(ids) != list_length(marked))
		return false;

	i = 0;
	forboth(lc, ids, lm, marked)
	{
		GpCteSlice *slice = list_nth(slices, lfirst_int(lm) - 1);
		int			cteplanid = lfirst_int(lc);

		i = lfirst_int(lm);
		if (slice == NULL)
			continue;
		if (cteplanid <= 0 || cteplanid > list_length(stmt->subplans))
			return false;
		if (slice->cand != NULL && slice->subagg)
		{
			CommonTableExpr *cte = list_nth(parse->cteList, i - 1);

			replaced |= gp_slice_cte_subagg_apply(slice->cand, stmt,
												  cteplanid, cte->ctename);
		}
		else if (slice->cand != NULL)
			replaced |= gp_slice_cte_agg_apply(slice->cand, stmt, cteplanid);
		else
		{
			CommonTableExpr *cte = list_nth(parse->cteList, i - 1);
			Query	   *body = castNode(Query, cte->ctequery);
			Plan	   *subplan = list_nth(stmt->subplans, cteplanid - 1);

			if (slice->union_all)
				replaced |= gp_slice_union_branches_apply(slice->branches, stmt,
														  subplan,
														  list_length(parse->rtable),
														  list_length(body->rtable) + 1);
			else
			{
				Query	   *setops_query = slice->setop_query != NULL ?
					slice->setop_query : body;

				if (slice->body_setop)
				{
					Plan	   *plan = subplan;
					Plan	   *found;
					int			nfound = 0;
					int			pos = 0;
					int			base;

					while (plan != NULL && (IsA(plan, Sort) ||
											IsA(plan, Limit) ||
											IsA(plan, Result)))
						plan = plan->lefttree;
					found = gp_slice_plan_setop_find(plan, &nfound);

					/*
					 * The name of the columns of the arms: the place of
					 * the leaves of the set operation in the flat range
					 * table of the statement, proved by the blocks of
					 * the tables of the arms that stand behind them
					 */
					base = gp_slice_flat_setop_base(stmt, slice->setop_query,
													slice->branches);
					if (base < 0)
						base = list_length(parse->rtable) +
							list_length(body->rtable);

					/*
					 * The set operation of the derived table plans as the
					 * one SetOp of the subplan of the CTE: the arms stand
					 * in its inputs, and the join of the body reads the
					 * small answer the arms slice
					 */
					if (found != NULL && nfound == 1)
						replaced |= gp_slice_setop_tree_apply(body,
															  setops_query->setOperations,
															  &found, stmt,
															  slice->branches,
															  &pos,
															  base);
				}
				else
				{
					Plan	   *plan = subplan;
					int			pos = 0;

					while (plan != NULL && (IsA(plan, Sort) ||
											IsA(plan, Limit) ||
											IsA(plan, Result)))
						plan = plan->lefttree;
					if (plan != NULL && IsA(plan, SetOp))
						replaced |= gp_slice_setop_tree_apply(body,
															  setops_query->setOperations,
															  &plan, stmt,
															  slice->branches, &pos,
															  list_length(parse->rtable));
				}
			}
		}
	}
	return replaced;
}

/* Collect whether the tree mixes replicated and hashed leaves */
static void
gp_slice_union_mixed(Query *parse, Node *node, bool *saw_replicated,
					 bool *saw_hashed)
{
	SetOperationStmt *setop;
	RangeTblEntry *rte;
	GpPolicy	policy;

	if (IsA(node, RangeTblRef))
	{
		rte = rt_fetch(((RangeTblRef *) node)->rtindex, parse->rtable);
		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL)
			return;
		rte = rt_fetch(linitial_node(RangeTblRef,
									 rte->subquery->jointree->fromlist)->rtindex,
						 rte->subquery->rtable);
		if (!gp_policy_get(rte->relid, &policy))
			return;
		if (policy.replicated)
			*saw_replicated = true;
		else
			*saw_hashed = true;
		return;
	}
	if (!IsA(node, SetOperationStmt))
		return;
	setop = (SetOperationStmt *) node;
	gp_slice_union_mixed(parse, setop->larg, saw_replicated, saw_hashed);
	gp_slice_union_mixed(parse, setop->rarg, saw_replicated, saw_hashed);
}

/* Replace a compatible Append by one scan of its whole UNION ALL */
bool
gp_slice_union_plan(Query *original, PlannedStmt *stmt)
{
	Plan	   *parent = NULL;
	Plan	   *plan = stmt->planTree;
	bool		sort_above = false;
	bool		distinct = !((SetOperationStmt *) original->setOperations)->all;
	GpLocus	locus;
	CustomScan *cscan;

	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit) ||
							IsA(plan, Result) || IsA(plan, Gather) ||
							(distinct && (IsA(plan, Unique) || IsA(plan, Agg)))))
	{
		if (IsA(plan, Sort))
			sort_above = true;
		/* A parallel Gather is not kept above a distributed union */
		if (!IsA(plan, Gather))
			parent = plan;
		plan = plan->lefttree;
	}
	if (IsA(plan, SetOp))
	{
		SetOp	   *setop = (SetOp *) plan;
		Plan	   *replacement;

		/* HashSetOp has two inputs, not an Append: replace the whole node */
		locus = gp_locus_plan(plan, stmt->rtable, stmt->subplans);
		if (locus.kind == GP_LOCUS_COORDINATOR)
			return false;

		/*
		 * A sorted SetOp hands the order of its answer up, and the sort
		 * of the query may ride on it with no sort of its own: the
		 * replacement keeps the order with a sort of its own
		 */
		cscan = gp_slice_make(plan, original,
							  locus.kind == GP_LOCUS_ONE_SEGMENT, false,
							  original->sortClause);
		replacement = &cscan->scan.plan;
		if (setop->strategy == SETOP_SORTED &&
			original->sortClause != NIL && !sort_above)
		{
			Sort	   *sort = makeNode(Sort);

			/*
			 * The target list of the sort is the descriptor of the slice:
			 * the positions of the answers of the segments are the same,
			 * and EXPLAIN deparses the keys against the range table of
			 * the statement
			 */
			sort->plan.targetlist = copyObject(cscan->custom_scan_tlist);
			sort->plan.lefttree = replacement;
			sort->numCols = setop->numCols;
			sort->sortColIdx = setop->cmpColIdx;
			sort->sortOperators = setop->cmpOperators;
			sort->collations = setop->cmpCollations;
			sort->nullsFirst = setop->cmpNullsFirst;
			replacement = (Plan *) sort;
		}
		if (parent == NULL)
			stmt->planTree = replacement;
		else
			parent->lefttree = replacement;
		stmt->parallelModeNeeded = false;
		return true;
	}
	if (plan == NULL || !IsA(plan, Append))
		return false;
	if (original->sortClause != NIL && !sort_above)
		return false;

	locus = gp_locus_plan(plan, stmt->rtable, stmt->subplans);
	if (locus.kind == GP_LOCUS_COORDINATOR && !distinct)
	{
		bool		saw_replicated = false;
		bool		saw_hashed = false;

		/* Different hash maps have no common locus, but no duplicates either */
		gp_slice_union_mixed(original, original->setOperations,
							 &saw_replicated, &saw_hashed);
		if (saw_replicated && saw_hashed)
			return false;
	}
	if (locus.kind == GP_LOCUS_COORDINATOR && distinct)
		/* DISTINCT needs one hashed place for every equal output row */
		return false;
	if (list_length(plan->targetlist) != list_length(original->targetList))
		return false;
	cscan = gp_slice_make(plan, original,
						  locus.kind == GP_LOCUS_ONE_SEGMENT, false,
						  original->sortClause);
	if (parent == NULL)
		stmt->planTree = &cscan->scan.plan;
	else
		parent->lefttree = &cscan->scan.plan;
	/* No PostgreSQL parallel workers remain above the distributed union */
	stmt->parallelModeNeeded = false;
	return true;
}

/*
 * The literal value of a limit or an offset expression, or 0 with *ok false
 * when the expression is not a literal: a Const of int8 or int4, or the
 * parser's int8(int4) coercion call over such a Const (the shape
 * transformLimitOffset builds for an untyped literal)
 */
static int64
gp_limit_value(const Node *node, bool *ok)
{
	const Const *c = NULL;

	*ok = false;
	if (node != NULL && IsA(node, Const))
		c = (const Const *) node;
	else if (node != NULL && IsA(node, FuncExpr))
	{
		const FuncExpr *func = (const FuncExpr *) node;

		if (func->funcformat == COERCE_IMPLICIT_CAST &&
			func->funcresulttype == INT8OID &&
			list_length(func->args) == 1 &&
			IsA(linitial(func->args), Const))
			c = (const Const *) linitial(func->args);
	}
	if (c == NULL || c->constisnull ||
		(c->consttype != INT8OID && c->consttype != INT4OID))
		return 0;
	*ok = true;
	return c->consttype == INT8OID ?
		DatumGetInt64(c->constvalue) :
		(int64) DatumGetInt32(c->constvalue);
}

/*
 * A scan that runs a query on the segments: its target list is that of the
 * plan it replaces, and its SQL is the query without its sort; a literal
 * limit of the query rides along
 */
/*
 * The ownership of the rows of a hash table, as the text of a
 * condition the query the slice replays carries: the map of the group
 * rides in the query as an array, and a row answers when the map names
 * the segment that runs it.  NULL for a query the condition does not
 * fit -- a level that scans one hash table plain, with no grouping and
 * no distinct of its own
 */
static bool gp_slice_motion_marked(Node *node, Index rti);
static bool gp_slice_has_distinct_aggs(Query *parse);
static bool gp_slice_has_exists_sublink(Query *parse);
static bool gp_slice_rtable_whole(Query *parse);
static bool gp_partial_splittable(Aggref *aggref);

static char *
gp_slice_own_sql(Query *remote)
{
	RangeTblEntry *rte;

	GpPolicy	policy;
	Relation	rel;
	TupleDesc	tupdesc;
	StringInfoData map;
	StringInfoData keys;
	int			i;

	if (remote->jointree == NULL || !IsA(remote->jointree, FromExpr) ||
		list_length(remote->jointree->fromlist) != 1 ||
		!IsA(linitial(remote->jointree->fromlist), RangeTblRef) ||
		remote->groupClause != NIL || remote->havingQual != NULL ||
		remote->hasWindowFuncs || remote->distinctClause != NIL ||
		remote->hasTargetSRFs || remote->setOperations != NULL)
		return NULL;
	rte = rt_fetch(linitial_node(RangeTblRef,
								 remote->jointree->fromlist)->rtindex,
				   remote->rtable);
	if (gp_read_unowned ||
		rte->rtekind != RTE_RELATION ||
		!gp_policy_get(rte->relid, &policy) || policy.replicated ||
		policy.kind != GP_POLICY_HASH || policy.nbuckets <= 0 ||
		policy.map == NULL || policy.keys == NULL)
		return NULL;

	/*
	 * A table with the marker of a motion reads the rows of the pull,
	 * and the ownership of its own key is no condition of them
	 */
	if (gp_slice_motion_marked(remote->jointree->quals,
							   linitial_node(RangeTblRef,
											 remote->jointree->fromlist)->rtindex))
		return NULL;

	rel = table_open(rte->relid, AccessShareLock);
	tupdesc = RelationGetDescr(rel);
	initStringInfo(&map);
	for (i = 0; i < policy.nbuckets; i++)
		appendStringInfo(&map, "%s%d", i > 0 ? "," : "", policy.map[i]);
	initStringInfo(&keys);
	for (i = 0; i < policy.nkeys; i++)
		appendStringInfo(&keys, "%s%s", i > 0 ? ", " : "",
						 quote_identifier(NameStr(
							 TupleDescAttr(tupdesc,
										   policy.keys[i] - 1)->attname)));
	table_close(rel, AccessShareLock);
	return psprintf("gp.row_owned(%d, ARRAY[%s]%s%s)",
					policy.nbuckets, map.data,
					keys.len > 0 ? ", " : "", keys.data);
}

static CustomScan *
gp_slice_make(Plan *src, Query *original, bool replicated, bool motion,
			  List *sortClause)
{
	Query	   *remote = copyObject(original);
	CustomScan *cscan = makeNode(CustomScan);
	List	   *srctlist = src->targetlist;
	List	   *origtlist = original->targetList;
	List	   *tlist = NIL;
	ListCell   *lc;
	int			pos = 0;
	char	   *limits = NULL;
	char	   *own = NULL;
	char	   *ownjoin = "";


	/*
	 * A junk column is a grouping or a sort key that is not selected.  With
	 * no ORDER BY it is not needed by anything above, so it is dropped from
	 * both lists.  With an ORDER BY it is needed by the sort, so it goes to
	 * the segments as a column of its own.
	 */
	if (sortClause == NIL)
	{
		List	   *srcnonjunk = NIL;
		List	   *orignojunk = NIL;

		foreach(lc, srctlist)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);

			if (!tle->resjunk)
				srcnonjunk = lappend(srcnonjunk, tle);
		}
		foreach(lc, origtlist)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);

			if (!tle->resjunk)
				orignojunk = lappend(orignojunk, tle);
		}
		srctlist = srcnonjunk;
		origtlist = orignojunk;
	}
	if (sortClause != NIL)
	{
		foreach(lc, remote->targetList)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);

			tle->resjunk = false;
		}
	}
	remote->sortClause = NIL;
	remote->limitCount = NULL;
	remote->limitOffset = NULL;

	/*
	 * A literal LIMIT of the query rides to the slice: every dispatched
	 * session streams the top rows of its own share of the join, and the
	 * coordinator's limit cuts the union, instead of decoding the whole
	 * product of the join into the store first.  The limit of the plan
	 * stays above the slice, so the union is cut again on the coordinator:
	 * without an ORDER BY any rows satisfy the limit, so the earlier cut
	 * stays correct; with one the sort stays above and the per-segment cut
	 * would break it, so the limit rides only for a query without a sort.
	 * A compound query needs its limit inside the arms, not after the last
	 * one, so it keeps the limit above as well.  The offset adds to the
	 * count: the coordinator cuts the offset off the union after the limit.
	 */
	if (sortClause == NIL && original->setOperations == NULL)
	{
		bool		limit_ok = false;
		bool		offset_ok = false;
		int64		count = gp_limit_value(original->limitCount, &limit_ok);
		int64		offset = gp_limit_value(original->limitOffset, &offset_ok);

		/* A negative limit is no limit, a negative offset skips nothing */
		if (limit_ok && count > 0 && (!original->limitOffset ||
									  (offset_ok && offset >= 0)) &&
			offset <= PG_INT64_MAX - count)
			limits = psprintf(" LIMIT %lld",
							  (long long) (offset + count));
	}

	foreach(lc, srctlist)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		TargetEntry *out;
		Var		   *var;

		pos++;
		var = makeVar(INDEX_VAR, pos,
					  exprType((Node *) tle->expr),
					  exprTypmod((Node *) tle->expr),
					  exprCollation((Node *) tle->expr), 0);
		out = makeTargetEntry((Expr *) var, tle->resno,
							  tle->resname ? pstrdup(tle->resname) : NULL,
							  false);
		out->ressortgroupref = tle->ressortgroupref;
		tlist = lappend(tlist, out);
	}

	cscan->scan.plan.targetlist = tlist;
	cscan->scan.plan.qual = NIL;
	cscan->scan.scanrelid = 0;
	cscan->scan.plan.startup_cost = src->startup_cost;
	cscan->scan.plan.total_cost = src->total_cost;
	cscan->scan.plan.plan_rows = src->plan_rows;
	cscan->scan.plan.plan_width = src->plan_width;
	own = gp_slice_own_sql(remote);
	if (own != NULL)
		ownjoin = remote->jointree->quals != NULL ? " AND " : " WHERE ";
	cscan->custom_scan_tlist = copyObject(origtlist);
	cscan->custom_private = list_make4(makeString(psprintf("%s%s%s%s",
														   pg_get_querydef(gp_slice_time_copy(remote), false),
														   ownjoin,
														   own != NULL ? own : "",
														   limits ? limits : "")),
									   makeBoolean(replicated),
									   makeBoolean(motion),
									   makeBoolean(gp_slice_autonomous(remote)));
	if (gp_slice_deep_load)
	{
		/* The load of this fragment replays the plan of the fragment the
		 * coordinator makes at the start of the execution, not the query
		 * the planner of the segment would plan by the default estimates */
		cscan->custom_private = lappend(cscan->custom_private,
										makeInteger(0));
		cscan->custom_private = lappend(cscan->custom_private,
										makeBoolean(true));
	}
	cscan->methods = &gp_slice_plan_methods;
	return cscan;
}

typedef struct GpJoinTable
{
	Index		rti;
	Query	   *query;			/* query level that owns rti */
	int			depth;			/* nesting level of that query */
	GpPolicy	policy;
	bool		synthetic;		/* a UNION ALL of scans, the policy is set */
} GpJoinTable;

/*
 * The scan of the partner as the fragment of the peers: every peer
 * answers the rows of its own shard, and the pull of the asking segment
 * reads the partner whole.  The entry of the table becomes the function
 * whose columns are the columns of the relation
 */
static void
gp_slice_cteprobe_pull_table(GpJoinTable *table)
{
	RangeTblEntry *rte = rt_fetch(table->rti, table->query->rtable);
	Relation	rel;
	TupleDesc	tupdesc;
	FuncExpr   *func;
	Oid			peer_query_oid;
	char	   *ns;
	char	   *marker;
	char	   *planned;
	List	   *names = NIL;
	List	   *types = NIL;
	List	   *typmods = NIL;
	List	   *colls = NIL;
	int			k;

	rel = table_open(rte->relid, AccessShareLock);
	tupdesc = RelationGetDescr(rel);
	ns = get_namespace_name(RelationGetNamespace(rel));
	marker = psprintf("SELECT * FROM %s.%s", quote_identifier(ns),
					  quote_identifier(RelationGetRelationName(rel)));
	planned = gp_fragment_plan(marker);
	peer_query_oid = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
										  CStringGetDatum("gp.peer_query(text,integer)")));
	func = makeNode(FuncExpr);
	func->funcid = peer_query_oid;
	func->funcresulttype = RECORDOID;
	func->funcretset = true;
	func->funccollid = InvalidOid;
	func->inputcollid = InvalidOid;
	func->location = -1;
	func->args = list_make2(makeConst(TEXTOID, -1, InvalidOid, -1,
									  PointerGetDatum(cstring_to_text(planned)),
									  false, false),
							makeConst(INT4OID, -1, InvalidOid, 4,
									  Int32GetDatum(100000), false, true));
	for (k = 0; k < tupdesc->natts; k++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, k);

		if (attr->attisdropped)
			continue;
		names = lappend(names, makeString(pstrdup(NameStr(attr->attname))));
		types = lappend_oid(types, attr->atttypid);
		typmods = lappend_int(typmods, attr->atttypmod);
		colls = lappend_oid(colls, attr->attcollation);
	}
	{
		RangeTblFunction *rtf = makeNode(RangeTblFunction);

		rtf->funcexpr = (Node *) func;
		rtf->funccolcount = list_length(names);
		rtf->funccolnames = names;
		rtf->funccoltypes = types;
		rtf->funccoltypmods = typmods;
		rtf->funccolcollations = colls;
		rte->functions = list_make1(rtf);
	}
	table_close(rel, AccessShareLock);
	rte->rtekind = RTE_FUNCTION;
	rte->relid = InvalidOid;
	rte->relkind = 0;
	rte->rellockmode = 0;
	rte->inh = false;
}

/*
 * The hash partners of the body the segments do not hold whole by the
 * pairing of their keys ride the pulls of the peers.  The first hash
 * table of every level of the FROM stays local, its partners of the same
 * level whose whole keys the join pairs stay local too, and the rest of
 * the hash tables of the level ride the pulls: the join of the fragment
 * pairs the local rows with the partner whole, and the partial aggregate
 * of the body counts every row of the answer
 */
static void
gp_slice_cteprobe_pulls(Query *raw)
{
	List	   *tables = NIL;
	List	   *conds = NIL;
	List	   *anchors = NIL;
	ListCell   *lc;
	ListCell   *la;

	if (!gp_slice_join_from(raw, &tables, &conds) ||
		!gp_slice_join_sublinks(raw, &tables, &conds) ||
		!gp_slice_join_load_policies(raw, tables))
		return;
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);
		GpJoinTable *anchor = NULL;
		bool		paired = true;
		int			i;

		if (table->policy.replicated || table->policy.nbuckets <= 0 ||
			gp_policy_has_coordinator(&table->policy))
			continue;
		foreach(la, anchors)
		{
			GpJoinTable *a = lfirst(la);

			if (a->query == table->query && a->depth == table->depth)
			{
				anchor = a;
				break;
			}
		}
		if (anchor == NULL)
		{
			anchors = lappend(anchors, table);
			continue;
		}
		for (i = 0; i < table->policy.nkeys && paired; i++)
			if (!gp_slice_join_pair_list(conds, table, anchor,
										 table->policy.keys[i],
										 anchor->policy.keys[i]))
				paired = false;
		if (paired)
			continue;
		gp_slice_cteprobe_pull_table(table);
	}
}


/*
 * Whether the condition equates the two given columns of the two tables,
 * at the top of an AND or below it, with each Var at its own query level
 */
static bool
gp_slice_join_var_owned(Var *var, Query *condquery, int cond_depth,
						List *ancestors, GpJoinTable *table, AttrNumber key)
{
	if (var->varno != table->rti || var->varattno != key)
		return false;
	if (var->varlevelsup == 0)
		return table->query == condquery;
	if (table->query == condquery ||
		var->varlevelsup != cond_depth - table->depth ||
		var->varlevelsup > list_length(ancestors))
		return false;
	return list_nth(ancestors, cond_depth - var->varlevelsup) == table->query;
}

/* Whether any of the join conditions equates the two columns */

static bool
gp_slice_join_pair(Node *qual, Query *condquery, int cond_depth,
				   List *ancestors, GpJoinTable *table1, GpJoinTable *table2,
				   AttrNumber k1, AttrNumber k2)
{
	OpExpr	   *op;
	Var		   *var1;
	Var		   *var2;

	if (qual == NULL)
		return false;
	if (IsA(qual, BoolExpr) && ((BoolExpr *) qual)->boolop == AND_EXPR)
	{
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) qual)->args)
		{
			if (gp_slice_join_pair(lfirst(lc), condquery, cond_depth, ancestors,
								   table1, table2, k1, k2))
				return true;
		}
		return false;
	}
	if (!IsA(qual, OpExpr))
		return false;
	op = (OpExpr *) qual;
	if (list_length(op->args) != 2 ||
		get_opname(op->opno) == NULL ||
		strcmp(get_opname(op->opno), "=") != 0)
		return false;
	if (!IsA(linitial(op->args), Var) || !IsA(lsecond(op->args), Var))
		return false;
	var1 = (Var *) linitial(op->args);
	var2 = (Var *) lsecond(op->args);

	return (gp_slice_join_var_owned(var1, condquery, cond_depth, ancestors, table1, k1) &&
			gp_slice_join_var_owned(var2, condquery, cond_depth, ancestors, table2, k2)) ||
		(gp_slice_join_var_owned(var2, condquery, cond_depth, ancestors, table1, k1) &&
		 gp_slice_join_var_owned(var1, condquery, cond_depth, ancestors, table2, k2));
}

/* A join condition and the query level that owns its RT indexes */
typedef struct GpJoinCond
{
	Query	   *query;
	Node	   *qual;
	int			depth;
	List	   *ancestors;		/* query levels above this condition */
} GpJoinCond;

/* Whether any of the join conditions equates the two columns */
static bool
gp_slice_join_pair_list(List *conds, GpJoinTable *table1,
						GpJoinTable *table2, AttrNumber k1, AttrNumber k2)
{
	ListCell   *lc;

	foreach(lc, conds)
	{
		GpJoinCond *cond = lfirst(lc);

		/* Do not confuse equal RT indexes of unrelated query levels */
		if (cond->query != table1->query && cond->query != table2->query)
			continue;
		if (gp_slice_join_pair(cond->qual, cond->query, cond->depth,
							   cond->ancestors, table1, table2, k1, k2))
			return true;
	}
	return false;
}

/*
 * The column of the moving table that a condition equates with the given
 * key column of the staying one, at the top of an AND or below it, with
 * each Var at its own query level; zero when no condition pairs them
 */
static AttrNumber
gp_slice_join_pair_column(Node *qual, Query *condquery, int cond_depth,
						  List *ancestors, GpJoinTable *stay,
						  GpJoinTable *move, AttrNumber key)
{
	OpExpr	   *op;
	Var		   *var1;
	Var		   *var2;

	if (qual == NULL)
		return InvalidAttrNumber;
	if (IsA(qual, BoolExpr) && ((BoolExpr *) qual)->boolop == AND_EXPR)
	{
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) qual)->args)
		{
			AttrNumber	attno = gp_slice_join_pair_column(lfirst(lc),
														  condquery, cond_depth,
														  ancestors, stay, move,
														  key);

			if (attno != InvalidAttrNumber)
				return attno;
		}
		return InvalidAttrNumber;
	}
	if (!IsA(qual, OpExpr))
		return InvalidAttrNumber;
	op = (OpExpr *) qual;
	if (list_length(op->args) != 2 ||
		get_opname(op->opno) == NULL ||
		strcmp(get_opname(op->opno), "=") != 0)
		return InvalidAttrNumber;
	if (!IsA(linitial(op->args), Var) || !IsA(lsecond(op->args), Var))
		return InvalidAttrNumber;
	var1 = (Var *) linitial(op->args);
	var2 = (Var *) lsecond(op->args);

	if (var2->varattno > 0 &&
		gp_slice_join_var_owned(var1, condquery, cond_depth, ancestors,
								stay, key) &&
		gp_slice_join_var_owned(var2, condquery, cond_depth, ancestors,
								move, var2->varattno))
		return var2->varattno;
	if (var1->varattno > 0 &&
		gp_slice_join_var_owned(var2, condquery, cond_depth, ancestors,
								stay, key) &&
		gp_slice_join_var_owned(var1, condquery, cond_depth, ancestors,
								move, var1->varattno))
		return var1->varattno;
	return InvalidAttrNumber;
}

/* The column of the moving table paired with the key column, over every
 * condition */
static AttrNumber
gp_slice_join_pair_column_list(List *conds, GpJoinTable *stay,
							   GpJoinTable *move, AttrNumber key)
{
	ListCell   *lc;

	foreach(lc, conds)
	{
		GpJoinCond *cond = lfirst(lc);
		AttrNumber	attno;

		/* Do not confuse equal RT indexes of unrelated query levels */
		if (cond->query != stay->query && cond->query != move->query)
			continue;
		attno = gp_slice_join_pair_column(cond->qual, cond->query, cond->depth,
										  cond->ancestors, stay, move, key);
		if (attno != InvalidAttrNumber)
			return attno;
	}
	return InvalidAttrNumber;
}

static bool gp_slice_join_from_depth(Query *parse, int depth, List *ancestors,
									 List **tables, List **conds);

/*
 * A UNION ALL of scans of colocated tables is a table of the join: its
 * rows sit by the key of the leaves, and the key is the column of the
 * answer the leaves project it to.  The table of the join is synthetic:
 * its policy is the policy of the leaves with the keys of the answer
 */
static bool
gp_slice_join_union_derived(Query *query, Index rti, Query *union_query,
							int depth, List **tables)
{
	List	   *rtis = NIL;
	ListCell   *lc;
	GpPolicy	policy;
	bool		have_policy = false;
	AttrNumber *keyattnos = NULL;
	GpJoinTable *table;

	if (!gp_slice_union_all_tree(union_query, union_query->setOperations, &rtis))
		return false;
	foreach(lc, rtis)
	{
		RangeTblEntry *leaf_rte = rt_fetch(lfirst_int(lc), union_query->rtable);
		Query	   *leaf = leaf_rte->subquery;
		RangeTblRef *ref;
		RangeTblEntry *scan;
		GpPolicy	leaf_policy;
		bool		first = !have_policy;

		/* The leaf is a scan of one table, the key among its columns */
		if (leaf->setOperations != NULL || leaf->hasAggs ||
			leaf->hasWindowFuncs || leaf->hasSubLinks ||
			!IsA(leaf->jointree, FromExpr) ||
			list_length(leaf->jointree->fromlist) != 1 ||
			!IsA(linitial(leaf->jointree->fromlist), RangeTblRef))
			return false;
		ref = linitial_node(RangeTblRef, leaf->jointree->fromlist);
		scan = rt_fetch(ref->rtindex, leaf->rtable);
		if (scan->rtekind != RTE_RELATION ||
			!gp_policy_get(scan->relid, &leaf_policy) || leaf_policy.replicated)
			return false;
		if (!have_policy)
		{
			policy = leaf_policy;
			keyattnos = palloc0_array(AttrNumber, policy.nkeys);
			have_policy = true;
		}
		else if (leaf_policy.colocation_id != policy.colocation_id ||
				 leaf_policy.nkeys != policy.nkeys)
			return false;
		/*
		 * The key of the leaf may be a column of the answer, the same in
		 * every leaf: the rows of the union sit by the key whether the
		 * answer shows it or not, and a join of the union by the key is
		 * colocated only where the answer shows it
		 */
		for (int k = 0; k < policy.nkeys; k++)
		{
			AttrNumber	out = 0;
			ListCell   *lt;

			foreach(lt, leaf->targetList)
			{
				TargetEntry *tle = lfirst_node(TargetEntry, lt);
				Var		   *var;

				if (tle->resjunk || !IsA(tle->expr, Var))
					continue;
				var = (Var *) tle->expr;
				if (var->varno == ref->rtindex &&
					var->varattno == leaf_policy.keys[k])
				{
					out = tle->resno;
					break;
				}
			}
			if (first)
				keyattnos[k] = out;
			else if (keyattnos[k] != out)
				return false;
		}
	}
	if (!have_policy)
		return false;

	table = palloc0(sizeof(GpJoinTable));
	table->rti = rti;
	table->query = query;
	table->depth = depth;
	table->policy = policy;
	table->policy.keys = keyattnos;
	table->synthetic = true;
	*tables = lappend(*tables, table);
	return true;
}

/*
 * Collect the base tables of a join tree and all its join conditions;
 * false when a leaf is not a base table or a join type is not supported
 */
static bool
gp_slice_join_collect(Node *node, Query *query, int depth, List *ancestors,
					  List **tables, List **conds)
{
	JoinExpr   *join;

	/*
	 * The planner pulls a subquery of the fromlist up into the query in
	 * place: its FromExpr stands where the reference to it stood, and
	 * the tables of the level join the tables of the query
	 */
	if (IsA(node, FromExpr))
	{
		FromExpr   *from = (FromExpr *) node;
		ListCell   *lf;

		foreach(lf, from->fromlist)
		{
			if (!gp_slice_join_collect(lfirst(lf), query, depth, ancestors,
									   tables, conds))
				return false;
		}
		if (from->quals != NULL)
		{
			/*
			 * The conditions of a level are one expression before the
			 * planner and an implicit AND of a list after it pulls a
			 * subquery up; every condition is a condition of the join
			 */
			if (IsA(from->quals, List))
			{
				ListCell   *lq;

				foreach(lq, (List *) from->quals)
				{
					GpJoinCond *cond = palloc0(sizeof(GpJoinCond));

					cond->query = query;
					cond->qual = lfirst(lq);
					cond->depth = depth;
					cond->ancestors = ancestors;
					*conds = lappend(*conds, cond);
				}
			}
			else
			{
				GpJoinCond *cond = palloc0(sizeof(GpJoinCond));

				cond->query = query;
				cond->qual = from->quals;
				cond->depth = depth;
				cond->ancestors = ancestors;
				*conds = lappend(*conds, cond);
			}
		}
		return true;
	}
	if (IsA(node, RangeTblRef))
	{
		Index		rti = ((RangeTblRef *) node)->rtindex;
		RangeTblEntry *rte = rt_fetch(rti, query->rtable);
		GpJoinTable *table;

		if (rte->rtekind == RTE_SUBQUERY)
		{
			List	   *nested;

			/* Keep the ownership and the ancestry of every derived level;
			 * a lateral reads the rows of the levels above one by one,
			 * and no placement of whole tables answers it */
			if (rte->subquery == NULL || rte->lateral)
				return false;

			/*
			 * A UNION ALL of scans of colocated tables is a table of the
			 * join; a union the leaves do not qualify for rides in the
			 * SQL of the slice as it stands, and no table of the join
			 * comes out of it
			 */
			if (rte->subquery->setOperations != NULL &&
				gp_slice_join_union_derived(query, rti, rte->subquery,
											depth, tables))
				return true;
			nested = lappend(list_copy(ancestors), query);
			return gp_slice_join_from_depth(rte->subquery, depth + 1,
											nested, tables, conds);
		}

		/* A CTE, a function or a VALUES list is no table of a join */
		if (rte->rtekind != RTE_RELATION)
			return false;
		table = palloc0(sizeof(GpJoinTable));
		table->rti = rti;
		table->query = query;
		table->depth = depth;
		*tables = lappend(*tables, table);
		return true;
	}
	if (!IsA(node, JoinExpr))
		return false;
	join = (JoinExpr *) node;
	if (join->jointype != JOIN_INNER && join->jointype != JOIN_LEFT &&
		join->jointype != JOIN_RIGHT && join->jointype != JOIN_FULL)
		return false;
	if (join->quals != NULL)
	{
		if (IsA(join->quals, List))
		{
			ListCell   *lq;

			foreach(lq, (List *) join->quals)
			{
				GpJoinCond *cond = palloc0(sizeof(GpJoinCond));

				cond->query = query;
				cond->qual = lfirst(lq);
				cond->depth = depth;
				cond->ancestors = ancestors;
				*conds = lappend(*conds, cond);
			}
		}
		else
		{
			GpJoinCond *cond = palloc0(sizeof(GpJoinCond));

			cond->query = query;
			cond->qual = join->quals;
			cond->depth = depth;
			cond->ancestors = ancestors;
			*conds = lappend(*conds, cond);
		}
	}
	return gp_slice_join_collect(join->larg, query, depth, ancestors, tables, conds) &&
		gp_slice_join_collect(join->rarg, query, depth, ancestors, tables, conds);
}

/* A comma-separated FROM list is a set of inner joins too */
static bool
gp_slice_join_from_depth(Query *parse, int depth, List *ancestors,
						 List **tables, List **conds)
{
	ListCell   *lc;

	if (!IsA(parse->jointree, FromExpr))
		return false;
	foreach(lc, parse->jointree->fromlist)
	{
		if (!gp_slice_join_collect(lfirst(lc), parse, depth, ancestors, tables, conds))
			return false;
	}
	if (parse->jointree->quals != NULL)
	{
		if (IsA(parse->jointree->quals, List))
		{
			ListCell   *lq;

			foreach(lq, (List *) parse->jointree->quals)
			{
				GpJoinCond *cond = palloc0(sizeof(GpJoinCond));

				cond->query = parse;
				cond->qual = lfirst(lq);
				cond->depth = depth;
				cond->ancestors = ancestors;
				*conds = lappend(*conds, cond);
			}
		}
		else
		{
			GpJoinCond *cond = palloc0(sizeof(GpJoinCond));

			cond->query = parse;
			cond->qual = parse->jointree->quals;
			cond->depth = depth;
			cond->ancestors = ancestors;
			*conds = lappend(*conds, cond);
		}
	}
	return true;
}

static bool
gp_slice_join_from(Query *parse, List **tables, List **conds)
{
	return gp_slice_join_from_depth(parse, 0, NIL, tables, conds);
}

typedef struct GpJoinSubqueries
{
	List	  **tables;
	List	  **conds;
	List	   *ancestors;
	int			depth;
	bool		ok;
	List	   *having_marks;	/* the sublinks of the having the
								 * coordinator answers whole */
} GpJoinSubqueries;

/* Whether the query reads the answers of CTEs alone in its FROM list */
static bool
gp_slice_join_cte_only(Query *sq)
{
	ListCell   *lc;

	if (sq->commandType != CMD_SELECT ||
		!IsA(sq->jointree, FromExpr) ||
		((FromExpr *) sq->jointree)->fromlist == NIL)
		return false;
	foreach(lc, ((FromExpr *) sq->jointree)->fromlist)
	{
		RangeTblEntry *rte;

		if (!IsA(lfirst(lc), RangeTblRef))
			return false;
		rte = rt_fetch(((RangeTblRef *) lfirst(lc))->rtindex, sq->rtable);
		if (rte->rtekind != RTE_CTE)
			return false;
	}
	return true;
}

/*
 * The sublinks of the having of the query mark themselves when the
 * coordinator answers them whole: the subselect of such a sublink reads
 * the answers of CTEs alone, and the combine of the coordinator applies
 * the having above the answer of the segments, where no fragment carries
 * the having of the query.  The sublinks of every level below the having
 * mark too, for the whole subtree of the having stays with the
 * coordinator
 */
static bool
gp_slice_join_having_marks(Node *node, GpJoinSubqueries *state)
{
	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
	{
		SubLink    *sub = (SubLink *) node;

		if (IsA(sub->subselect, Query))
		{
			Query	   *sq = (Query *) sub->subselect;

			if (gp_slice_join_cte_only(sq))
				state->having_marks = lappend(state->having_marks, sub);
			return query_tree_walker(sq, gp_slice_join_having_marks,
									 state, 0);
		}
		return false;
	}
	return expression_tree_walker(node, gp_slice_join_having_marks, state);
}

/* Collect every correlated level, keeping the owner of each RT index */
static bool
gp_slice_join_sublink_walker(Node *node, GpJoinSubqueries *state)
{
	SubLink    *sublink;
	Query	   *subquery;

	if (node == NULL)
		return false;
	if (IsA(node, Query))
	{
		GpJoinSubqueries nested = *state;

		/* A subquery in FROM is a level too, not only a SubLink is one */
		nested.depth = state->depth + 1;
		nested.ancestors = lappend(list_copy(state->ancestors), node);
		return query_tree_walker((Query *) node, gp_slice_join_sublink_walker,
							 &nested, 0);
	}
	if (!IsA(node, SubLink))
		return expression_tree_walker(node, gp_slice_join_sublink_walker, state);
	sublink = (SubLink *) node;
	if (!IsA(sublink->subselect, Query))
	{
		state->ok = false;
		return true;
	}
	subquery = (Query *) sublink->subselect;
	if (list_member_ptr(state->having_marks, sublink))
	{
		/*
		 * The having above the combine answers this sublink whole: no
		 * table of it joins the join, and the SQL of no fragment carries
		 * it, for the having of the query rides no fragment
		 */
		return false;
	}
	if (gp_slice_cteprobe_rides && gp_slice_join_cte_only(subquery))
	{
		/*
		 * The probe of a branch whose machinery rides the answers of the
		 * CTEs: the fragment carries the probe against the answers of the
		 * WITH of its own, and no table of it joins the join
		 */
		return false;
	}
	if (!gp_slice_join_from_depth(subquery, state->depth, state->ancestors,
								  state->tables, state->conds))
	{
		state->ok = false;
		return true;
	}
	{
		GpJoinSubqueries nested = *state;

		nested.depth = state->depth + 1;
		nested.ancestors = lappend(list_copy(state->ancestors), subquery);
		return query_tree_walker(subquery, gp_slice_join_sublink_walker,
								 &nested, 0);
	}
}

static bool
gp_slice_join_sublinks(Query *parse, List **tables, List **conds)
{
	GpJoinSubqueries state =
	{
		.tables = tables,
		.conds = conds,
		.ancestors = list_make1(parse),
		.depth = 1,
		.ok = true
	};
	ListCell   *lc;

	/*
	 * The sublinks of the having of the query read the answers of CTEs
	 * alone: the coordinator answers them whole above the combine, and
	 * no table of them joins the join
	 */
	(void) gp_slice_join_having_marks((Node *) parse->havingQual, &state);
	(void) query_tree_walker(parse, gp_slice_join_sublink_walker, &state, 0);

	/*
	 * The sublinks of a derived table of the fromlist drive the join of the
	 * subquery below the way the sublinks of the query drive its own.  The
	 * walker of the query misses the subqueries of the range table, so each
	 * of them is walked as the level one below
	 */
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		GpJoinSubqueries nested = state;

		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL)
			continue;

		/*
		 * The planner pulls a subquery up in place, and the entry of its
		 * range table outlives the reference to it: the tables of a dead
		 * entry join the tables of the query by the pull, and a walk of
		 * the dead query would count them twice
		 */
		if (!gp_slice_join_tree_refs((Node *) parse->jointree,
									 foreach_current_index(lc) + 1))
			continue;
		nested.depth = state.depth + 1;
		nested.ancestors = lappend(list_copy(state.ancestors), rte->subquery);
		(void) query_tree_walker(rte->subquery, gp_slice_join_sublink_walker,
								 &nested, 0);
	}
	return state.ok;
}

/* Whether the Var names the probe table at the condition's own level */
static bool
gp_slice_join_var_of_table(Var *var, Query *condquery, int cond_depth,
						   List *ancestors, GpJoinTable *table)
{
	if (var->varattno <= 0 || var->varno != table->rti)
		return false;
	if (var->varlevelsup == 0)
		return table->query == condquery;
	if (table->query == condquery ||
		var->varlevelsup != cond_depth - table->depth ||
		var->varlevelsup > list_length(ancestors))
		return false;
	return list_nth(ancestors, cond_depth - var->varlevelsup) == table->query;
}

/*
 * Whether a condition equates a column of the probe with a variable of the
 * outer level, and return that column.  A correlated reference in a
 * sublink condition always carries a positive varlevelsup: the variables
 * of the sublink itself are of level zero.
 */
static bool
gp_slice_join_probe_key(Node *qual, Query *condquery, int cond_depth,
						List *ancestors, GpJoinTable *probe,
						AttrNumber *probe_key)
{
	OpExpr	   *op;
	Var		   *var;
	Var		   *probevar = NULL;

	if (qual == NULL)
		return false;
	if (IsA(qual, BoolExpr) && ((BoolExpr *) qual)->boolop == AND_EXPR)
	{
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) qual)->args)
		{
			if (gp_slice_join_probe_key(lfirst(lc), condquery, cond_depth,
										ancestors, probe, probe_key))
				return true;
		}
		return false;
	}
	if (!IsA(qual, OpExpr))
		return false;
	op = (OpExpr *) qual;
	if (list_length(op->args) != 2 ||
		!IsA(linitial(op->args), Var) || !IsA(lsecond(op->args), Var))
		return false;
	var = (Var *) linitial(op->args);
	if (gp_slice_join_var_of_table(var, condquery, cond_depth, ancestors,
								   probe))
		probevar = var;
	else
	{
		var = (Var *) lsecond(op->args);
		if (gp_slice_join_var_of_table(var, condquery, cond_depth, ancestors,
									   probe))
			probevar = var;
		else
			return false;
	}
	var = probevar == (Var *) linitial(op->args)
		? (Var *) lsecond(op->args)
		: (Var *) linitial(op->args);
	if (var->varlevelsup == 0)
		return false;
	*probe_key = probevar->varattno;
	return true;
}

/*
 * The fragment replays the query on every segment, and a correlated probe
 * inside it reads the local rows of the segment.  A probe distributed by
 * its correlation key keeps every row an outer row can match on one
 * segment, and a replicated probe is whole on every segment; any other
 * probe answers from a part of itself (TPC-DS q69 probes store_sales by
 * ss_customer_sk while the table is distributed by ss_item_sk, and the
 * fragment counts a third of the customers).  Every correlation key of
 * every distributed probe must therefore be a key of its distribution.
 */
static bool
gp_slice_join_probes_keyed(List *tables, List *conds)
{
	ListCell   *lc;

	foreach(lc, tables)
	{
		GpJoinTable *probe = lfirst(lc);
		ListCell   *lc2;

		if (probe->depth == 0 || probe->policy.replicated)
			continue;
		foreach(lc2, conds)
		{
			GpJoinCond *cond = lfirst(lc2);
			AttrNumber	key;
			bool		is_key = false;
			int			i;

			/*
			 * An uncorrelated probe has no key of its own here; the
			 * segments evaluate such sublinks as their own init plans,
			 * which gather the whole table
			 */
			if (!gp_slice_join_probe_key(cond->qual, cond->query,
										 cond->depth, cond->ancestors,
										 probe, &key))
				continue;
			for (i = 0; i < probe->policy.nkeys; i++)
			{
				if (probe->policy.keys[i] == key)
				{
					is_key = true;
					break;
				}
			}
			if (!is_key)
				return false;
		}
	}
	return true;
}

/* Load the policies needed to build a motion, independently of its locus */
static bool
gp_slice_join_load_policies(Query *parse, List *tables)
{
	ListCell   *lc;

	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);
		RangeTblEntry *rte;

		/* The policy of a synthetic table is the policy of its leaves */
		if (table->synthetic)
			continue;
		rte = rt_fetch(table->rti, table->query->rtable);
		if (rte->rtekind != RTE_RELATION ||
			!gp_policy_get(rte->relid, &table->policy))
			return false;
	}
	return true;
}

/*
 * Load the policies of the tables of a join and check that every row of
 * the join is on one segment: all hashed tables are of one colocation
 * group, and every one of them is joined to the others by the whole key,
 * while a replicated table is on every segment already
 */
static bool
gp_slice_join_colocated(Query *parse, List *tables, List *conds)
{
	ListCell   *lc;
	int			colocation_id = 0;
	int			nkeys = 0;
	bool		any_hash = false;
	List	   *connected = NIL;
	List	   *pending = NIL;

	if (!gp_slice_join_load_policies(parse, tables))
		return false;

	/* One colocation group for all hashed tables, if they are colocated */
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (table->policy.replicated)
			continue;
		any_hash = true;
		if (colocation_id == 0)
		{
			colocation_id = table->policy.colocation_id;
			nkeys = table->policy.nkeys;
		}
		if (table->policy.colocation_id != colocation_id ||
			table->policy.nkeys != nkeys || colocation_id == 0)
			return false;
	}
	if (!any_hash)
		return true;

	/* Grow the connected set of hashed tables by key pairs of the joins */
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (!table->policy.replicated)
			pending = lappend(pending, table);
	}
	if (pending != NIL)
	{
		GpJoinTable *first = linitial(pending);

		connected = list_make1(first);
		pending = list_delete(pending, first);
	}
	for (;;)
	{
		bool		grew = false;
		ListCell   *lp;

		foreach(lp, pending)
		{
			GpJoinTable *table = lfirst(lp);
			ListCell   *lu;

			foreach(lu, connected)
			{
				GpJoinTable *other = lfirst(lu);
				bool		all_keys = true;

				for (int i = 0; i < nkeys; i++)
				{
					if (!gp_slice_join_pair_list(conds, table, other,
												 table->policy.keys[i],
												 other->policy.keys[i]))
					{
						all_keys = false;
						break;
					}
				}
				if (all_keys)
				{
					connected = lappend(connected, table);
					pending = list_delete(pending, table);
					grew = true;
					break;
				}
			}
			if (grew)
				break;
		}
		if (!grew)
			return pending == NIL;
	}
}

/*
 * Whether an inner join of hashed tables of different colocation groups is
 * connected by the whole keys of all of them.  The first table stays; every
 * table of another group moves by the hash of its key under its map.  The
 * connected join graph proves that every row meets all its partners on one
 * segment, even when the key equalities form a chain rather than name the
 * first table directly.  The table that stays and the tables that move are
 * returned
 */
static bool
gp_slice_join_redistributable(Query *parse, List *tables, List *conds,
							  GpJoinTable **stay, List **moves)
{
	GpJoinTable *first;
	Relation	rel1;
	List	   *connected;
	List	   *pending = NIL;
	ListCell   *lc;
	int			nkeys;
	bool		any_move = false;

	*moves = NIL;
	if (list_length(tables) < 2)
		return false;
	first = linitial(tables);
	if (first->policy.replicated || first->policy.colocation_id == 0 ||
		first->policy.nkeys == 0)
		return false;
	nkeys = first->policy.nkeys;

	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (table->policy.replicated || table->policy.colocation_id == 0 ||
			table->policy.nkeys != nkeys)
			return false;
		if (table != first)
		{
			pending = lappend(pending, table);
			if (table->policy.colocation_id != first->policy.colocation_id)
				any_move = true;
		}
	}
	if (!any_move)
		return false;

	/* The key columns must hash to one place, so they are of one type */
	rel1 = table_open(rt_fetch(first->rti, first->query->rtable)->relid,
					  AccessShareLock);
	foreach(lc, pending)
	{
		GpJoinTable *table = lfirst(lc);
		Relation	rel2 = table_open(rt_fetch(table->rti, table->query->rtable)->relid,
									AccessShareLock);
		bool		ok = true;

		for (int i = 0; i < nkeys; i++)
		{
			if (TupleDescAttr(RelationGetDescr(rel1), first->policy.keys[i] - 1)->atttypid !=
				TupleDescAttr(RelationGetDescr(rel2), table->policy.keys[i] - 1)->atttypid)
			{
				ok = false;
				break;
			}
		}
		table_close(rel2, AccessShareLock);
		if (!ok)
		{
			table_close(rel1, AccessShareLock);
			return false;
		}
	}
	table_close(rel1, AccessShareLock);

	/* Grow the connected set by key pairs, regardless of colocation group */
	connected = list_make1(first);
	for (;;)
	{
		bool		grew = false;
		ListCell   *lp;

		foreach(lp, pending)
		{
			GpJoinTable *table = lfirst(lp);
			ListCell   *lu;

			foreach(lu, connected)
			{
				GpJoinTable *other = lfirst(lu);
				bool		all_keys = true;

				for (int i = 0; i < nkeys; i++)
				{
					if (!gp_slice_join_pair_list(conds, table, other,
											 table->policy.keys[i],
											 other->policy.keys[i]))
					{
						all_keys = false;
						break;
					}
				}
				if (all_keys)
				{
					connected = lappend(connected, table);
					pending = list_delete(pending, table);
					grew = true;
					break;
				}
			}
			if (grew)
				break;
		}
		if (!grew)
		{
			if (pending != NIL)
				return false;
			break;
		}
	}

	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (table->policy.colocation_id != first->policy.colocation_id)
			*moves = lappend(*moves, table);
	}
	*stay = first;
	return true;
}

static bool gp_slice_hashable(Oid typid);
static bool gp_slice_redistribute_rte(Query *remote, GpJoinTable *stay,
									  GpJoinTable *move, bool broadcast,
									  Index keep_rti, AttrNumber keep_attno);
static bool gp_slice_redistribute_rte_keys(Query *remote, GpJoinTable *stay,
										   GpJoinTable *move, bool broadcast,
										   int nkeys, const AttrNumber *keyatts,
										   const Bitmapset *needed,
										   bool default_collation,
										   Index keep_rti, AttrNumber keep_attno);

/*
 * Whether a two-way inner join redistributes the moving side by the
 * columns of the join: the conditions pair every key column of the
 * staying table with a plain column of the moving one, so the pairs that
 * match hash to one segment by the map of the staying table.  The moving
 * table hashes by the columns of the join, which need not be its own key
 * of the distribution; the columns of the move go to keyatts.
 */
static bool
gp_slice_join_redistributable_columns(List *tables, List *conds,
									  GpJoinTable **stayp, GpJoinTable **movep,
									  AttrNumber **keyatts)
{
	GpJoinTable *stay;
	GpJoinTable *move;
	AttrNumber *atts;
	Relation	rel1;
	Relation	rel2;
	bool		paired;
	bool		ok;

	if (list_length(tables) != 2)
		return false;

	/* Either side can stay: its whole key pairs with columns of the other */
	for (int side = 0; side < 2; side++)
	{
		stay = side == 0 ? linitial(tables) : lsecond(tables);
		move = side == 0 ? lsecond(tables) : linitial(tables);
		if (stay->depth != 0 || move->depth != 0 ||
			stay->policy.replicated || move->policy.replicated ||
			stay->policy.colocation_id == 0 || stay->policy.nkeys == 0)
			continue;

		atts = palloc_array(AttrNumber, stay->policy.nkeys);
		paired = true;
		for (int i = 0; i < stay->policy.nkeys; i++)
		{
			AttrNumber	attno = gp_slice_join_pair_column_list(conds, stay, move,
															   stay->policy.keys[i]);

			if (attno == InvalidAttrNumber)
			{
				paired = false;
				break;
			}
			atts[i] = attno;
		}
		if (!paired)
			continue;

		/*
		 * The pairs that match must hash to one place: the columns of the
		 * move hash the way the key columns of the stay do, and a collation
		 * of its own would hash them another way than the equality of the
		 * join reads them.  The columns of a synthetic table are the
		 * columns of the answer of its union, and the fragment reads them
		 * by their names in the query of the union
		 */
		rel1 = table_open(rt_fetch(stay->rti, stay->query->rtable)->relid,
						  AccessShareLock);
		if (move->synthetic)
		{
			Query	   *uq = rt_fetch(move->rti, move->query->rtable)->subquery;
			ListCell   *lt;

			ok = uq != NULL;
			if (ok)
				foreach(lt, uq->targetList)
				{
					TargetEntry *tle = lfirst_node(TargetEntry, lt);
					int			i;

					if (tle->resjunk)
						continue;
					for (i = 0; i < stay->policy.nkeys; i++)
					{
						Form_pg_attribute katt;
						Oid			mtype;
						Oid			mcoll;

						if (atts[i] != tle->resno)
							continue;
						if (tle->resname == NULL)
						{
							ok = false;
							break;
					}
						katt = TupleDescAttr(RelationGetDescr(rel1),
											 stay->policy.keys[i] - 1);
						mtype = exprType((Node *) tle->expr);
						mcoll = exprCollation((Node *) tle->expr);
						if (katt->atttypid != mtype ||
							!gp_slice_hashable(mtype) ||
							(katt->attcollation != InvalidOid &&
							 katt->attcollation != DEFAULT_COLLATION_OID) ||
							(mcoll != InvalidOid &&
							 mcoll != DEFAULT_COLLATION_OID))
							ok = false;
						break;
				}
					if (!ok)
						break;
			}
			table_close(rel1, AccessShareLock);
			if (!ok)
				continue;
			*stayp = stay;
			*movep = move;
			*keyatts = atts;
			return true;
		}
		rel2 = table_open(rt_fetch(move->rti, move->query->rtable)->relid,
						  AccessShareLock);
		ok = true;
		for (int i = 0; i < stay->policy.nkeys && ok; i++)
		{
			Form_pg_attribute katt = TupleDescAttr(RelationGetDescr(rel1),
												   stay->policy.keys[i] - 1);
			Form_pg_attribute matt = TupleDescAttr(RelationGetDescr(rel2),
												   atts[i] - 1);

			if (katt->atttypid != matt->atttypid ||
				!gp_slice_hashable(matt->atttypid) ||
				(katt->attcollation != InvalidOid &&
				 katt->attcollation != DEFAULT_COLLATION_OID) ||
				(matt->attcollation != InvalidOid &&
				 matt->attcollation != DEFAULT_COLLATION_OID))
				ok = false;
		}
		table_close(rel1, AccessShareLock);
		table_close(rel2, AccessShareLock);
		if (!ok)
			continue;

		*stayp = stay;
		*movep = move;
		*keyatts = atts;
		return true;
	}
	return false;
}

/* A correlation pair of a probe: a plain column of the probe equated with
 * a plain column of a table of the outer levels */
typedef struct GpProbePair
{
	GpJoinTable *outer;
	AttrNumber	outerattno;
	AttrNumber	probeattno;
} GpProbePair;

/*
 * Collect the correlation pairs of a probe from one condition: an equality
 * of a plain column of the probe with a plain column of a table of the
 * outer levels, at the top of an AND or below it.  Conditions of any other
 * form are filters of the segment and ask for no placement
 */
static void
gp_slice_probe_pairs_walk(Node *qual, Query *condquery, int cond_depth,
						  List *ancestors, GpJoinTable *probe, List *outers,
						  List **pairs)
{
	OpExpr	   *op;
	Var		   *vars[2];
	GpJoinTable *outer = NULL;
	AttrNumber	outerattno = InvalidAttrNumber;
	AttrNumber	probeattno = InvalidAttrNumber;
	ListCell   *lc;
	int			i;

	if (qual == NULL)
		return;
	if (IsA(qual, BoolExpr) && ((BoolExpr *) qual)->boolop == AND_EXPR)
	{
		foreach(lc, ((BoolExpr *) qual)->args)
			gp_slice_probe_pairs_walk(lfirst(lc), condquery, cond_depth,
									  ancestors, probe, outers, pairs);
		return;
	}
	if (!IsA(qual, OpExpr))
		return;
	op = (OpExpr *) qual;
	if (list_length(op->args) != 2 ||
		get_opname(op->opno) == NULL ||
		strcmp(get_opname(op->opno), "=") != 0 ||
		!IsA(linitial(op->args), Var) || !IsA(lsecond(op->args), Var))
		return;
	vars[0] = (Var *) linitial(op->args);
	vars[1] = (Var *) lsecond(op->args);

	for (i = 0; i < 2 && outer == NULL; i++)
	{
		Var		   *pv = vars[i];
		Var		   *ov = vars[1 - i];
		ListCell   *lo;

		if (pv->varattno <= 0 ||
			!gp_slice_join_var_owned(pv, condquery, cond_depth, ancestors,
									 probe, pv->varattno))
			continue;
		foreach(lo, outers)
		{
			GpJoinTable *t = lfirst(lo);

			if (ov->varattno > 0 &&
				gp_slice_join_var_owned(ov, condquery, cond_depth, ancestors,
										t, ov->varattno))
			{
				outer = t;
				outerattno = ov->varattno;
				probeattno = pv->varattno;
				break;
			}
		}
	}
	if (outer != NULL)
	{
		GpProbePair *pair = palloc_object(GpProbePair);

		pair->outer = outer;
		pair->outerattno = outerattno;
		pair->probeattno = probeattno;
		*pairs = lappend(*pairs, pair);
	}
}

/* The correlation pairs of a probe, over every condition of its level */
static List *
gp_slice_probe_pairs_over(GpJoinTable *probe, List *outers, List *conds)
{
	List	   *pairs = NIL;
	ListCell   *lc;

	foreach(lc, conds)
	{
		GpJoinCond *cond = lfirst(lc);

		if (cond->query != probe->query)
			continue;
		gp_slice_probe_pairs_walk(cond->qual, cond->query, cond->depth,
								  cond->ancestors, probe, outers, &pairs);
	}
	return pairs;
}

/* The correlation pairs of a probe with the tables of the outer level */
static List *
gp_slice_probe_pairs(GpJoinTable *probe, List *tables, List *conds)
{
	List	   *outers = NIL;
	ListCell   *lc;

	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (table->depth == 0 && !table->policy.replicated)
			outers = lappend(outers, table);
	}
	return gp_slice_probe_pairs_over(probe, outers, conds);
}

/*
 * The placement pairs of a table inside a derived table of the fromlist:
 * an output column of the derived table that reads a plain column of the
 * probe, equated by a condition of the outer level with a plain column of
 * a table of the outer level.  The rows of a group of the derived table
 * share the values of its grouping columns, so a placement by the paired
 * columns keeps every group whole on its segment
 */
static List *
gp_slice_derived_pairs(GpJoinTable *probe, Query *container, List *tables,
					   List *conds)
{
	List	   *pairs = NIL;
	List	   *outers = NIL;
	Index		drti = 0;
	ListCell   *lc;

	foreach(lc, container->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery == probe->query)
		{
			drti = foreach_current_index(lc) + 1;
			break;
		}
	}
	if (drti == 0)
		return NIL;

	/*
	 * A cut of the rows of the derived table is a cut of its share on
	 * every segment, not of the whole: no placement of the pairing keeps
	 * the answer
	 */
	if (probe->query->limitCount != NULL || probe->query->limitOffset != NULL)
		return NIL;
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (table->query == container && !table->policy.replicated)
			outers = lappend(outers, table);
	}
	foreach(lc, conds)
	{
		GpJoinCond *cond = lfirst(lc);
		Node	   *qual = cond->qual;
		List	   *andargs = NIL;
		ListCell   *lq;

		if (cond->query != container)
		{
			continue;
		}
		if (qual == NULL)
			continue;
		if (IsA(qual, BoolExpr) && ((BoolExpr *) qual)->boolop == AND_EXPR)
			andargs = ((BoolExpr *) qual)->args;
		else
			andargs = list_make1(qual);
		foreach(lq, andargs)
		{
			Node	   *arg = lfirst(lq);
			OpExpr	   *op;
			Var		   *dvar = NULL;
			Var		   *ovar = NULL;
			GpJoinTable *outer = NULL;
			TargetEntry *tle;
			ListCell   *lo;
			int			i;

			if (!IsA(arg, OpExpr))
				continue;
			op = (OpExpr *) arg;
			if (list_length(op->args) != 2 ||
				get_opname(op->opno) == NULL ||
				strcmp(get_opname(op->opno), "=") != 0 ||
				!IsA(linitial(op->args), Var) || !IsA(lsecond(op->args), Var))
				continue;
			for (i = 0; i < 2; i++)
			{
				Var		   *v1 = i == 0 ? (Var *) linitial(op->args) :
					(Var *) lsecond(op->args);
				Var		   *v2 = i == 0 ? (Var *) lsecond(op->args) :
					(Var *) linitial(op->args);

				if (v1->varlevelsup != 0 || v1->varno != drti ||
					v1->varattno <= 0)
					continue;
				foreach(lo, outers)
				{
					if (v2->varattno > 0 &&
						gp_slice_join_var_owned(v2, cond->query, cond->depth,
												cond->ancestors, lfirst(lo),
												v2->varattno))
					{
						dvar = v1;
						ovar = v2;
						outer = lfirst(lo);
						break;
					}
				}
				if (outer != NULL)
					break;
			}
			if (outer == NULL)
			{
				continue;
			}

			/* The output column must read a plain column of the probe */
			if (dvar->varattno > list_length(probe->query->targetList))
				continue;
			tle = list_nth(probe->query->targetList, dvar->varattno - 1);
			if (tle->resjunk || !IsA(tle->expr, Var))
				continue;
			{
				Var		   *base = (Var *) tle->expr;
				RangeTblEntry *group;

				/*
				 * A lateral reads the levels above by its output: such a
				 * column is no column of the probe, and its index is of
				 * the range table of the level it reads
				 */
				if (base->varlevelsup != 0 ||
					base->varno > list_length(probe->query->rtable))
					continue;
				group = rt_fetch(base->varno, probe->query->rtable);

				/* The parser points a grouping of GROUP BY at its RTE */
				if (group->rtekind == RTE_GROUP && base->varattno > 0 &&
					base->varattno <= list_length(group->groupexprs))
				{
					Node	   *expr = list_nth(group->groupexprs,
												base->varattno - 1);

					if (!IsA(expr, Var))
						continue;
					base = (Var *) expr;
				}
				if (base->varlevelsup != 0 || base->varno != probe->rti ||
					base->varattno <= 0)
					continue;
				{
					GpProbePair *pair = palloc_object(GpProbePair);

					pair->outer = outer;
					pair->outerattno = ovar->varattno;
					pair->probeattno = base->varattno;
					pairs = lappend(pairs, pair);
				}
			}
		}
	}
	return pairs;
}

/* The query whose fromlist holds the query of a depth-one table */
static Query *
gp_slice_probe_container(Query *parse, List *tables, Query *query)
{
	ListCell   *lc;

	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery == query)
			return parse;
	}
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);
		ListCell   *lc2;

		if (table->query == parse)
			continue;
		foreach(lc2, table->query->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc2);

			if (rte->rtekind == RTE_SUBQUERY && rte->subquery == query)
				return table->query;
		}
	}
	return NULL;
}

/* The order of the placements: the tables of a level place before the
 * levels they contain */
static int
gp_slice_probe_depth_cmp(const ListCell *a, const ListCell *b)
{
	GpJoinTable *ta = (GpJoinTable *) lfirst(a);
	GpJoinTable *tb = (GpJoinTable *) lfirst(b);

	if (ta->depth < tb->depth)
		return -1;
	if (ta->depth > tb->depth)
		return 1;
	return 0;
}

/* The filtering sublink of the probe among the arguments of an
 * expression */
typedef struct GpProbeSublinkFind
{
	Query	   *probequery;
	SubLink    *found;
} GpProbeSublinkFind;

static bool
gp_slice_probe_sublink_expr(Node *node, GpProbeSublinkFind *state)
{
	if (node == NULL || state->found != NULL)
		return false;
	if (IsA(node, SubLink))
	{
		SubLink    *sub = (SubLink *) node;

		if (sub->subselect == (Node *) state->probequery &&
			(sub->subLinkType == ANY_SUBLINK ||
			 sub->subLinkType == EXISTS_SUBLINK))
			state->found = sub;
		return state->found != NULL;
	}
	if (IsA(node, Query))
		return false;
	/* a level of its own answers for itself */
	return expression_tree_walker(node, gp_slice_probe_sublink_expr, state);
}

/* The filtering sublink of the query in the joint tree or the
 * expression, if one is there */
static SubLink *
gp_slice_probe_sublink_walk(Node *node, Query *probequery)
{
	GpProbeSublinkFind state;

	state.probequery = probequery;
	state.found = NULL;
	(void) gp_slice_probe_sublink_expr(node, &state);
	return state.found;
}

/*
 * Whether the rows of the probe filter the rows of its level the way a
 * semi join does: an IN or an EXISTS keeps a row of the level by a match
 * of the probe, so a broadcast of the level would answer the row once per
 * segment.  A scalar subquery and a plain derived table only read the
 * probe, and the placement of the level stays theirs to keep
 */
static bool
gp_slice_probe_semi(Query *parse, List *tables, Query *probequery)
{
	Query	   *container = gp_slice_probe_container(parse, tables, probequery);
	List	   *levels = NIL;
	ListCell   *lc;

	if (container != NULL)
	{
		Index		rti;

		/* The entry of the probe in the range table of its level */
		rti = 0;
		foreach(lc, container->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

			if (rte->rtekind == RTE_SUBQUERY && rte->subquery == probequery)
			{
				rti = foreach_current_index(lc) + 1;
				break;
			}
		}
		if (rti != 0)
		{
			List	   *stack = list_make1(container->jointree);

			while (stack != NIL)
			{
				Node	   *node = linitial(stack);

				stack = list_delete_first(stack);
				if (IsA(node, FromExpr))
				{
					ListCell   *lf;

					foreach(lf, ((FromExpr *) node)->fromlist)
						stack = lappend(stack, lfirst(lf));
				}
				else if (IsA(node, JoinExpr))
				{
					JoinExpr   *join = (JoinExpr *) node;

					if ((join->jointype == JOIN_SEMI ||
						 join->jointype == JOIN_ANTI) &&
						((IsA(join->larg, RangeTblRef) &&
						  ((RangeTblRef *) join->larg)->rtindex == rti) ||
						 (IsA(join->rarg, RangeTblRef) &&
						  ((RangeTblRef *) join->rarg)->rtindex == rti)))
						return true;
					stack = lappend(stack, join->larg);
					stack = lappend(stack, join->rarg);
				}
			}
		}
	}

	/* A sublink filter of any level of the query */
	levels = lappend(levels, parse);
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (!list_member_ptr(levels, table->query))
			levels = lappend(levels, table->query);
	}
	foreach(lc, levels)
	{
		Query	   *level = lfirst(lc);

		if (gp_slice_probe_sublink_walk((Node *) level->jointree, probequery) != NULL ||
			gp_slice_probe_sublink_walk((Node *) level->havingQual, probequery) != NULL)
			return true;
	}
	return false;
}

/* The placement pairs of a depth-one table: the correlation of a sublink,
 * or the join of a derived table of the fromlist of the level that
 * contains it */
static List *
gp_slice_probe_pairs_any(GpJoinTable *probe, Query *original, List *tables,
						 List *conds)
{
	List	   *pairs = gp_slice_probe_pairs(probe, tables, conds);
	Query	   *container;

	if (pairs != NIL)
		return pairs;
	container = gp_slice_probe_container(original, tables, probe->query);
	if (container == NULL)
		return NIL;
	return gp_slice_derived_pairs(probe, container, tables, conds);
}

/* Where the rows of a table of the outer level sit after the motion of the
 * join: the map of the owner places them by the hash of the columns */
typedef struct GpProbePlace
{
	GpJoinTable *table;
	GpJoinTable *owner;			/* the table whose map places the rows */
	AttrNumber *cols;			/* the columns of the table the hash reads */
	int			ncols;
	bool		self_moved;		/* a move of its own placed the table */
} GpProbePlace;

/* One rewrite of the motion: the rows of move hash by the columns through
 * the map of stay */
typedef struct GpProbeMove
{
	GpJoinTable *stay;
	GpJoinTable *move;
	int			nkeys;
	AttrNumber *keyatts;
} GpProbeMove;

/* Whether the pairs of a probe cover the placement of its outer table, and
 * the columns of the probe in the order of the placement go to keyatts */
static bool
gp_slice_probe_covers(List *pairs, GpProbePlace *place, AttrNumber **keyatts)
{
	AttrNumber *atts = palloc_array(AttrNumber, place->ncols);
	ListCell   *lc;

	for (int i = 0; i < place->ncols; i++)
	{
		bool		found = false;

		foreach(lc, pairs)
		{
			GpProbePair *pair = lfirst(lc);

			if (pair->outer == place->table &&
				pair->outerattno == place->cols[i])
			{
				atts[i] = pair->probeattno;
				found = true;
				break;
			}
		}
		if (!found)
			return false;
	}
	*keyatts = atts;
	return true;
}

/* The columns and the collation of a pair must hash the way the placement
 * reads them */
static bool
gp_slice_probe_pair_hashes(List *pairs, GpProbePlace *place, GpJoinTable *probe)
{
	ListCell   *lc;
	Relation	rel1 = table_open(rt_fetch(place->table->rti,
										   place->table->query->rtable)->relid,
								  AccessShareLock);
	Relation	rel2 = table_open(rt_fetch(probe->rti,
										   probe->query->rtable)->relid,
								  AccessShareLock);
	bool		ok = true;

	foreach(lc, pairs)
	{
		GpProbePair *pair = lfirst(lc);
		Form_pg_attribute oatt;
		Form_pg_attribute patt;

		if (pair->outer != place->table)
			continue;
		oatt = TupleDescAttr(RelationGetDescr(rel1), pair->outerattno - 1);
		patt = TupleDescAttr(RelationGetDescr(rel2), pair->probeattno - 1);
		if (oatt->atttypid != patt->atttypid ||
			!gp_slice_hashable(patt->atttypid) ||
			(oatt->attcollation != InvalidOid &&
			 oatt->attcollation != DEFAULT_COLLATION_OID) ||
			(patt->attcollation != InvalidOid &&
			 patt->attcollation != DEFAULT_COLLATION_OID))
		{
			ok = false;
			break;
		}
	}
	table_close(rel1, AccessShareLock);
	table_close(rel2, AccessShareLock);
	return ok;
}

/*
 * The motion of a join whose depth-one tables — the probes of correlated
 * sublinks and the base tables of derived tables of the fromlist — read
 * rows by columns that are no key of their own.  The rows an outer row
 * can match must sit on the segment of the outer row: the table the
 * correlation or the join of the derived table reads is placed by the
 * hash of the paired columns — by its own key, by the move of the join,
 * or by a move of its own when it is the one table of the outer level —
 * and the depth-one table is redistributed by its own columns of the
 * pairing through the same map.  A condition of a correlation over any
 * other column is a filter of the segment and asks for no placement
 */
static bool
gp_slice_join_probe_motion(Query *original, List *tables, List *conds, bool dry)
{
	List	   *outers = NIL;
	List	   *probes = NIL;
	List	   *places = NIL;
	List	   *rewrites = NIL;
	GpJoinTable *stay = NULL;
	GpJoinTable *move = NULL;
	AttrNumber *keyatts = NULL;
	List	   *moves = NIL;
	bool		columns = false;
	bool		redistributing = false;
	ListCell   *lc;

	if (!gp_slice_join_load_policies(original, tables))
		return false;
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (table->policy.replicated)
			continue;			/* whole on every segment, wherever it sits */
		if (table->depth == 0)
			outers = lappend(outers, table);
		else
			probes = lappend(probes, table);
	}
	if (list_length(outers) == 0 || list_length(outers) > 2 ||
		probes == NIL)
		return false;

	/* The tables of a level place before the levels they contain */
	list_sort(probes, gp_slice_probe_depth_cmp);

	/*
	 * A sublink reads one distributed table: a join of two inside it pairs
	 * the rows of one probe with the rows of the other, and no placement
	 * of the correlation promises them to one segment
	 */
	foreach(lc, probes)
	{
		GpJoinTable *probe = lfirst(lc);
		ListCell   *lc2;

		foreach(lc2, probes)
		{
			GpJoinTable *other = lfirst(lc2);

			if (other != probe && other->query == probe->query)
				return false;
		}
	}

	/* The motion of the tables of the outer level */
	if (list_length(outers) == 2)
	{
		if (gp_slice_join_colocated(original, outers, conds))
		{
			/* placed by their own keys through the one map of the group */
		}
		else if (gp_slice_join_redistributable(original, outers, conds,
											   &stay, &moves))
			redistributing = true;
		else if (gp_slice_join_redistributable_columns(outers, conds,
													   &stay, &move, &keyatts))
			columns = true;
		else
			return false;
	}

	/* The placement of every table of the outer level */
	foreach(lc, outers)
	{
		GpJoinTable *t = lfirst(lc);
		GpProbePlace *place = palloc0_object(GpProbePlace);

		place->table = t;
		if (columns && t == move)
		{
			place->owner = stay;
			place->cols = keyatts;
			place->ncols = stay->policy.nkeys;
		}
		else if (redistributing && t != stay)
		{
			place->owner = stay;
			place->cols = t->policy.keys;
			place->ncols = t->policy.nkeys;
		}
		else
		{
			place->owner = t;
			place->cols = t->policy.keys;
			place->ncols = t->policy.nkeys;
		}
		places = lappend(places, place);
	}

	/*
	 * The placements first: every probe must be placed by the correlation
	 * with its table of the outer level.  When the own key of the one
	 * table of the outer level is no placement of the correlation, a move
	 * of its own by the columns of the correlation through its own map
	 * places it; the probes are checked against the final placements
	 * below.  A probe without pairs gathers whole, the way the init plans
	 * of the segments answer it
	 */
	foreach(lc, probes)
	{
		GpJoinTable *probe = lfirst(lc);
		List	   *pairs = gp_slice_probe_pairs_any(probe, original, tables,
													  conds);
		GpJoinTable *referenced = NULL;
		GpProbePlace *place = NULL;
		AttrNumber *probe_atts = NULL;
		ListCell   *lp;

		/*
		 * A depth-one table without a pairing keeps to the motions of the
		 * whole tables: an uncorrelated sublink gathers whole there, and a
		 * derived table reads its rows in the join itself, which no
		 * placement of ours promises
		 */
		if (pairs == NIL)
			return false;
		foreach(lp, pairs)
		{
			GpProbePair *pair = lfirst(lp);

			if (referenced == NULL)
				referenced = pair->outer;
			else if (referenced != pair->outer)
				return false;
			/* correlated to two tables at once */
		}
		foreach(lp, places)
		{
			GpProbePlace *p = lfirst(lp);

			if (p->table == referenced)
				place = p;
		}
		if (place == NULL)
			return false;
		if (gp_slice_probe_covers(pairs, place, &probe_atts))
			goto placed;
		if (place->self_moved)
			return false;
		/* the move of its own did not fit this probe */
		if (list_length(outers) != 1 || place->owner != place->table)
			return false;
		{
			ListCell   *lp2;
			AttrNumber *cols;
			int			ncols = 0;

			cols = palloc_array(AttrNumber, list_length(pairs));
			foreach(lp2, pairs)
			{
				GpProbePair *pair = lfirst(lp2);
				bool		seen = false;

				for (int i = 0; i < ncols; i++)
					if (cols[i] == pair->outerattno)
						seen = true;
				if (!seen)
					cols[ncols++] = pair->outerattno;
			}
			place->cols = cols;
			place->ncols = ncols;
		}
		{
			GpProbeMove *m = palloc_object(GpProbeMove);

			m->stay = place->table;
			m->move = place->table;
			m->nkeys = place->ncols;
			m->keyatts = place->cols;
			rewrites = lappend(rewrites, m);
		}
		place->self_moved = true;
		if (!gp_slice_probe_covers(pairs, place, &probe_atts))
			return false;

		/*
		 * The placement of the probe itself: the tables of the levels it
		 * contains pair with its columns, and its columns of the
		 * placement answer them
		 */
placed:
		{
			GpProbePlace *own = palloc0_object(GpProbePlace);

			own->table = probe;
			own->owner = place->owner;
			own->cols = probe_atts;
			own->ncols = place->ncols;
			places = lappend(places, own);
		}
	}

	/* The probes against the final placements */
	foreach(lc, probes)
	{
		GpJoinTable *probe = lfirst(lc);
		List	   *pairs = gp_slice_probe_pairs_any(probe, original, tables,
													  conds);
		GpProbePlace *place = NULL;
		AttrNumber *probe_atts = NULL;
		ListCell   *lp;

		if (pairs == NIL)
			continue;
		foreach(lp, places)
		{
			GpProbePlace *p = lfirst(lp);

			if (p->table == ((GpProbePair *) linitial(pairs))->outer)
				place = p;
		}
		if (place == NULL ||
			!gp_slice_probe_covers(pairs, place, &probe_atts) ||
			!gp_slice_probe_pair_hashes(pairs, place, probe))
			return false;
		{
			GpProbeMove *m = palloc_object(GpProbeMove);

			m->stay = place->owner;
			m->move = probe;
			m->nkeys = place->ncols;
			m->keyatts = probe_atts;
			rewrites = lappend(rewrites, m);
		}
	}

	/* The detection asks whether the placement can be built, not for it */
	if (dry)
		return true;

	/* The motion of the outer level, then the probes */
	if (columns)
	{
		if (!gp_slice_redistribute_rte_keys(original, stay, move, false,
											stay->policy.nkeys, keyatts,
											NULL, false, 0, 0))
			return false;
	}
	else if (redistributing)
	{
		foreach(lc, moves)
		{
			if (!gp_slice_redistribute_rte(original, stay, lfirst(lc), false, 0, 0))
				return false;
		}
	}
	foreach(lc, rewrites)
	{
		GpProbeMove *m = lfirst(lc);

		if (!gp_slice_redistribute_rte_keys(original, m->stay, m->move, false,
											m->nkeys, m->keyatts, NULL, false, 0, 0))
			return false;
	}
	return true;
}

/* Whether any join of the tree is a full one */
static bool
gp_slice_join_has_full(Node *node)
{
	JoinExpr   *join;
	ListCell   *lc;

	if (node == NULL)
		return false;
	if (IsA(node, FromExpr))
	{
		foreach(lc, ((FromExpr *) node)->fromlist)
		{
			if (gp_slice_join_has_full(lfirst(lc)))
				return true;
		}
		return false;
	}
	if (!IsA(node, JoinExpr))
		return false;
	join = (JoinExpr *) node;
	if (join->jointype == JOIN_FULL)
		return true;
	return gp_slice_join_has_full(join->larg) ||
		gp_slice_join_has_full(join->rarg);
}

/* Whether a derived input joins its tables by a full join */
static bool
gp_slice_join_derived_full(Query *parse)
{
	foreach_node(RangeTblEntry, rte, parse->rtable)
	{
		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			IsA(rte->subquery->jointree, FromExpr) &&
			gp_slice_join_has_full((Node *) rte->subquery->jointree->fromlist))
			return true;
	}
	return false;
}

/* Whether the Var belongs to the table at this query level
 *
 * Disabled together with gp_slice_join_move_key below, its only caller.
 */
#if 0
static bool
gp_slice_join_var_of(Var *var, GpJoinTable *table, Query *query)
{
	return var->varlevelsup == 0 && var->varattno > 0 &&
		var->varno == table->rti && table->query == query;
}
#endif

/*
 * Whether a condition equates a column of the stay table with a column of
 * the move table, and return that column of the move table
 *
 * Disabled together with gp_slice_join_redistributed_agg below, its only
 * caller.
 */
#if 0
static bool
gp_slice_join_move_key(Node *node, Query *query, GpJoinTable *stay,
					   GpJoinTable *move, AttrNumber *move_attno)
{
	OpExpr	   *op;
	Var		   *var1;
	Var		   *var2;
	ListCell   *lc;

	if (node == NULL)
		return false;
	if (IsA(node, BoolExpr) && ((BoolExpr *) node)->boolop == AND_EXPR)
	{
		foreach(lc, ((BoolExpr *) node)->args)
			if (gp_slice_join_move_key(lfirst(lc), query, stay, move,
									   move_attno))
				return true;
		return false;
	}
	if (!IsA(node, OpExpr))
		return false;
	op = (OpExpr *) node;
	if (list_length(op->args) != 2 ||
		get_opname(op->opno) == NULL ||
		strcmp(get_opname(op->opno), "=") != 0 ||
		!IsA(linitial(op->args), Var) || !IsA(lsecond(op->args), Var))
		return false;
	var1 = (Var *) linitial(op->args);
	var2 = (Var *) lsecond(op->args);
	if (gp_slice_join_var_of(var1, stay, query) &&
		gp_slice_join_var_of(var2, move, query))
	{
		*move_attno = var2->varattno;
		return true;
	}
	if (gp_slice_join_var_of(var2, stay, query) &&
		gp_slice_join_var_of(var1, move, query))
	{
		*move_attno = var1->varattno;
		return true;
	}
	return false;
}
#endif

/* A colocated component of a join graph, ignoring all other tables */
static List *
gp_slice_join_component(List *tables, List *conds, GpJoinTable *root)
{
	List	   *connected = list_make1(root);
	List	   *pending = NIL;
	ListCell   *lc;

	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (table != root && !table->policy.replicated)
			pending = lappend(pending, table);
	}
	for (;;)
	{
		bool		grew = false;

		foreach(lc, pending)
		{
			GpJoinTable *table = lfirst(lc);
			ListCell   *other_lc;

			foreach(other_lc, connected)
			{
				GpJoinTable *other = lfirst(other_lc);
				bool		all_keys = table->policy.nkeys == other->policy.nkeys &&
					table->policy.colocation_id == other->policy.colocation_id;

				for (int i = 0; all_keys && i < table->policy.nkeys; i++)
				{
					if (!gp_slice_join_pair_list(conds, table, other,
												 table->policy.keys[i],
												 other->policy.keys[i]))
						all_keys = false;
				}
				if (all_keys)
				{
					connected = lappend(connected, table);
					pending = list_delete(pending, table);
					grew = true;
					break;
				}
			}
			if (grew)
				break;
		}
		if (!grew)
			break;
	}
	return connected;
}

/* Choose a stationary component and broadcast every other hashed table */
static bool
gp_slice_join_broadcast_component(Query *original, List *tables, List *conds,
								  GpJoinTable **stay, List **moves)
{
	List	   *best = NIL;
	List	   *best_moves = NIL;
	List	   *probes = NIL;
	List	   *anchors = NIL;
	double		best_rows = 0;
	int			best_count = 0;
	bool		best_known = false;
	ListCell   *lc;

	/*
	 * The probes of sublinks read their rows whole where they are read:
	 * the filter of a sublink and the sum of a correlation see the rows
	 * of their segment alone, so a probe broadcasts.  A probe that keeps
	 * the rows of its level by a match -- an IN, an EXISTS, a NOT EXISTS
	 * -- anchors them: a broadcast of the level would answer every kept
	 * row once per segment that holds a match
	 */
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);
		List	   *pairs;
		ListCell   *lp;

		if (table->policy.replicated || table->depth == 0)
			continue;
		probes = lappend(probes, table);
		if (!gp_slice_probe_semi(original, tables, table->query))
			continue;
		pairs = gp_slice_probe_pairs_any(table, original, tables, conds);
		foreach(lp, pairs)
		{
			GpJoinTable *outer = ((GpProbePair *) lfirst(lp))->outer;

			if (!outer->policy.replicated && outer->depth == 0 &&
				!list_member_ptr(anchors, outer))
				anchors = lappend(anchors, outer);
		}
		if (pairs != NIL)
			continue;

		/*
		 * An IN keeps its pairing in the test expression of the sublink:
		 * the variable beside the parameter of the subquery names the
		 * anchored table of the level the sublink filters
		 */
		{
			Query	   *level = NULL;
			SubLink    *sub = NULL;
			List	   *levels = list_make1(original);
			ListCell   *ll;

			foreach(ll, tables)
			{
				GpJoinTable *t = lfirst(ll);

				if (!list_member_ptr(levels, t->query))
					levels = lappend(levels, t->query);
			}
			foreach(ll, levels)
			{
				Query	   *q = lfirst(ll);

				sub = gp_slice_probe_sublink_walk((Node *) q->jointree,
												  table->query);
				if (sub == NULL)
					sub = gp_slice_probe_sublink_walk((Node *) q->havingQual,
													  table->query);
				if (sub != NULL)
				{
					level = q;
					break;
				}
			}
			if (sub == NULL || sub->subLinkType != ANY_SUBLINK ||
				!IsA(sub->testexpr, OpExpr))
				continue;
			foreach(lp, ((OpExpr *) sub->testexpr)->args)
			{
				Node	   *arg = lfirst(lp);
				ListCell   *lt;

				if (!IsA(arg, Var))
					continue;
				if (((Var *) arg)->varlevelsup != 0 ||
					((Var *) arg)->varno == 0 ||
					((Var *) arg)->varattno <= 0)
					continue;
				foreach(lt, tables)
				{
					GpJoinTable *t = lfirst(lt);

					if (t->query == level &&
						t->rti == ((Var *) arg)->varno &&
						t->depth == 0 && !t->policy.replicated &&
						!list_member_ptr(anchors, t))
						anchors = lappend(anchors, t);
				}
			}
		}
	}
	*moves = NIL;
	foreach(lc, tables)
	{
		GpJoinTable *root = lfirst(lc);
		List	   *component;
		List	   *other_moves = NIL;
		ListCell   *it;
		double		rows = 0;
		bool		known = true;
		int			count;

		if (root->policy.replicated)
			continue;
		component = gp_slice_join_component(tables, conds, root);

		/* The anchors keep the placement of the answer, the probes move */
		if (probes != NIL)
		{
			bool		legal = true;

			foreach(it, anchors)
			{
				if (!list_member_ptr(component, lfirst(it)))
				{
					legal = false;
					break;
				}
			}
			foreach(it, probes)
			{
				GpJoinTable *probe = lfirst(it);
				List	   *pairs;
				ListCell   *lp;

				if (!legal)
					break;
				if (!list_member_ptr(component, probe))
					continue;	/* the probe broadcasts */

				/*
				 * A probe that stays must ride the placement of the
				 * component by every pairing of its own: the columns of
				 * the pairing are the keys of the two sides through the
				 * one map, the way the component itself connects
				 */
				pairs = gp_slice_probe_pairs_any(probe, original, tables,
												 conds);
				if (pairs == NIL)
				{
					/*
					 * The correlation of a level below may read a table
					 * of a level below the outer one
					 */
					List	   *shallow = NIL;
					ListCell   *ls;

					foreach(ls, tables)
					{
						GpJoinTable *t = lfirst(ls);

						if (t->depth < probe->depth &&
							!t->policy.replicated)
							shallow = lappend(shallow, t);
					}
					pairs = gp_slice_probe_pairs_over(probe, shallow, conds);
				}
				if (pairs == NIL)
					continue;	/* no pairing reads the rows of the probe */
				foreach(lp, pairs)
				{
					GpProbePair *pair = lfirst(lp);
					GpJoinTable *outer = pair->outer;
					bool		keyed = true;
					int			i;

					if (!list_member_ptr(component, outer) ||
						outer->policy.nkeys != probe->policy.nkeys ||
						outer->policy.colocation_id != probe->policy.colocation_id)
					{
						legal = false;
						break;
					}
					for (i = 0; keyed && i < probe->policy.nkeys; i++)
					{
						bool		found = false;
						ListCell   *lp2;

						foreach(lp2, pairs)
						{
							GpProbePair *p2 = lfirst(lp2);

							if (p2->outer == outer &&
								p2->probeattno == probe->policy.keys[i] &&
								p2->outerattno == outer->policy.keys[i])
								found = true;
						}
						if (!found)
							keyed = false;
					}
					if (!keyed)
					{
						legal = false;
						break;
					}
				}
			}
			if (!legal)
				continue;
		}
		foreach(it, tables)
		{
			GpJoinTable *table = lfirst(it);
			double		table_rows;

			if (table->policy.replicated || list_member_ptr(component, table))
				continue;
			other_moves = lappend(other_moves, table);
			if (known && gp_slice_join_rows(original, table, &table_rows))
				rows += table_rows;
			else
				known = false;
		}
		if (other_moves == NIL)
			continue;
		count = list_length(other_moves);
		if (best == NIL ||
			(known && (!best_known || rows < best_rows)) ||
			(!known && !best_known && count < best_count))
		{
			best = component;
			best_moves = other_moves;
			best_rows = rows;
			best_count = count;
			best_known = known;
		}
	}
	if (best == NIL)
		return false;
	*stay = linitial(best);
	*moves = best_moves;
	return true;
}

/* Whether two hashed tables can join by broadcasting one of them */
static bool
gp_slice_join_broadcastable(List *tables)
{
	GpJoinTable *t1;
	GpJoinTable *t2;

	if (list_length(tables) != 2)
		return false;
	t1 = linitial(tables);
	t2 = lsecond(tables);
	return !t1->policy.replicated && !t2->policy.replicated &&
		t1->policy.colocation_id != 0 && t2->policy.colocation_id != 0;
}

/*
 * The rows of a UNION ALL of scans, as the sum of the rows of the tables
 * of its leaves; false when a leaf keeps no count
 */
static bool
gp_slice_join_union_rows(Query *union_query, double *rows)
{
	List	   *rtis = NIL;
	ListCell   *lc;
	double		sum = 0;

	if (!gp_slice_union_all_tree(union_query, union_query->setOperations, &rtis))
		return false;
	foreach(lc, rtis)
	{
		RangeTblEntry *leaf_rte = rt_fetch(lfirst_int(lc), union_query->rtable);
		Query	   *leaf;
		RangeTblRef *ref;
		RangeTblEntry *scan;
		Relation	rel;

		leaf = leaf_rte->subquery;
		if (leaf == NULL || !IsA(leaf->jointree, FromExpr) ||
			list_length(leaf->jointree->fromlist) != 1 ||
			!IsA(linitial(leaf->jointree->fromlist), RangeTblRef))
			return false;
		ref = linitial_node(RangeTblRef, leaf->jointree->fromlist);
		scan = rt_fetch(ref->rtindex, leaf->rtable);
		if (scan->rtekind != RTE_RELATION || scan->relid == 0)
			return false;
		rel = table_open(scan->relid, NoLock);
		if (rel->rd_rel->reltuples < 0)
		{
			table_close(rel, NoLock);
			return false;
		}
		sum += rel->rd_rel->reltuples;
		table_close(rel, NoLock);
	}
	*rows = sum;
	return true;
}

/* The imported row count of a table, if ANALYZE has provided one */
static bool
gp_slice_join_rows(Query *parse, GpJoinTable *table, double *rows)
{
	Relation	rel;

	/* The rows of a synthetic table are the rows of the leaves of its union */
	if (table->synthetic)
		return gp_slice_join_union_rows(rt_fetch(table->rti,
												 table->query->rtable)->subquery,
										rows);
	rel = table_open(rt_fetch(table->rti, table->query->rtable)->relid,
					 NoLock);

	if (rel->rd_rel->reltuples < 0)
	{
		table_close(rel, NoLock);
		return false;
	}
	*rows = rel->rd_rel->reltuples;
	table_close(rel, NoLock);
	return true;
}

/*
 * The kind of the first join of the query: an inner join, or which side of
 * it is kept even when it has no partner
 */
static JoinType
gp_slice_join_type_of(Query *parse)
{
	Node	   *first;

	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1)
		return JOIN_INNER;
	first = linitial(parse->jointree->fromlist);
	if (!IsA(first, JoinExpr))
		return JOIN_INNER;
	return ((JoinExpr *) first)->jointype;
}

/*
 * Whether the range table entry stands on the null-supplying side of an
 * outer join of the tree: a condition of the WHERE clause on such an
 * entry is no restriction of its scan, and the marker of a motion there
 * would filter the null-extended rows
 */
static bool
gp_slice_join_null_supplied(Node *node, Index rti)
{
	if (node == NULL)
		return false;
	if (IsA(node, FromExpr))
	{
		ListCell   *lc;

		foreach(lc, ((FromExpr *) node)->fromlist)
		{
			if (gp_slice_join_null_supplied(lfirst(lc), rti))
				return true;
		}
		return false;
	}
	if (IsA(node, JoinExpr))
	{
		JoinExpr   *join = (JoinExpr *) node;

		if ((join->jointype == JOIN_LEFT || join->jointype == JOIN_FULL) &&
			gp_slice_join_tree_refs(join->rarg, rti))
			return true;
		if ((join->jointype == JOIN_RIGHT || join->jointype == JOIN_FULL) &&
			gp_slice_join_tree_refs(join->larg, rti))
			return true;
		return gp_slice_join_null_supplied(join->larg, rti) ||
			gp_slice_join_null_supplied(join->rarg, rti);
	}
	return false;
}

/*
 * Whether the conditions of the query already carry the marker of a
 * motion of the table: the rewrite of a table runs once, but the
 * machinery of the init plans reaches the same rewrite twice
 */
static bool
gp_slice_motion_marked(Node *node, Index rti)
{
	if (node == NULL)
		return false;
	if (IsA(node, List))
	{
		ListCell   *lc;

		foreach(lc, (List *) node)
		{
			if (gp_slice_motion_marked(lfirst(lc), rti))
				return true;
		}
		return false;
	}
	if (IsA(node, BoolExpr) && ((BoolExpr *) node)->boolop == AND_EXPR)
	{
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) node)->args)
		{
			if (gp_slice_motion_marked(lfirst(lc), rti))
				return true;
		}
		return false;
	}
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *func = (FuncExpr *) node;

		if (func->funcresulttype == BOOLOID &&
			list_length(func->args) == 3 &&
			IsA(linitial(func->args), Var) &&
			((Var *) linitial(func->args))->varno == rti &&
			IsA(lsecond(func->args), Const) &&
			((Const *) lsecond(func->args))->consttype == TEXTOID &&
			IsA(lthird(func->args), Const) &&
			((Const *) lthird(func->args))->consttype == INT4OID)
			return true;
	}
	return false;
}

/*
 * Whether the broadcast of the table that moves keeps to the buckets the
 * asking segment reads: the column the join pairs by lives on that table,
 * is a plain column of it, and no outer join supplies the table with nulls
 */
static bool
gp_slice_keep_bucket(Query *remote, GpJoinTable *move, Index keep_rti,
					 AttrNumber keep_attno, TupleDesc tupdesc)
{
	return keep_attno > 0 && keep_attno <= tupdesc->natts &&
		move->rti == keep_rti &&
		!gp_slice_join_null_supplied((Node *) remote->jointree, move->rti);
}

/*
 * Rewrite the table that moves into a pull of its rows from every segment:
 * the segment runs the query, and the function asks every segment — itself
 * among them — for the rows.  An inner join needs only the rows that the
 * hash of the join key places on the asking segment.  An outer join broadcasts
 * the moving side instead, so that rows with null keys and rows without a
 * partner are kept.  The map of the table that stays goes into the query as
 * an array, and the segment the rows are for comes in a setting of the
 * connection, so the serialized plan is one for all the segments
 */
static bool
gp_slice_redistribute_rte_keys(Query *remote, GpJoinTable *stay, GpJoinTable *move,
						 bool broadcast, int nkeys, const AttrNumber *keyatts,
							 const Bitmapset *needed,
							 bool default_collation,
							 Index keep_rti, AttrNumber keep_attno)
{
	RangeTblEntry *rte;
	Relation	rel;
	TupleDesc	tupdesc;
	StringInfoData sql;
	StringInfoData cols;
	StringInfoData map;
	StringInfoData keys;
	List	   *coltypes = NIL;
	List	   *coltypmods = NIL;
	List	   *colnames = NIL;
	List	   *colcolls = NIL;
	RangeTblFunction *rtf;
	FuncExpr   *func;
	Const	   *arg;
	Const	   *est;
	Oid			peer_query_oid;
	double		rows;
	bool		marked;
	Var		   *markvar = NULL;

	/*
	 * The rows that stay keep to the buckets of the hash of their key: a
	 * table whose rows sit by the ranges or the values of the key keeps no
	 * such order, and the pairs of the join would miss one another.  The
	 * broadcast of the other side answers a stay of any distribution, and
	 * a replicated stay keeps a copy everywhere already
	 */
	if (!stay->policy.replicated &&
		(stay->policy.nbuckets <= 0 || gp_policy_has_coordinator(&stay->policy)))
		return false;

	/* Equal RT indexes of different query levels name different tables */
	if (move->query != NULL)
		remote = move->query;
	rte = rt_fetch(move->rti, remote->rtable);

	/*
	 * A synthetic table of a UNION ALL moves as its query whole: the
	 * fragment of a segment runs the union over its local tables and
	 * keeps the rows that hash to the asking segment by the columns of
	 * the join, the way the fragment of a table keeps the rows that hash
	 * to it by the key of the stay.  Every row of the union lives on one
	 * segment by the key of its leaf, and the home of the row reads it
	 * and routes it, so the asking segment sees every row of its share.
	 * A broadcast hands the union whole to every segment instead
	 */
	if (move->synthetic)
	{
		Query	   *uq;
		ListCell   *lt;
		double		urows;
		int			estimate = 0;
		int			pos = 0;

		if (rte->rtekind != RTE_SUBQUERY ||
			rte->subquery == NULL || rte->subquery->setOperations == NULL)
			return false;
		uq = rte->subquery;
		foreach(lt, uq->targetList)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lt);

			if (tle->resjunk)
				continue;
			pos++;
			coltypes = lappend_oid(coltypes, exprType((Node *) tle->expr));
			coltypmods = lappend_int(coltypmods, exprTypmod((Node *) tle->expr));
			colnames = lappend(colnames,
							   tle->resname ? makeString(pstrdup(tle->resname)) :
							   makeString(psprintf("gp_col%d", pos)));
			colcolls = lappend_oid(colcolls, exprCollation((Node *) tle->expr));
		}
		if (coltypes == NIL)
			return false;
		if (!broadcast)
		{
			/*
			 * The filter of the share reads the columns of the answer by
			 * their names in the query of the union, and a column with no
			 * name cannot be read
			 */
			initStringInfo(&keys);
			for (int i = 0; i < nkeys; i++)
			{
				TargetEntry *tle;
				char	   *name = NULL;

				if (keyatts == NULL || keyatts[i] <= 0 ||
					keyatts[i] > list_length(uq->targetList))
					return false;
				tle = list_nth(uq->targetList, keyatts[i] - 1);
				if (tle->resjunk || tle->resname == NULL)
					return false;
				name = tle->resname;
				appendStringInfo(&keys, "%s%s", i > 0 ? ", " : "",
								 quote_identifier(name));
			}
		}

		initStringInfo(&sql);
		if (broadcast)
			appendStringInfo(&sql, "%s", pg_get_querydef(gp_slice_time_copy(uq),
														 false));
		else
		{
			initStringInfo(&map);
			appendStringInfoString(&map, "ARRAY[");
			for (int i = 0; i < stay->policy.nbuckets; i++)
				appendStringInfo(&map, "%s%d", i > 0 ? "," : "",
								 stay->policy.map[i]);
			appendStringInfoString(&map, "]");
			appendStringInfo(&sql,
							 "SELECT * FROM (%s) AS gp_union"
							 " WHERE (%s)[gp.bucket(%d%s%s) + 1]"
							 " OPERATOR(pg_catalog.=)"
							 " current_setting('gp.requester_segment')::int4",
							 pg_get_querydef(gp_slice_time_copy(uq), false),
							 map.data, stay->policy.nbuckets,
							 keys.len > 0 ? ", " : "", keys.data);
		}

		arg = makeConst(TEXTOID, -1, DEFAULT_COLLATION_OID, -1,
						PointerGetDatum(cstring_to_text(gp_fragment_plan(sql.data))),
						false, false);
		if (gp_slice_join_union_rows(uq, &urows) && urows > 0)
		{
			int			nsegments = 1;

			if (!broadcast)
			{
				for (int i = 1; i < stay->policy.nbuckets; i++)
				{
					bool		seen = false;

					for (int j = 0; j < i; j++)
						if (stay->policy.map[j] == stay->policy.map[i])
							seen = true;
					if (!seen)
						nsegments++;
				}
			}
			estimate = (int) ceil(urows / nsegments);
		}
		if (estimate < 1)
			estimate = 1;
		est = makeConst(INT4OID, -1, InvalidOid, 4,
						Int32GetDatum(estimate), false, true);

		func = makeNode(FuncExpr);
		func->funcid = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
										CStringGetDatum("gp.peer_query(text,integer)")));
		func->funcresulttype = RECORDOID;
		func->funcretset = true;
		func->funcformat = COERCE_EXPLICIT_CALL;
		func->funccollid = InvalidOid;
		func->inputcollid = DEFAULT_COLLATION_OID;
		func->args = list_make2(arg, est);

		rtf = makeNode(RangeTblFunction);
		rtf->funccolcount = list_length(coltypes);
		rtf->funccoltypes = coltypes;
		rtf->funccoltypmods = coltypmods;
		rtf->funccolnames = colnames;
		rtf->funccolcollations = colcolls;
		rtf->funcexpr = (Node *) func;

		rte->rtekind = RTE_FUNCTION;
		rte->functions = list_make1(rtf);
		return true;
	}

	rel = table_open(rte->relid, AccessShareLock);
	tupdesc = RelationGetDescr(rel);

	initStringInfo(&sql);
	initStringInfo(&cols);
	initStringInfo(&keys);
	initStringInfo(&map);
	appendStringInfoString(&map, "ARRAY[");
	for (int i = 0; i < stay->policy.nbuckets; i++)
		appendStringInfo(&map, "%s%d", i > 0 ? "," : "",
						 stay->policy.map[i]);
	appendStringInfoString(&map, "]");
	for (int i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);

		if (att->attisdropped)
		{
			table_close(rel, AccessShareLock);
			return false;
		}
		if (needed != NULL && !bms_is_member(att->attnum, needed))
			/*
			 * The filler rides as a typed null: a bare NULL comes out of
			 * the planner as text, and the answer of the fragment would
			 * then miss the type of the column it stands for
			 */
			appendStringInfo(&cols, "%sNULL::%s AS %s", cols.len > 0 ? ", " : "",
							 format_type_extended(att->atttypid, att->atttypmod,
												  FORMAT_TYPE_ALLOW_INVALID),
							 quote_identifier(NameStr(att->attname)));
		else
			appendStringInfo(&cols, "%s%s", cols.len > 0 ? ", " : "",
							 quote_identifier(NameStr(att->attname)));
		coltypes = lappend_oid(coltypes, att->atttypid);
		coltypmods = lappend_int(coltypmods, att->atttypmod);
		colnames = lappend(colnames, makeString(pstrdup(NameStr(att->attname))));
		colcolls = lappend_oid(colcolls, att->attcollation);
	}
	for (int i = 0; i < nkeys; i++)
		appendStringInfo(&keys, "%s%s%s", keys.len > 0 ? ", " : "",
						 quote_identifier(NameStr(TupleDescAttr(tupdesc,
																keyatts[i] - 1)->attname)),
						 default_collation &&
						 TupleDescAttr(tupdesc, keyatts[i] - 1)->attcollation != InvalidOid ?
						 " COLLATE pg_catalog.default" : "");

	if (broadcast)
	{
		bool		keep = gp_slice_keep_bucket(remote, move, keep_rti,
												keep_attno, tupdesc);

		appendStringInfo(&sql, "SELECT %s FROM %s%s",
						 cols.data,
						 rte->inh ? "" : "ONLY ",
						 quote_qualified_identifier(get_namespace_name(RelationGetNamespace(rel)),
													RelationGetRelationName(rel)));

		/*
		 * The rows the asking segment reads: the combine of a marker keeps
		 * the groups of its own buckets, so a broadcast of the table the
		 * column the join pairs by lives on ships the rows of those buckets
		 * alone, and the condition rides to the sources, which read the
		 * asker from the setting of their connection
		 */
		if (keep)
		{
			appendStringInfo(&sql,
							 " WHERE (%s)[gp.bucket(%d, %s%s) + 1]"
							 " OPERATOR(pg_catalog.=)"
							 " current_setting('gp.requester_segment')::int4",
							 map.data, stay->policy.nbuckets,
							 quote_identifier(NameStr(TupleDescAttr(tupdesc,
																	keep_attno - 1)->attname)),
							 default_collation &&
							 TupleDescAttr(tupdesc, keep_attno - 1)->attcollation != InvalidOid ?
							 " COLLATE pg_catalog.default" : "");
		}
	}
	else
	{
		appendStringInfo(&sql, "SELECT %s FROM %s%s WHERE (%s)[gp.bucket(%d%s%s) + 1] OPERATOR(pg_catalog.=) current_setting('gp.requester_segment')::int4",
						 cols.data,
						 rte->inh ? "" : "ONLY ",
						 quote_qualified_identifier(get_namespace_name(RelationGetNamespace(rel)),
													RelationGetRelationName(rel)),
						 map.data, stay->policy.nbuckets,
						 keys.len > 0 ? ", " : "", keys.data);
	}
	/*
	 * The rows the segment pulls for itself: the whole table of a
	 * broadcast, the share of the buckets of a redistribution.  The
	 * planner of the segment reads the estimate through the support
	 * function of gp.peer_query instead of guessing
	 */
	rows = rel->rd_rel->reltuples;
	if (broadcast &&
		gp_slice_keep_bucket(remote, move, keep_rti, keep_attno, tupdesc))
	{
		int			owners = 0;

		for (int i = 0; i < stay->policy.nbuckets; i++)
		{
			bool		seen = false;

			for (int j = 0; j < i; j++)
				if (stay->policy.map[j] == stay->policy.map[i])
					seen = true;
			if (!seen)
				owners++;
		}
		if (rows > 0 && owners > 0)
			rows = ceil(rows / owners);
	}

	/*
	 * A table of the query that no outer join supplies with nulls keeps
	 * its entry, and the marker of the motion rides a condition of the
	 * WHERE clause: the planner of the segment reads the fragment from
	 * the call and answers the table with the pull of the motion, and
	 * the join keeps the statistics of the real table.  The entry of a
	 * null-supplying table becomes a function of its own instead: a
	 * condition of the WHERE clause there would filter the
	 * null-extended rows
	 */
	/*
	 * The tables of a query with sublinks keep the function form: the
	 * probes of the sublinks and the pieces of a partial aggregate
	 * deparse the query in parts, and the marker of a motion is no part
	 * they know
	 */
	marked = rte->rtekind == RTE_RELATION && nkeys >= 1 &&
		!remote->hasSubLinks &&
		!gp_slice_join_null_supplied((Node *) remote->jointree, move->rti);
	if (marked &&
		gp_slice_motion_marked(remote->jointree->quals, move->rti))
	{
		table_close(rel, AccessShareLock);
		return true;
	}
	if (marked)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, keyatts[0] - 1);

		markvar = makeVar(move->rti, keyatts[0], att->atttypid,
						  att->atttypmod, att->attcollation, 0);
	}
	table_close(rel, AccessShareLock);

	peer_query_oid = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
														  CStringGetDatum("gp.peer_query(text,integer)")));
	arg = makeConst(TEXTOID, -1, DEFAULT_COLLATION_OID, -1,
					PointerGetDatum(cstring_to_text(gp_fragment_plan(sql.data))), false, false);

	{
		int			nsegments = 1;
		int			estimate = 0;

		if (rows > 0)
		{
			if (broadcast)
				estimate = (int) ceil(rows);
			else
			{
				for (int i = 1; i < stay->policy.nbuckets; i++)
				{
					bool		seen = false;

					for (int j = 0; j < i; j++)
						if (stay->policy.map[j] == stay->policy.map[i])
							seen = true;
					if (!seen)
						nsegments++;
				}
				estimate = (int) ceil(rows / nsegments);
			}
			if (estimate < 1)
				estimate = 1;
		}
		est = makeConst(INT4OID, -1, InvalidOid, 4,
						Int32GetDatum(estimate), false, true);
	}

	if (marked)
	{
		Node	   *quals;

		func = makeNode(FuncExpr);
		func->funcid = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
										CStringGetDatum("gp.motion_scan(anyelement,text,integer)")));
		func->funcresulttype = BOOLOID;
		func->funcretset = false;
		func->funcvariadic = false;
		func->funcformat = COERCE_EXPLICIT_CALL;
		func->funccollid = InvalidOid;
		func->inputcollid = DEFAULT_COLLATION_OID;
		func->args = list_make3(markvar, arg, est);

		quals = remote->jointree->quals;
		if (quals != NULL && IsA(quals, List))
			quals = (Node *) make_ands_explicit((List *) quals);
		if (quals == NULL)
			remote->jointree->quals = (Node *) func;
		else
		{
			BoolExpr   *and = makeNode(BoolExpr);

			and->boolop = AND_EXPR;
			and->args = list_make2(quals, func);
			and->location = -1;
			remote->jointree->quals = (Node *) and;
		}
		return true;
	}

	func = makeNode(FuncExpr);
	func->funcid = peer_query_oid;
	func->funcresulttype = RECORDOID;
	func->funcretset = true;
	func->funcvariadic = false;
	func->funcformat = COERCE_EXPLICIT_CALL;
	func->funccollid = InvalidOid;
	func->inputcollid = DEFAULT_COLLATION_OID;
	func->args = list_make2(arg, est);

	rtf = makeNode(RangeTblFunction);
	rtf->funccolcount = list_length(coltypes);
	rtf->funccoltypes = coltypes;
	rtf->funccoltypmods = coltypmods;
	rtf->funccolnames = colnames;
	rtf->funccolcollations = colcolls;
	rtf->funcexpr = (Node *) func;

	rte->rtekind = RTE_FUNCTION;
	rte->functions = list_make1(rtf);
	return true;
}

/* Redistribute a join side by its distribution key */
static bool
gp_slice_redistribute_rte(Query *remote, GpJoinTable *stay, GpJoinTable *move,
						 bool broadcast, Index keep_rti, AttrNumber keep_attno)
{
	return gp_slice_redistribute_rte_keys(remote, stay, move, broadcast,
										 move->policy.nkeys, move->policy.keys, NULL,
										 false, keep_rti, keep_attno);
}

/* Whether gp.bucket() can hash a grouping column of this type */
static bool
gp_slice_hashable(Oid typid)
{
	Oid			opclass = GetDefaultOpClass(typid, HASH_AM_OID);
	Oid			opcintype;
	Oid			proc;

	if (!OidIsValid(opclass))
		return false;
	opcintype = get_opclass_input_type(opclass);
	proc = get_opfamily_proc(get_opclass_family(opclass), opcintype, opcintype,
							 HASHEXTENDED_PROC);
	return OidIsValid(proc);
}

/* Whether the tree contains a SubLink, descending into queries */
static bool
gp_slice_cte_join_has_sublink(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
		return true;
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, gp_slice_cte_join_has_sublink,
								 context, 0);
	return expression_tree_walker(node, gp_slice_cte_join_has_sublink, context);
}

/* The number of the SubLinks of the tree */
static bool
gp_slice_cte_join_sublink_count(Node *node, void *context)
{
	int		   *count = context;

	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
	{
		(*count)++;
		return true;
	}
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, gp_slice_cte_join_sublink_count,
								 context, 0);
	return expression_tree_walker(node, gp_slice_cte_join_sublink_count, context);
}

/* The subselect of a sublink is an aggregate over the CTE of the query alone */
static bool
gp_slice_cte_join_sublink_ok(SubLink *sub, Query *parse)
{
	Query	   *q;
	RangeTblEntry *rte;
	CommonTableExpr *cte;

	if (sub->subLinkType != EXPR_SUBLINK || sub->testexpr != NULL ||
		!IsA(sub->subselect, Query))
		return false;
	q = (Query *) sub->subselect;
	if (q->commandType != CMD_SELECT || !q->hasAggs ||
		q->hasWindowFuncs || q->hasSubLinks || q->hasTargetSRFs ||
		q->hasRowSecurity || q->setOperations != NULL ||
		q->cteList != NIL || q->groupClause != NIL || q->groupingSets != NIL ||
		q->distinctClause != NIL || q->rowMarks != NIL ||
		q->sortClause != NIL || q->limitCount != NULL || q->limitOffset != NULL ||
		q->havingQual != NULL)
		return false;
	if (!IsA(q->jointree, FromExpr) ||
		list_length(((FromExpr *) q->jointree)->fromlist) != 1 ||
		!IsA(linitial(((FromExpr *) q->jointree)->fromlist), RangeTblRef) ||
		q->jointree->quals != NULL)
		return false;
	rte = rt_fetch(linitial_node(RangeTblRef,
								 ((FromExpr *) q->jointree)->fromlist)->rtindex,
				   q->rtable);
	if (rte->rtekind != RTE_CTE || list_length(parse->cteList) != 1)
		return false;
	cte = linitial_node(CommonTableExpr, parse->cteList);
	if (strcmp(rte->ctename, cte->ctename) != 0)
		return false;
	foreach_node(TargetEntry, tle, q->targetList)
		if (!tle->resjunk && !IsA(tle->expr, Aggref))
			return false;
	return true;
}

/*
 * Whether a branch of the quals keeps the join whole: either it has no
 * sublink at all, or it equates a column of the CTE with a plain
 * aggregate over the CTE alone
 */
static bool
gp_slice_cte_join_branch_ok(Node *node, Query *parse, Index cterti)
{
	ListCell   *lc;

	if (node == NULL)
		return true;
	if (IsA(node, BoolExpr) && ((BoolExpr *) node)->boolop == AND_EXPR)
	{
		foreach(lc, ((BoolExpr *) node)->args)
			if (!gp_slice_cte_join_branch_ok(lfirst(lc), parse, cterti))
				return false;
		return true;
	}
	if (!IsA(node, OpExpr))
		return !gp_slice_cte_join_has_sublink(node, NULL);
	if (!gp_slice_cte_join_has_sublink(node, NULL))
		return true;
	if (list_length(((OpExpr *) node)->args) != 2)
		return false;
	{
		SubLink   *sub = NULL;
		int			nvars = 0;

		foreach(lc, ((OpExpr *) node)->args)
		{
			Node	   *arg = lfirst(lc);

			if (IsA(arg, SubLink))
			{
				if (sub != NULL)
					return false;
				sub = (SubLink *) arg;
			}
			else if (IsA(arg, Var) && ((Var *) arg)->varno == cterti &&
					 ((Var *) arg)->varlevelsup == 0)
			{
				if (nvars > 0)
					return false;
				nvars++;
			}
			else
				return false;
		}
		return sub != NULL && gp_slice_cte_join_sublink_ok(sub, parse);
	}
}

/*
 * Every sublink of the query sits in the quals of the join tree alone, as
 * a comparison with an aggregate over the CTE: such a sublink becomes an
 * InitPlan, whose answer the query above keeps in a Param
 */
static bool
gp_slice_cte_join_sublinks_ok(Query *parse, Index cterti)
{
	FromExpr   *from;
	ListCell   *lc;
	int			nall = 0;
	int			nquals = 0;

	if (!parse->hasSubLinks)
		return true;
	if (!IsA(parse->jointree, FromExpr))
		return false;
	from = (FromExpr *) parse->jointree;
	if (from->quals == NULL ||
		!gp_slice_cte_join_branch_ok(from->quals, parse, cterti))
		return false;
	foreach(lc, from->fromlist)
		if (IsA(lfirst(lc), JoinExpr) &&
			((JoinExpr *) lfirst(lc))->quals != NULL &&
			gp_slice_cte_join_has_sublink(((JoinExpr *) lfirst(lc))->quals,
										  NULL))
			return false;
	(void) gp_slice_cte_join_sublink_count((Node *) parse, &nall);
	(void) gp_slice_cte_join_sublink_count(from->quals, &nquals);
	return nall == nquals;
}

/* Drop the sublink branches of the quals: the answer above replaces them */
static Node *
gp_slice_cte_join_strip(Node *quals)
{
	List	   *args = NIL;
	ListCell   *lc;

	if (quals == NULL)
		return NULL;
	if (IsA(quals, BoolExpr) && ((BoolExpr *) quals)->boolop == AND_EXPR)
	{
		bool		changed = false;

		foreach(lc, ((BoolExpr *) quals)->args)
		{
			Node	   *arg = lfirst(lc);

			if (gp_slice_cte_join_has_sublink(arg, NULL))
				changed = true;
			else
				args = lappend(args, arg);
		}
		if (!changed)
			return quals;
		if (args == NIL)
			return NULL;
		if (list_length(args) == 1)
			return linitial(args);
		return (Node *) makeBoolExpr(AND_EXPR, args, -1);
	}
	if (gp_slice_cte_join_has_sublink(quals, NULL))
		return NULL;
	return quals;
}

/* The number of the Params of an expression tree */
static bool
gp_slice_cte_join_param_count_exprs(Node *node, void *context)
{
	int		   *count = context;

	if (node == NULL)
		return false;
	if (IsA(node, Param))
		(*count)++;
	return expression_tree_walker(node, gp_slice_cte_join_param_count_exprs,
								  context);
}

/* The number of the Params of the expressions of a plan tree */
static void
gp_slice_cte_join_param_count(Plan *plan, int *count)
{
	if (plan == NULL)
		return;
	(void) gp_slice_cte_join_param_count_exprs((Node *) plan->targetlist, count);
	(void) gp_slice_cte_join_param_count_exprs((Node *) plan->qual, count);
	gp_slice_cte_join_param_count(plan->lefttree, count);
	gp_slice_cte_join_param_count(plan->righttree, count);
	if (IsA(plan, SubqueryScan))
		gp_slice_cte_join_param_count(((SubqueryScan *) plan)->subplan, count);
	if (IsA(plan, Append))
	{
		foreach_ptr(Plan, child, ((Append *) plan)->appendplans)
			gp_slice_cte_join_param_count(child, count);
	}
	if (IsA(plan, MergeAppend))
	{
		foreach_ptr(Plan, child, ((MergeAppend *) plan)->mergeplans)
			gp_slice_cte_join_param_count(child, count);
	}
}

/* Whether an expression tree keeps a SubPlan: a correlated sublink */
static bool
gp_slice_cte_join_has_subplan_exprs(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, SubPlan))
		return true;
	return expression_tree_walker(node, gp_slice_cte_join_has_subplan_exprs,
								  context);
}

/* Whether the plan tree keeps a correlated subplan */
static bool
gp_slice_cte_join_has_subplan(Plan *plan)
{
	if (plan == NULL)
		return false;
	if (gp_slice_cte_join_has_subplan_exprs((Node *) plan->targetlist, NULL) ||
		gp_slice_cte_join_has_subplan_exprs((Node *) plan->qual, NULL))
		return true;
	if (gp_slice_cte_join_has_subplan(plan->lefttree) ||
		gp_slice_cte_join_has_subplan(plan->righttree))
		return true;
	if (IsA(plan, SubqueryScan) &&
		gp_slice_cte_join_has_subplan(((SubqueryScan *) plan)->subplan))
		return true;
	if (IsA(plan, Append))
	{
		foreach_ptr(Plan, child, ((Append *) plan)->appendplans)
			if (gp_slice_cte_join_has_subplan(child))
				return true;
	}
	if (IsA(plan, MergeAppend))
	{
		foreach_ptr(Plan, child, ((MergeAppend *) plan)->mergeplans)
			if (gp_slice_cte_join_has_subplan(child))
				return true;
	}
	return false;
}

/* The variables of the scan of the CTE name the columns of the slice */
typedef struct GpCteJoinQual
{
	Plan	   *join;			/* the plan of the join, for the search */
	Index		cterti;			/* the number of the CTE in the statement */
	bool		ok;
} GpCteJoinQual;

static Node *
gp_slice_cte_join_qual_var(Node *node, void *context)
{
	GpCteJoinQual *ctx = context;

	if (node == NULL)
		return NULL;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;
		ListCell   *lc;

		if (var->varno != ctx->cterti || var->varlevelsup != 0)
			return node;
		foreach(lc, ctx->join->targetlist)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);
			Index		rti;
			AttrNumber	attno;

			if (gp_slice_base_column(ctx->join, tle, &rti, &attno) &&
				rti == var->varno && attno == var->varattno)
				return (Node *) makeVar(INDEX_VAR, tle->resno,
										var->vartype, var->vartypmod,
										var->varcollid, 0);
		}
		ctx->ok = false;
		return node;
	}
	return expression_tree_mutator(node, gp_slice_cte_join_qual_var, context);
}

/* The two leaves of the FROM of a join of one CTE and one table */
typedef struct GpCteJoinSides
{
	Index		cterti;			/* the RT index of the CTE */
	Index		tableti;		/* the RT index of the table */
} GpCteJoinSides;

/* A grouping column of the CTE equated with a column of the table */
typedef struct GpCteJoinPair
{
	Index		resno;			/* the position of the column in the CTE */
	AttrNumber	groupattno;		/* the column of the table of the CTE */
	AttrNumber	tableattno;		/* the column of the table of the join */
	Oid			type;			/* the common type of the two columns */
} GpCteJoinPair;

/*
 * The column of the table of the CTE that one output column of the CTE
 * comes from.  A grouping column of this PostgreSQL names the grouping
 * itself, whose expressions carry the columns of the table
 */
static Var *
gp_slice_cte_join_group_var(Query *ctequery, TargetEntry *tle)
{
	Var		   *var;
	RangeTblEntry *rte;

	if (!IsA(tle->expr, Var) || ((Var *) tle->expr)->varlevelsup != 0)
		return NULL;
	var = (Var *) tle->expr;
	if (var->varattno <= 0 || var->varno > list_length(ctequery->rtable))
		return NULL;
	rte = rt_fetch(var->varno, ctequery->rtable);
	if (rte->rtekind == RTE_GROUP)
	{
		Node	   *expr;

		if (var->varattno > list_length(rte->groupexprs))
			return NULL;
		expr = list_nth(rte->groupexprs, var->varattno - 1);
		if (!IsA(expr, Var))
			return NULL;
		var = (Var *) expr;
	}
	if (var->varlevelsup != 0 || var->varattno <= 0 ||
		var->varno > list_length(ctequery->rtable))
		return NULL;
	rte = rt_fetch(var->varno, ctequery->rtable);
	if (rte->rtekind != RTE_RELATION)
		return NULL;
	return var;
}

/*
 * Collect the equalities of a CTE column with a column of the table, at the
 * top of an AND or below it.  Every equality of other kinds stays out
 */
static void
gp_slice_cte_join_pairs(Node *qual, GpCteJoinSides *sides, Query *ctequery,
						List **pairs)
{
	OpExpr	   *op;
	Var		   *ctevar;
	Var		   *tablevar;
	TargetEntry *tle;
	Var		   *groupvar;
	GpCteJoinPair *pair;

	if (qual == NULL)
		return;
	if (IsA(qual, BoolExpr) && ((BoolExpr *) qual)->boolop == AND_EXPR)
	{
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) qual)->args)
			gp_slice_cte_join_pairs(lfirst(lc), sides, ctequery, pairs);
		return;
	}
	if (!IsA(qual, OpExpr))
		return;
	op = (OpExpr *) qual;
	if (list_length(op->args) != 2 || get_opname(op->opno) == NULL ||
		strcmp(get_opname(op->opno), "=") != 0 ||
		!IsA(linitial(op->args), Var) || !IsA(lsecond(op->args), Var))
		return;
	if (((Var *) linitial(op->args))->varno == sides->cterti &&
		((Var *) lsecond(op->args))->varno == sides->tableti)
	{
		ctevar = (Var *) linitial(op->args);
		tablevar = (Var *) lsecond(op->args);
	}
	else if (((Var *) lsecond(op->args))->varno == sides->cterti &&
			 ((Var *) linitial(op->args))->varno == sides->tableti)
	{
		ctevar = (Var *) lsecond(op->args);
		tablevar = (Var *) linitial(op->args);
	}
	else
		return;
	if (ctevar->varlevelsup != 0 || tablevar->varlevelsup != 0 ||
		ctevar->varattno <= 0 || tablevar->varattno <= 0)
		return;
	tle = get_tle_by_resno(ctequery->targetList, ctevar->varattno);
	if (tle == NULL)
		return;
	groupvar = gp_slice_cte_join_group_var(ctequery, tle);
	if (groupvar == NULL || groupvar->vartype != tablevar->vartype)
		return;
	pair = palloc0(sizeof(GpCteJoinPair));
	pair->resno = tle->resno;
	pair->groupattno = groupvar->varattno;
	pair->tableattno = tablevar->varattno;
	pair->type = tablevar->vartype;
	*pairs = lappend(*pairs, pair);
}

/*
 * Whether every grouping column of the CTE is a column of its answer
 * equated with a column of the table, and none of the pairs repeats a
 * column of the table.  The keys of the table side and the grouping
 * columns of the table of the CTE, both in the order of the grouping, go
 * out for the pulls of the two sides by the hash of their columns
 */
static bool
gp_slice_cte_join_keys(Query *ctequery, List *pairs, AttrNumber **tablekeys,
					   AttrNumber **groupkeys)
{
	AttrNumber *keyatts;
	AttrNumber *groupatts;
	int			nkeys = list_length(ctequery->groupClause);
	int			i = 0;

	if (nkeys == 0 || list_length(pairs) < nkeys)
		return false;
	keyatts = palloc_array(AttrNumber, nkeys);
	groupatts = palloc_array(AttrNumber, nkeys);
	foreach_node(SortGroupClause, sc, ctequery->groupClause)
	{
		TargetEntry *tle = get_sortgroupclause_tle(sc, ctequery->targetList);
		Var		   *groupvar;
		GpCteJoinPair *found = NULL;
		ListCell   *lc2;

		if (tle->resjunk)
			return false;
		groupvar = gp_slice_cte_join_group_var(ctequery, tle);
		if (groupvar == NULL || !gp_slice_hashable(groupvar->vartype))
			return false;
		foreach(lc2, pairs)
		{
			GpCteJoinPair *pair = lfirst(lc2);

			if (pair->resno == tle->resno)
			{
				found = pair;
				break;
			}
		}
		if (found == NULL || !gp_slice_hashable(found->type) ||
			found->groupattno != groupvar->varattno)
			return false;
		for (int j = 0; j < i; j++)
			if (keyatts[j] == found->tableattno)
				return false;
		keyatts[i] = found->tableattno;
		groupatts[i] = groupvar->varattno;
		i++;
	}
	if (tablekeys != NULL)
		*tablekeys = keyatts;
	if (groupkeys != NULL)
		*groupkeys = groupatts;
	return true;
}

/* The two leaves of the FROM: one CTE and one table, joined or comma-joined */
static bool
gp_slice_cte_join_leaves(Query *parse, GpCteJoinSides *sides)
{
	FromExpr   *from = (FromExpr *) parse->jointree;
	List	   *leaves = NIL;
	ListCell   *lc;

	sides->cterti = 0;
	sides->tableti = 0;
	if (!IsA(parse->jointree, FromExpr))
		return false;
	if (list_length(from->fromlist) == 1 && IsA(linitial(from->fromlist), JoinExpr))
	{
		JoinExpr   *join = linitial_node(JoinExpr, from->fromlist);

		if (!IsA(join->larg, RangeTblRef) || !IsA(join->rarg, RangeTblRef))
			return false;
		leaves = list_make2(join->larg, join->rarg);
	}
	else if (list_length(from->fromlist) == 2)
		leaves = from->fromlist;
	else
		return false;
	foreach(lc, leaves)
	{
		Index		rti = lfirst_node(RangeTblRef, lc)->rtindex;
		RangeTblEntry *rte = rt_fetch(rti, parse->rtable);

		if (rte->rtekind == RTE_CTE)
		{
			if (sides->cterti != 0)
				return false;
			sides->cterti = rti;
		}
		else if (rte->rtekind == RTE_RELATION)
		{
			if (sides->tableti != 0)
				return false;
			sides->tableti = rti;
		}
		else
			return false;
	}
	return sides->cterti != 0 && sides->tableti != 0;
}

/* Whether the relation keeps row security or inheritance children */
static bool
gp_slice_cte_join_protected(RangeTblEntry *rte)
{
	HeapTuple	tuple;
	Form_pg_class rel;

	if (rte->inh)
		return true;
	tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(rte->relid));
	if (!HeapTupleIsValid(tuple))
		elog(ERROR, "cache lookup failed for relation %u", rte->relid);
	rel = (Form_pg_class) GETSTRUCT(tuple);
	if (rel->relrowsecurity || rel->relforcerowsecurity)
	{
		ReleaseSysCache(tuple);
		return true;
	}
	ReleaseSysCache(tuple);
	return false;
}

/* The relations of the query and of its CTE keep RLS or children */
static bool
gp_slice_cte_join_rls(Query *ctequery, Query *parse)
{
	foreach_node(RangeTblEntry, rte, parse->rtable)
		if (rte->rtekind == RTE_RELATION && gp_slice_cte_join_protected(rte))
			return true;
	foreach_node(RangeTblEntry, rte, ctequery->rtable)
		if (rte->rtekind == RTE_RELATION && gp_slice_cte_join_protected(rte))
			return true;
	return false;
}

/*
 * The join of one aggregate CTE with one hashed table, where every grouping
 * column of the CTE is equated with a column of the table.  The rows of the
 * table move by the hash of those columns under the map of the table of the
 * CTE, and the rows of the table of the CTE move by its grouping columns,
 * so every pair of the join meets on one segment.  A copy of the query is
 * returned for the SQL of the segments, or NULL when it is not such a join
 */
Query *
gp_slice_cte_join_query(Query *parse)
{
	CommonTableExpr *cte;
	Query	   *ctequery;
	RangeTblEntry *rte;
	GpCteJoinSides sides;
	GpPolicy	policy;
	GpPolicy	ctepolicy;
	List	   *pairs = NIL;
	ListCell   *lc;
	bool		covering;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		list_length(parse->cteList) != 1 ||
		parse->hasWindowFuncs || parse->hasAggs ||
		parse->hasTargetSRFs || parse->hasRowSecurity ||
		parse->setOperations != NULL || parse->groupingSets != NIL ||
		parse->distinctClause != NIL || parse->rowMarks != NIL)
		return NULL;
	if (!gp_slice_cte_join_leaves(parse, &sides))
		return NULL;
	cte = linitial_node(CommonTableExpr, parse->cteList);
	if (cte->cterecursive)
		return NULL;
	ctequery = castNode(Query, cte->ctequery);
	if (ctequery->sortClause != NIL || gp_slice_agg_query(ctequery) == NULL)
		return NULL;

	/* The table of the CTE keeps its rows apart, as the motion needs */
	rte = rt_fetch(linitial_node(RangeTblRef,
								 ((FromExpr *) ctequery->jointree)->fromlist)->rtindex,
				   ctequery->rtable);
	if (rte->rtekind != RTE_RELATION || !gp_policy_get(rte->relid, &ctepolicy) ||
		ctepolicy.replicated)
		return NULL;

	/* The table of the join is hashed, as its rows move by the join */
	rte = rt_fetch(sides.tableti, parse->rtable);
	if (!gp_policy_get(rte->relid, &policy) || policy.replicated)
		return NULL;

	/*
	 * A CTE whose grouping covers the key of its table needs no motion and
	 * keeps the locus of the subplan: leave it to the subplan path
	 */
	covering = true;
	for (int i = 0; i < ctepolicy.nkeys && covering; i++)
	{
		bool		grouped = false;

		foreach_node(SortGroupClause, sc, ctequery->groupClause)
		{
			TargetEntry *tle = get_sortgroupclause_tle(sc, ctequery->targetList);
			Var		   *groupvar;

			if (tle->resjunk)
				continue;
			groupvar = gp_slice_cte_join_group_var(ctequery, tle);
			if (groupvar != NULL && groupvar->varattno == ctepolicy.keys[i])
			{
				grouped = true;
				break;
			}
		}
		covering = grouped;
	}
	if (covering)
		return NULL;

	gp_slice_cte_join_pairs((Node *) ((FromExpr *) parse->jointree)->quals,
							&sides, ctequery, &pairs);
	foreach(lc, ((FromExpr *) parse->jointree)->fromlist)
		if (IsA(lfirst(lc), JoinExpr))
			gp_slice_cte_join_pairs(((JoinExpr *) lfirst(lc))->quals, &sides,
									ctequery, &pairs);
	if (!gp_slice_cte_join_keys(ctequery, pairs, NULL, NULL))
		return NULL;
	if (!gp_slice_cte_join_sublinks_ok(parse, sides.cterti))
		return NULL;
	if (gp_dispatch_in_xact())
		return NULL;
	return gp_slice_query_copy(parse);
}

/*
 * Replace the plan of a join of one aggregate CTE with one table by a scan
 * that runs it on the segments: the CTE is computed there by its grouping
 * columns, and the rows of the table move by the equated columns, so every
 * pair of the join meets on one segment.  A kept side of an outer join
 * stays where its rows are; the null-supplying side of a kept CTE is
 * broadcast to every segment.  The sort and the limit of the query stay
 * above the scan
 */
bool
gp_slice_cte_join_plan(Query *original, PlannedStmt *stmt)
{
	Plan	   *parent = NULL;
	Plan	   *plan = stmt->planTree;
	Plan	   *subplan;
	Plan	   *below;
	Plan	   *ctescan = NULL;
	Plan	   *tableplan = NULL;
	Join	   *join;
	Agg		   *agg;
	Query	   *ctequery;
	RangeTblEntry *rte;
	CommonTableExpr *cte;
	GpCteJoinSides sides;
	Index		planrti;
	Index		cteglobal = 0;
	int			nentries;
	int			cteplanid;
	int			nparams = 0;
	int			nqual = 0;
	List	   *ctequal;
	List	   *ctequalm = NIL;
	GpCteJoinQual ctx;
	GpJoinTable	ctetable = {0};
	GpJoinTable	jointable = {0};
	GpPolicy	ctepolicy;
	GpPolicy	policy;
	List	   *pairs = NIL;
	ListCell   *lc;
	AttrNumber *tablekeys;
	AttrNumber *groupkeys;
	int			nkeys;
	bool		sort_above = false;
	bool		cte_kept;

	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit)))
	{
		if (IsA(plan, Sort))
			sort_above = true;
		parent = plan;
		plan = plan->lefttree;
	}
	if (plan == NULL || (!IsA(plan, NestLoop) && !IsA(plan, HashJoin) &&
						 !IsA(plan, MergeJoin)))
	return false;
	join = (Join *) plan;
	if (join->jointype != JOIN_INNER && join->jointype != JOIN_LEFT &&
		join->jointype != JOIN_RIGHT)
	return false;
	/* Non-aggregate plans without a final Sort keep their ordering here */
	if (original->sortClause != NIL && !sort_above)
		return false;
	/*
	 * One side is the scan of the CTE, the other is the gather of the
	 * table.  The build side of a hash join hangs under its Hash
	 */
	{
		Plan	   *left = join->plan.lefttree;
		Plan	   *right = join->plan.righttree;

		if (IsA(left, Hash))
			left = left->lefttree;
		if (IsA(right, Hash))
			right = right->lefttree;
		if (IsA(left, CteScan) && gp_is_gather(right))
		{
			ctescan = left;
			tableplan = right;
			cte_kept = join->jointype == JOIN_LEFT;
		}
		else if (IsA(right, CteScan) && gp_is_gather(left))
		{
			ctescan = right;
			tableplan = left;
			cte_kept = join->jointype == JOIN_RIGHT;
		}
		else
			return false;
	}

	/* The gather scans the table of the query, not another relation */
	rte = rt_fetch(((Scan *) tableplan)->scanrelid, stmt->rtable);
	planrti = 0;
	nentries = 0;
	foreach_node(RangeTblEntry, entry, original->rtable)
	{
		nentries++;
		if (entry->rtekind == RTE_RELATION && entry->relid == rte->relid)
		{
			planrti = nentries;
			break;
		}
	}
	if (planrti == 0)
		return false;
	/* The subplan of the CTE is the aggregate over the gather, as before */
	cteplanid = ((CteScan *) ctescan)->ctePlanId;
	if (cteplanid <= 0 || cteplanid > list_length(stmt->subplans))
		return false;
	subplan = list_nth(stmt->subplans, cteplanid - 1);
	plan = subplan;
	while (plan != NULL && !IsA(plan, Agg))
	{
		if (plan->righttree != NULL)
			return false;
		plan = plan->lefttree;
	}
	if (plan == NULL)
		return false;
	agg = (Agg *) plan;
	below = agg->plan.lefttree;
	while (below != NULL && (IsA(below, Sort) || IsA(below, IncrementalSort)))
		below = below->lefttree;
	if (below == NULL || !gp_is_gather(below))
		return false;
	/*
	 * The quals of the scan of the CTE hold the Params of the init plans,
	 * and their columns are the columns of the answer of the CTE
	 */
	ctequal = ((CteScan *) ctescan)->scan.plan.qual;
	if (ctequal != NIL)
	{
		TargetEntry *tle = linitial(((CteScan *) ctescan)->scan.plan.targetlist);

		if (tle == NULL || !IsA(tle->expr, Var))
			return false;
		cteglobal = ((Var *) tle->expr)->varno;
	}

	/* The analysis of the query, the same the eligibility went through */
	cte = linitial_node(CommonTableExpr, original->cteList);
	ctequery = castNode(Query, cte->ctequery);
	if (!gp_slice_cte_join_leaves(original, &sides))
		return false;
	if (sides.tableti != planrti)
		return false;
	rte = rt_fetch(sides.tableti, original->rtable);
	if (!gp_policy_get(rte->relid, &policy))
		return false;
	ctetable.rti = linitial_node(RangeTblRef,
								 ((FromExpr *) ctequery->jointree)->fromlist)->rtindex;
	rte = rt_fetch(ctetable.rti, ctequery->rtable);
	if (rte->rtekind != RTE_RELATION ||
		!gp_policy_get(rte->relid, &ctepolicy))
		return false;
	ctetable.query = ctequery;
	ctetable.policy = ctepolicy;
	jointable.rti = sides.tableti;
	jointable.query = original;
	jointable.policy = policy;

	gp_slice_cte_join_pairs((Node *) ((FromExpr *) original->jointree)->quals,
							&sides, ctequery, &pairs);
	foreach(lc, ((FromExpr *) original->jointree)->fromlist)
		if (IsA(lfirst(lc), JoinExpr))
			gp_slice_cte_join_pairs(((JoinExpr *) lfirst(lc))->quals, &sides,
									ctequery, &pairs);
	if (!gp_slice_cte_join_keys(ctequery, pairs, &tablekeys, &groupkeys))
		return false;
	nkeys = list_length(ctequery->groupClause);

	/*
	 * The grouping columns of the plan name the columns of the table of the
	 * CTE: the same columns the analysis found, in the same order
	 */
	for (int i = 0; i < nkeys; i++)
	{
		TargetEntry *tle = list_nth(below->targetlist, agg->grpColIdx[i] - 1);
		Var		   *var;

		if (!IsA(tle->expr, Var) || ((Var *) tle->expr)->varattno <= 0)
			return false;
		var = (Var *) tle->expr;

		/* The plan groups by the same column the analysis found */
		if (var->varattno != groupkeys[i])
			return false;
	}

	/*
	 * Every sublink of the query became an InitPlan above the scan of the
	 * CTE.  The Params of the init plans sit in the quals of that scan
	 * alone, and their filter moves onto the replacement: the share of the
	 * CTE that the segments answer knows nothing of the whole
	 */
	if (original->hasSubLinks)
	{
		if (gp_slice_cte_join_has_subplan(stmt->planTree))
			return false;
		foreach_node(SubPlan, ip, stmt->planTree->initPlan)
		{
			Plan	   *sub;

			/*
			 * The list keeps a record of the CTE itself: its subplan is
			 * materialized at the start, and the answer of the segments
			 * replaces it below
			 */
			if (ip->plan_id == cteplanid)
				continue;
			if (ip->plan_id <= 0 || ip->plan_id > list_length(stmt->subplans))
				return false;
			sub = list_nth(stmt->subplans, ip->plan_id - 1);
			if (!IsA(sub, Agg))
				return false;
			if (((Agg *) sub)->plan.lefttree == NULL ||
				!IsA(((Agg *) sub)->plan.lefttree, CteScan) ||
				((CteScan *) ((Agg *) sub)->plan.lefttree)->ctePlanId != cteplanid)
				return false;
		}
		gp_slice_cte_join_param_count(stmt->planTree, &nparams);
		gp_slice_cte_join_param_count_exprs((Node *) ctequal, &nqual);
		if (nqual == 0 || nparams != nqual)
			return false;
		/* The columns the filter names must come out of the join */
		ctx.join = &join->plan;
		ctx.cterti = cteglobal;
		ctx.ok = true;
		ctequalm = (List *) gp_slice_cte_join_qual_var((Node *) copyObject(ctequal),
													   &ctx);
		if (!ctx.ok)
			return false;
		/* The segments answer the join without the sublinks of the query */
		original->jointree->quals = gp_slice_cte_join_strip(
			original->jointree->quals);
		if (gp_slice_cte_join_has_sublink((Node *) original, NULL))
			return false;
	}

	/*
	 * The table of the CTE moves by its grouping columns under the map of
	 * the side that keeps its rows.  An inner join keeps the CTE and moves
	 * the rows of the table by the hash of the equated columns under the
	 * same map, so every pair meets on one segment
	 */
	if (join->jointype == JOIN_INNER || cte_kept)
	{
		if (!gp_slice_redistribute_rte_keys(original, &ctetable, &ctetable,
											false, nkeys, groupkeys,
											NULL, false, 0, 0))
			return false;
		if (join->jointype == JOIN_INNER)
		{
			/*
			 * The rows of the table move by the hash of the equated
			 * columns under the same map, so every pair meets
			 */
			if (!gp_slice_redistribute_rte_keys(original, &ctetable, &jointable,
												false, nkeys, tablekeys,
												NULL, false, 0, 0))
			return false;		}
		else
		{
			/*
			 * A kept CTE holds every unmatched group of its own: the
			 * null-supplying table broadcasts to every segment
			 */
			if (!gp_slice_redistribute_rte_keys(original, &ctetable, &jointable,
												true, policy.nkeys, policy.keys,
												NULL, false, 0, 0))
			return false;		}
	}
	else
	{
		/*
		 * The table keeps its rows, and the CTE meets it where it stands.
		 * That is only possible when the key of the distribution of the
		 * table is the equated columns themselves.  Over any other key
		 * the rows of the table move by the equated columns instead, the
		 * way an inner join moves them: a kept row then stands beside its
		 * partner, or alone, with the columns of the CTE null
		 */
		bool		stationary = policy.nkeys == nkeys;

		for (int i = 0; stationary && i < nkeys; i++)
			stationary = policy.keys[i] == tablekeys[i];
		if (stationary)
		{
			if (!gp_slice_redistribute_rte_keys(original, &jointable, &ctetable,
												false, nkeys, groupkeys,
												NULL, false, 0, 0))
			return false;		}
		else
		{
			if (!gp_slice_redistribute_rte_keys(original, &ctetable, &ctetable,
												false, nkeys, groupkeys,
		NULL, false, 0, 0))
				return false;
			if (!gp_slice_redistribute_rte_keys(original, &ctetable, &jointable,
												false, nkeys, tablekeys,
												NULL, false, 0, 0))
			return false;		}
	}

	/* The columns the segments return are the target list of the join */
	if (list_length(join->plan.targetlist) != list_length(original->targetList))
		return false;
	{
		CustomScan *cscan = gp_slice_make(&join->plan, original, false, true,
										  original->sortClause);

		/*
		 * The tables of the CTE hide from the walk of gp_slice_autonomous:
		 * keep such a slice on libpq, whose connections see the policies
		 */
		if (gp_slice_cte_join_rls(ctequery, original))
			lfourth(cscan->custom_private) = makeBoolean(false);

		/*
		 * The filter of the init plans carries onto the replacement: the
		 * answer of the join holds every pair, and the query above keeps
		 * only the pairs of the whole answer of the CTE
		 */
		if (ctequalm != NIL)
			cscan->scan.plan.qual = ctequalm;

		/*
		 * The init plans hang on the node of the join: carry them onto
		 * the replacement, whose filter reads their answers
		 */
		cscan->scan.plan.initPlan = join->plan.initPlan;
		join->plan.initPlan = NIL;

		if (parent == NULL)
			stmt->planTree = &cscan->scan.plan;
		else
			parent->lefttree = &cscan->scan.plan;
	}

	/*
	 * The scan of the CTE reads the subplan: answer it from the segments
	 * as well, whose query of the CTE carries the pull already
	 */
	if (original->hasSubLinks &&
		!gp_slice_cte_agg_replace(ctequery, stmt, cteplanid, NULL, agg,
								  false, true))
	return false;
	stmt->parallelModeNeeded = false;
	return true;
}


/*
 * Whether an aggregate of one table can run on the segments.  A replicated
 * table is answered by one of them.  A hash table answers locally when the
 * grouping covers its distribution key.  Otherwise its rows move by the
 * grouping columns, provided they are plain columns of the table: every group
 * then lands on one segment, which computes the whole aggregate
 */
static bool
gp_slice_agg_locus(Query *original, Agg *agg, Plan *below,
				   bool *replicated, bool *motion, GpLocus *locus)
{
	RangeTblRef *ref;
	RangeTblEntry *rte;
	GpJoinTable *table;
	AttrNumber *keyatts;

	*locus = gp_locus_make(GP_LOCUS_COORDINATOR);
	*replicated = false;
	*motion = false;
	if (!IsA(original->jointree, FromExpr) ||
		list_length(original->jointree->fromlist) != 1 ||
		!IsA(linitial(original->jointree->fromlist), RangeTblRef))
		return false;
	ref = linitial_node(RangeTblRef, original->jointree->fromlist);
	rte = rt_fetch(ref->rtindex, original->rtable);
	if (rte->rtekind != RTE_RELATION)
		return false;

	table = palloc0(sizeof(GpJoinTable));
	table->rti = ref->rtindex;
	if (!gp_policy_get(rte->relid, &table->policy))
		return false;
	*locus = gp_locus_policy(&table->policy);
	if (table->policy.replicated)
	{
		*replicated = true;
		return true;
	}

	if (gp_locus_grouped(*locus, agg, below))
	{
		*locus = gp_locus_project(&agg->plan, *locus);
		return true;
	}
	if (agg->numCols == 0 || gp_dispatch_in_xact())
		return false;

	/* Move every row by all the grouping columns instead */
	keyatts = palloc_array(AttrNumber, agg->numCols);
	for (int i = 0; i < agg->numCols; i++)
	{
		TargetEntry *tle = list_nth(below->targetlist, agg->grpColIdx[i] - 1);
		Var		   *var;

		if (!IsA(tle->expr, Var))
			return false;
		var = (Var *) tle->expr;
		if (var->varattno <= 0 || !gp_slice_hashable(var->vartype))
			return false;
		keyatts[i] = var->varattno;
	}
	if (!gp_slice_redistribute_rte_keys(original, table, table, false,
										agg->numCols, keyatts, NULL, false, 0, 0))
		return false;
	locus->colocation_id = table->policy.colocation_id;
	locus->nkeys = agg->numCols;
	locus->keys = keyatts;
	*locus = gp_locus_project(&agg->plan, *locus);
	*motion = true;
	return true;
}

/*
 * Rewrite the source of INSERT INTO a hashed table SELECT direct columns of
 * one hashed table into a pull by the target's distribution key.  Every
 * segment then inserts only the rows that belong to it.  Expressions and
 * defaults stay on the coordinator: functions and sequences must keep their
 * current meaning, and peer connections cannot see earlier writes
 */
bool
gp_slice_insert_motion(Query *parse, bool *motion)
{
	RangeTblEntry *target;
	RangeTblEntry *source;
	RangeTblRef *ref;
	Relation	target_rel;
	Relation	source_rel;
	Query	   *motion_query = parse;
	Index		outer_rti;
	GpJoinTable stay = {0};
	GpJoinTable move = {0};
	GpLocus	source_locus;
	GpLocus	target_locus;
	AttrNumber *keyatts;
	AttrNumber *sourceatts;
	Bitmapset  *needed = NULL;
	int			natts;

	if (!IsUnderPostmaster || parse->commandType != CMD_INSERT ||
		gp_dispatch_in_xact())
		return false;
	if (parse->resultRelation <= 0 || parse->hasSubLinks ||
		parse->hasAggs || parse->hasWindowFuncs || parse->hasTargetSRFs ||
		parse->hasRowSecurity || parse->setOperations != NULL ||
		parse->cteList != NIL || parse->groupClause != NIL ||
		parse->groupingSets != NIL || parse->distinctClause != NIL ||
		parse->sortClause != NIL || parse->limitCount != NULL ||
		parse->limitOffset != NULL || parse->rowMarks != NIL)
		return false;
	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef) ||
		parse->jointree->quals != NULL)
		return false;

	target = rt_fetch(parse->resultRelation, parse->rtable);
	if (target->rtekind != RTE_RELATION ||
		!gp_policy_get(target->relid, &stay.policy))
		return false;
	if (stay.policy.replicated)
		return false;
	stay.rti = parse->resultRelation;
	ref = linitial_node(RangeTblRef, parse->jointree->fromlist);
	outer_rti = ref->rtindex;
	source = rt_fetch(outer_rti, parse->rtable);
	if (source->rtekind == RTE_SUBQUERY)
	{
		motion_query = source->subquery;
		if (motion_query == NULL || motion_query->hasSubLinks ||
			motion_query->hasAggs || motion_query->hasWindowFuncs ||
			motion_query->hasTargetSRFs || motion_query->hasRowSecurity ||
			motion_query->setOperations != NULL || motion_query->cteList != NIL ||
			motion_query->groupClause != NIL || motion_query->groupingSets != NIL ||
			motion_query->distinctClause != NIL || motion_query->sortClause != NIL ||
			motion_query->limitCount != NULL || motion_query->limitOffset != NULL ||
			motion_query->rowMarks != NIL)
			return false;
		if (!IsA(motion_query->jointree, FromExpr) ||
			list_length(motion_query->jointree->fromlist) != 1 ||
			!IsA(linitial(motion_query->jointree->fromlist), RangeTblRef) ||
			motion_query->jointree->quals != NULL)
			return false;
		ref = linitial_node(RangeTblRef, motion_query->jointree->fromlist);
		source = rt_fetch(ref->rtindex, motion_query->rtable);
	}
	if (source->rtekind != RTE_RELATION ||
		!gp_policy_get(source->relid, &move.policy) || move.policy.replicated)
		return false;
	move.rti = ref->rtindex;
	source_locus = gp_locus_policy(&move.policy);
	target_locus = gp_locus_policy(&stay.policy);

	target_rel = table_open(target->relid, AccessShareLock);
	source_rel = table_open(source->relid, AccessShareLock);
	natts = RelationGetDescr(target_rel)->natts;
	if (list_length(parse->targetList) != natts)
		goto unsupported;
	keyatts = palloc_array(AttrNumber, stay.policy.nkeys);
	sourceatts = palloc_array(AttrNumber, natts);
	if (motion_query != parse)
	{
		foreach_node(TargetEntry, inner_tle, motion_query->targetList)
		{
			Var		   *inner_var;

			if (inner_tle->resjunk || !IsA(inner_tle->expr, Var))
				goto unsupported;
			inner_var = (Var *) inner_tle->expr;
			if (inner_var->varno != move.rti || inner_var->varattno <= 0)
				goto unsupported;
		}
	}
	for (int attno = 1; attno <= natts; attno++)
	{
		TargetEntry *tle = get_tle_by_resno(parse->targetList, attno);
		Var		   *var;

		if (tle == NULL || tle->resjunk || !IsA(tle->expr, Var))
			goto unsupported;
		var = (Var *) tle->expr;
		if (var->varno != outer_rti || var->varattno <= 0)
			goto unsupported;
		sourceatts[attno - 1] = var->varattno;
		if (motion_query != parse)
		{
			TargetEntry *inner_tle = get_tle_by_resno(motion_query->targetList,
													  var->varattno);
			Var		   *inner_var;

			if (inner_tle == NULL || inner_tle->resjunk ||
				!IsA(inner_tle->expr, Var))
				goto unsupported;
			inner_var = (Var *) inner_tle->expr;
			if (inner_var->varno != move.rti || inner_var->varattno <= 0)
				goto unsupported;
			sourceatts[attno - 1] = inner_var->varattno;
		}
		needed = bms_add_member(needed, sourceatts[attno - 1]);
	}
	for (int i = 0; i < stay.policy.nkeys; i++)
	{
		if (get_atttype(target->relid, stay.policy.keys[i]) !=
			get_atttype(source->relid, sourceatts[stay.policy.keys[i] - 1]))
			goto unsupported;
		keyatts[i] = sourceatts[stay.policy.keys[i] - 1];
	}
	/* The source is already colocated with the target only by every key */
	*motion = false;
	if (source_locus.colocation_id != target_locus.colocation_id ||
		source_locus.nkeys != target_locus.nkeys)
		*motion = true;
	for (int i = 0; i < stay.policy.nkeys && !*motion; i++)
		if (sourceatts[stay.policy.keys[i] - 1] != source_locus.keys[i])
			*motion = true;
	table_close(target_rel, AccessShareLock);
	table_close(source_rel, AccessShareLock);

	if (!*motion)
		return true;
	return gp_slice_redistribute_rte_keys(motion_query, &stay, &move, false,
										  stay.policy.nkeys, keyatts, needed, true, 0, 0);

unsupported:
	table_close(target_rel, AccessShareLock);
	table_close(source_rel, AccessShareLock);
	return false;
}

/*
 * Whether every join of the tree is inner.  An outer join below an inner
 * root also makes an N-way motion unsafe
 */
static bool
gp_slice_join_all_inner(Node *node)
{
	JoinExpr   *join;
	ListCell   *lc;

	if (IsA(node, RangeTblRef))
		return true;
	if (IsA(node, FromExpr))
	{
		/* The planner pulls a subquery up in place, FromExpr and all */
		foreach(lc, ((FromExpr *) node)->fromlist)
		{
			if (!gp_slice_join_all_inner(lfirst(lc)))
				return false;
		}
		return true;
	}
	if (!IsA(node, JoinExpr))
		return false;
	join = (JoinExpr *) node;
	return join->jointype == JOIN_INNER &&
		gp_slice_join_all_inner(join->larg) &&
		gp_slice_join_all_inner(join->rarg);
}

static bool
gp_slice_join_all_inner_from(Query *parse)
{
	ListCell   *lc;

	foreach(lc, parse->jointree->fromlist)
	{
		if (!gp_slice_join_all_inner(lfirst(lc)))
			return false;
	}
	return true;
}

/*
 * Whether every join of the fromlist tree has the jointype: the level is
 * a chain of one kind of an outer join, so one side of its rule decides
 * the motions of the whole level
 */
static bool
gp_slice_join_all_same_type(Node *node, JoinType *type)
{
	JoinExpr   *join;

	if (IsA(node, RangeTblRef))
		return true;
	if (!IsA(node, JoinExpr))
		return false;
	join = (JoinExpr *) node;
	return join->jointype == *type &&
		gp_slice_join_all_same_type(join->larg, type) &&
		gp_slice_join_all_same_type(join->rarg, type);
}

/*
 * Whether the motions of a derived join are worth their launches.  A join
 * whose tables are all colocated moves nothing, and joins of six tables or
 * fewer keep the size of their answer from the pull launches.  A
 * bigger join that moves tables launches a worker of every moved table on
 * every segment, and one launch costs the time of a local join of about a
 * hundred thousand rows (measured: a tiny eight-table join took 98 seconds
 * distributed against 0.15 seconds local).  Tables of an unknown size count
 * as unaffordable, for the fallback always gives a right answer.
 */
#define GP_MOTION_LAUNCH_ROWS 100000.0

static bool
gp_slice_join_motion_affordable(Query *parse, List *tables, List *conds)
{
	double		local_rows = 0;
	int			nmoved = 0;
	int			nsegments;
	GpSegment  *segments;
	ListCell   *lc;

	if (list_length(tables) <= 6)
		return true;
	if (gp_slice_join_colocated(parse, tables, conds))
		return true;

	nsegments = gp_segments_get(&segments);
	pfree(segments);
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);
		double		table_rows;

		if (table->policy.replicated)
			continue;
		nmoved++;
		if (!gp_slice_join_rows(parse, table, &table_rows))
			return false;
		local_rows += table_rows;
	}
	if (nmoved == 0 || nsegments == 0)
		return true;
	return local_rows >=
		(double) nmoved * (double) nsegments * GP_MOTION_LAUNCH_ROWS;
}

/* Whether the join tree of the query references the range table entry */
static bool
gp_slice_join_tree_refs(Node *node, Index rti)
{
	ListCell   *lc;

	if (node == NULL)
		return false;
	if (IsA(node, RangeTblRef))
		return ((RangeTblRef *) node)->rtindex == rti;
	if (IsA(node, FromExpr))
	{
		foreach(lc, ((FromExpr *) node)->fromlist)
		{
			if (gp_slice_join_tree_refs(lfirst(lc), rti))
				return true;
		}
		return false;
	}
	if (IsA(node, JoinExpr))
		return gp_slice_join_tree_refs(((JoinExpr *) node)->larg, rti) ||
			gp_slice_join_tree_refs(((JoinExpr *) node)->rarg, rti);
	if (IsA(node, SetOperationStmt))
		return gp_slice_join_tree_refs(((SetOperationStmt *) node)->larg, rti) ||
			gp_slice_join_tree_refs(((SetOperationStmt *) node)->rarg, rti);
	return false;
}

/* Whether the node of the join tree references a subquery of the fromlist */
static bool
gp_slice_join_tree_subquery(Node *node, Query *parse)
{
	ListCell   *lc;

	if (node == NULL)
		return false;
	if (IsA(node, RangeTblRef))
	{
		RangeTblEntry *rte = rt_fetch(((RangeTblRef *) node)->rtindex,
									  parse->rtable);

		return rte->rtekind == RTE_SUBQUERY;
	}
	if (IsA(node, FromExpr))
	{
		foreach(lc, ((FromExpr *) node)->fromlist)
		{
			if (gp_slice_join_tree_subquery(lfirst(lc), parse))
				return true;
		}
		return false;
	}
	if (IsA(node, JoinExpr))
		return gp_slice_join_tree_subquery(((JoinExpr *) node)->larg, parse) ||
			gp_slice_join_tree_subquery(((JoinExpr *) node)->rarg, parse);
	return false;
}

/*
 * Whether a subquery of the fromlist stands in the join tree of the
 * query: the planner pulls a subquery up in place, and the entry of its
 * range table outlives the reference to it
 */
static bool
gp_slice_join_derived(Query *parse)
{
	return gp_slice_join_tree_subquery((Node *) parse->jointree, parse);
}

/* Whether the tree references a subquery that is no table of the join */
static bool
gp_slice_join_tree_real_derived(Node *node, Query *parse, List *tables)
{
	ListCell   *lc;

	if (node == NULL)
		return false;
	if (IsA(node, RangeTblRef))
	{
		Index		rti = ((RangeTblRef *) node)->rtindex;
		RangeTblEntry *rte = rt_fetch(rti, parse->rtable);
		ListCell   *lt;

		if (rte->rtekind != RTE_SUBQUERY)
			return false;
		foreach(lt, tables)
		{
			GpJoinTable *table = lfirst(lt);

			if (table->depth == 0 && table->rti == rti)
				return false;
			/* a table of the join, no derived level */
		}
		return true;
	}
	if (IsA(node, FromExpr))
	{
		foreach(lc, ((FromExpr *) node)->fromlist)
			if (gp_slice_join_tree_real_derived(lfirst(lc), parse, tables))
				return true;
		return false;
	}
	if (IsA(node, JoinExpr))
		return gp_slice_join_tree_real_derived(((JoinExpr *) node)->larg,
											   parse, tables) ||
			gp_slice_join_tree_real_derived(((JoinExpr *) node)->rarg,
											parse, tables);
	return false;
}

/*
 * Whether a subquery of the fromlist stands in the join tree of the
 * query and is no table of the join itself: a synthetic table of a
 * UNION ALL is a subquery the machinery of the join reads as a table,
 * and it is no derived level of its own
 */
static bool
gp_slice_join_derived_excluding_synthetic(Query *parse, List *tables)
{
	if (!gp_slice_join_derived(parse))
		return false;
	return gp_slice_join_tree_real_derived((Node *) parse->jointree, parse,
										   tables);
}

/* The mixed kind of the outer joins of a level, declared below */
static bool gp_slice_join_outer_mixed(Node *node, bool *outer, bool *mixed);

/*
 * Whether the level of the query mixes the kinds of its outer joins: it
 * answers whole on one segment, where every table of it comes whole
 * beside the rest, the derived tables of the level among them -- their
 * own tables come whole there too, and the subquery replays beside them
 */
static bool
gp_slice_join_outer_mixed_level(Query *parse)
{
	bool		outer = false;
	bool		mixed = false;

	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), JoinExpr))
		return false;
	gp_slice_join_outer_mixed(linitial(parse->jointree->fromlist),
							  &outer, &mixed);
	return mixed;
}

static bool
gp_slice_join_all_inner_levels(List *tables)
{
	List	   *queries = NIL;
	ListCell   *lc;

	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (!list_member_ptr(queries, table->query))
			queries = lappend(queries, table->query);
	}
	foreach(lc, queries)
	{
		if (!gp_slice_join_all_inner_from(lfirst(lc)))
			return false;
	}
	return true;
}

/*
 * The stationary side of a join the sublinks drive alone: the fromlist
 * keeps one table of its own, and the sublinks are semi, anti or scalar
 * over other tables.  The rows of the answer are the rows of that table,
 * so it partitions the answer and must stay, while every table of a
 * sublink must be whole on every segment.  A derived table of the fromlist
 * keeps the table of its own fromlist below
 */
static GpJoinTable *
gp_slice_join_kept_side(Query *original, List *tables)
{
	RangeTblRef *ref;
	RangeTblEntry *rte;
	ListCell   *lc;

	if (!IsA(original->jointree, FromExpr) ||
		list_length(original->jointree->fromlist) != 1 ||
		!IsA(linitial(original->jointree->fromlist), RangeTblRef))
		return NULL;
	ref = linitial_node(RangeTblRef, original->jointree->fromlist);
	rte = rt_fetch(ref->rtindex, original->rtable);
	while (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL)
	{
		Query	   *subquery = rte->subquery;

		if (!IsA(subquery->jointree, FromExpr) ||
			list_length(subquery->jointree->fromlist) != 1 ||
			!IsA(linitial(subquery->jointree->fromlist), RangeTblRef))
			return NULL;
		ref = linitial_node(RangeTblRef, subquery->jointree->fromlist);
		rte = rt_fetch(ref->rtindex, subquery->rtable);
	}
	if (rte->rtekind != RTE_RELATION)
		return NULL;
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (table->rti == ref->rtindex && !table->policy.replicated &&
			table->policy.colocation_id != 0)
			return table;
	}
	return NULL;
}

/*
 * The table at the leftmost leaf of a join tree, when every join of the
 * path to it keeps the rows of its left side: an inner join or a LEFT
 * join.  A FULL or a RIGHT join of the path would keep rows of another
 * side, which the leftmost leaf does not partition
 */
static bool
gp_slice_join_left_leaf(Node *node, Index *rti)
{
	JoinExpr   *join;

	if (IsA(node, RangeTblRef))
	{
		*rti = ((RangeTblRef *) node)->rtindex;
		return true;
	}
	if (!IsA(node, JoinExpr))
		return false;
	join = (JoinExpr *) node;
	if (join->jointype != JOIN_INNER && join->jointype != JOIN_LEFT)
		return false;
	return gp_slice_join_left_leaf(join->larg, rti);
}

/* Whether the tree keeps a LEFT join somewhere */
static bool
gp_slice_join_has_left(Node *node)
{
	JoinExpr   *join;

	if (!IsA(node, JoinExpr))
		return false;
	join = (JoinExpr *) node;
	if (join->jointype == JOIN_LEFT)
		return true;
	return gp_slice_join_has_left(join->larg) ||
		gp_slice_join_has_left(join->rarg);
}

/*
 * Whether the tree keeps an outer join beside a join of another kind: a
 * level the one-kind chain and the flat path of the leftmost table refuse
 * is such a level.  It still answers whole on one segment, where every
 * table comes whole and the joins replay the way they ran here
 */
static bool
gp_slice_join_outer_mixed(Node *node, bool *outer, bool *mixed)
{
	JoinExpr   *join;

	if (!IsA(node, JoinExpr))
		return false;
	join = (JoinExpr *) node;
	if (join->jointype == JOIN_INNER)
	{
		if (*outer)
			*mixed = true;
	}
	else
	{
		if (*outer)
			*mixed = true;
		*outer = true;
	}
	return *mixed ||
		gp_slice_join_outer_mixed(join->larg, outer, mixed) ||
		gp_slice_join_outer_mixed(join->rarg, outer, mixed);
}

/*
 * The kept table of a level of a multiway join: every join of the level
 * keeps the rows of the leftmost table of the tree -- an inner join keeps
 * the pairs, a LEFT join keeps its left side, and a semi, an anti or a
 * scalar sublink filters the rows of the level or hangs a value on them.
 * The leftmost table partitions the answer and stays; every other table
 * of the level must be whole on every segment: a null-supplying side of
 * an outer join cannot join by a key, for rows without a partner are
 * kept, and a table joined to the null-extended rows of the tree cannot
 * cut its answer to a share either.  The joins of a whole side of the
 * tree replay per segment over the broadcast tables the way they ran on
 * the coordinator
 */
static GpJoinTable *
gp_slice_join_flat_outer(Query *parse, List *tables)
{
	Node	   *leaf;
	Index		rti = 0;
	ListCell   *lc;

	/*
	 * The joins of two tables and the levels of inner joins alone keep
	 * their own paths: the smaller side stays and a component of one
	 * colocation group keeps its tables
	 */
	if (list_length(tables) < 3 || gp_slice_join_derived(parse) ||
		!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) < 1)
		return NULL;
	leaf = linitial(parse->jointree->fromlist);
	if (!IsA(leaf, JoinExpr))
		return NULL;
	if (!gp_slice_join_has_left(leaf))
		return NULL;
	if (!gp_slice_join_left_leaf(leaf, &rti))
		return NULL;
	for (lc = lnext(parse->jointree->fromlist,
					list_head(parse->jointree->fromlist));
		 lc != NULL;
		 lc = lnext(parse->jointree->fromlist, lc))
		if (!IsA(lfirst(lc), RangeTblRef))
			return NULL;
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (table->rti == rti && table->depth == 0 &&
			!table->policy.replicated &&
			table->policy.colocation_id != 0)
			return table;
	}
	return NULL;
}

/*
 * Move the sides of a join of colocation groups.  An inner join moves every
 * table of another group by the hash of its key under the map of the first.
 * An outer join of two tables broadcasts its null-supplying side instead.  A
 * full join broadcasts both sides and runs on one segment, as either side can
 * have an unmatched row.  A join the sublinks drive alone keeps the table of
 * the fromlist and broadcasts every table of a sublink whole: the rows of
 * the answer are the rows of the kept table, so they partition the answer,
 * and a kept side broadcast instead would answer one kept row on every
 * segment that misses a partner of it locally, and the answer would repeat
 * the row once per such segment
 */
/*
 * Whether a base relation under the query reads rows the segments do not hold
 * whole.  The walk descends into the subqueries of the rtable, so the leaves
 * of a union answer for the tables they scan as well
 */
static bool
gp_slice_union_rides_scan(Query *query)
{
	ListCell   *lc;

	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		GpPolicy		policy;

		if (rte->rtekind == RTE_RELATION)
		{
			if (!gp_policy_get(rte->relid, &policy) || !policy.replicated)
				return true;
		}
		else if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL)
		{
			if (gp_slice_union_rides_scan(rte->subquery))
				return true;
		}
	}
	return false;
}

/*
 * Whether the query rides a union the machinery of the join does not move as
 * a table of its own: the SQL of the slice carries such a union as it stands,
 * and a segment replans it over its own shard.  The leaves of such a union
 * must read rows every segment holds whole, or a slice that answers from one
 * segment loses the rows of the others (TPC-DS q05 answers its web channel
 * so).  A union the machinery moves as a synthetic table of the join is no
 * such union
 */
static bool
gp_slice_union_rides_distributed(Query *query, List *tables)
{
	ListCell   *lc;
	Index		rti = 0;

	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		ListCell   *lt;
		bool		moved = false;

		rti++;
		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
			rte->subquery->setOperations == NULL)
			continue;
		foreach(lt, tables)
		{
			GpJoinTable *table = lfirst(lt);

			if (table->synthetic && table->query == query && table->rti == rti)
			{
				moved = true;
				break;
			}
		}
		if (!moved && gp_slice_union_rides_scan(rte->subquery))
			return true;
	}
	return false;
}

/*
 * Whether a level of a derived table cuts the rows it reads: a limit, a
 * window, a distinct, a grouping set or a set operation answers from all
 * the rows of its input, and a segment that holds a share of them alone
 * answers wrong
 */
static bool
gp_slice_join_level_cuts(Query *level)
{
	return level->limitCount != NULL || level->limitOffset != NULL ||
		level->hasWindowFuncs || level->distinctClause != NIL ||
		level->groupingSets != NIL || level->setOperations != NULL;
}

/*
 * Whether the aggregate of the level that owns the table groups the rows by
 * the whole key of the table: a group then stands whole on one segment
 */
static bool
gp_slice_join_groups_whole(Query *level, GpJoinTable *table)
{
	for (int i = 0; i < table->policy.nkeys; i++)
	{
		ListCell   *lc;
		bool		found = false;

		foreach(lc, level->groupClause)
		{
			SortGroupClause *sgc = lfirst_node(SortGroupClause, lc);
			TargetEntry *tle = get_sortgroupref_tle(sgc->tleSortGroupRef,
													level->targetList);

			if (IsA(tle->expr, Var))
			{
				Var		   *var = (Var *) tle->expr;

				if (var->varlevelsup == 0 && var->varno == table->rti &&
					var->varattno == table->policy.keys[i])
					found = true;
			}
		}
		if (!found)
			return false;
	}
	return true;
}

/*
 * The levels from the first derived table below the query down to the one
 * that owns the table.  False when none of them does: a table inside a
 * sublink is one that this walk does not see
 */
static bool
gp_slice_join_share_path(Query *level, GpJoinTable *table, List **path)
{
	ListCell   *lc;

	*path = NIL;
	foreach(lc, level->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		List	   *below;

		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
			rte->subquery == level)
			continue;
		if (rte->subquery == table->query)
		{
			*path = list_make1(rte->subquery);
			return true;
		}
		if (gp_slice_join_share_path(rte->subquery, table, &below))
		{
			*path = lcons(rte->subquery, below);
			return true;
		}
	}
	foreach(lc, level->cteList)
	{
		CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);
		List	   *below;

		if (cte->cterecursive || !IsA(cte->ctequery, Query))
			continue;
		if ((Query *) cte->ctequery == table->query)
		{
			*path = list_make1(cte->ctequery);
			return true;
		}
		if (gp_slice_join_share_path((Query *) cte->ctequery, table, &below))
		{
			*path = lcons(cte->ctequery, below);
			return true;
		}
	}
	return false;
}

/*
 * Whether a table that stays on its segments reads its rows whole there.
 * A table of the outer level does, and so does a replicated one.  A table
 * inside a derived table reads them through the levels of the derived
 * tables above it, and a segment must not answer one of them from its
 * share alone:
 *
 * a level that cuts its rows, with a limit, an offset, a window, a
 * distinct, a grouping set or a set operation, answers from all the rows
 * of the table, and the share of one segment answers wrong;
 *
 * the derived table that owns the table, or a level above it, that groups
 * its rows by other columns than the whole key of the table answers each
 * group over every segment, when no condition of the join pairs a plain
 * grouping column of the table with a column of another table.  The other
 * table comes to the segments whole or by its own hash, and meets the
 * parts of a group there, one by one.  In a join of more tables, a level
 * above the owner of the table that groups its rows brings the groups
 * together its own way: the machinery of that join places the table
 * through it, and this check leaves it there.
 *
 * Such a table must move whole instead, and the join answers on one
 * segment or on the coordinator.
 */
static bool
gp_slice_join_reads_share(Query *original, GpJoinTable *table, List *tables,
						  List *conds, bool grouped, bool multiway)
{
	List	   *path;
	ListCell   *lc;

	if (table->depth == 0 || table->policy.replicated || table->synthetic)
		return true;

	/* A table inside a sublink has a placement of its own, and stays as it was */
	if (!gp_slice_join_share_path(original, table, &path))
		return true;

	foreach(lc, path)
	{
		Query	   *level = lfirst(lc);

		if (gp_slice_join_level_cuts(level))
			return false;
		/* A level groups its rows with an aggregate or by a GROUP BY alone */
		if (!grouped || !(level->hasAggs || level->groupClause != NIL))
			continue;

		/*
		 * The levels above the one that owns the table bring the groups of
		 * it together their own way: the machinery of the join of more
		 * tables places the table through them, and this check leaves it
		 * there
		 */
		if (level != table->query)
			return multiway;
		{
			Query	   *container = original;
			ListCell   *lo;

			/* The level above the owner of the table: its join conditions pair the derived table */
			foreach(lo, path)
				if (lnext(path, lo) != NULL)
					container = lfirst(lo);
			if (gp_slice_join_groups_whole(level, table) ||
				gp_slice_derived_pairs(table, container, tables, conds) != NIL)
				continue;
		}
		return false;
	}
	return true;
}

static bool
gp_slice_join_motion(Query *original, List *tables, List *conds,
					 bool *single_segment, GpJoinTable **agg_stay,
					 bool *kept_rows, Index keep_rti, AttrNumber keep_attno)
{
	GpJoinTable *stay = NULL;
	GpJoinTable *move = NULL;
	GpJoinTable *flat_stay;
	List	   *moves = NIL;
	ListCell   *lc;
	JoinType	jointype;
	bool		redistributing;
	bool		columns = false;
	AttrNumber *keyatts = NULL;
	bool		multiway = false;
	bool		outer_same = false;
	bool		outer_mixed = false;

	*single_segment = false;
	*agg_stay = NULL;
	*kept_rows = false;
	if (!gp_slice_join_load_policies(original, tables))
		return false;

	/*
	 * A union the machinery does not move rides in the SQL of the slice as
	 * it stands: no motion of the tables answers for the rows of its leaves,
	 * so a join whose riding union reads distributed rows stays behind
	 */
	if (gp_slice_union_rides_distributed(original, tables))
		return false;

	/*
	 * A join of tables that sit by the ranges or the values of their keys
	 * is answered by the coordinator: the rules of the join ride the hash
	 * of the keys, and such tables keep no rows by it.  The gathers bring
	 * every row here, and the join pairs them whole
	 */
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (!table->policy.replicated &&
			(table->policy.nbuckets <= 0 ||
			 gp_policy_has_coordinator(&table->policy)))
			return false;
	}

	jointype = gp_slice_join_type_of(original);

	/*
	 * An outer join of a level with a sublink or below a derived table of
	 * the fromlist is not moved at all: a broadcast side joined per segment
	 * loses the rows of an outer join no segment sees whole.  A chain of
	 * base tables joined by one kind of an outer join moves instead: the
	 * kept side of every join of the chain is the same table, so one rule
	 * of the two-way join decides the motions of the whole level
	 */
	outer_same = list_length(tables) > 2 && !original->hasSubLinks &&
		!gp_slice_join_derived(original) &&
		(jointype == JOIN_LEFT || jointype == JOIN_FULL) &&
		list_length(original->jointree->fromlist) == 1 &&
		gp_slice_join_all_same_type(linitial(original->jointree->fromlist),
									&jointype);
	flat_stay = outer_same ? NULL : gp_slice_join_flat_outer(original, tables);

	/*
	 * A level whose outer joins mix kinds answers on one segment: every
	 * table comes whole there, the tables of the derived inputs of the
	 * level among them, and the joins of the level replay the way they
	 * ran on the coordinator.  The slice costs the whole of every
	 * table on one server, so only the levels nothing smarter answers take
	 * it
	 */
	outer_mixed = false;
	if (list_length(tables) > 2 &&
		!outer_same && flat_stay == NULL &&
		IsA(original->jointree, FromExpr) &&
		list_length(original->jointree->fromlist) == 1 &&
		IsA(linitial(original->jointree->fromlist), JoinExpr))
	{
		bool		outer = false;

		gp_slice_join_outer_mixed(linitial(original->jointree->fromlist),
								  &outer, &outer_mixed);
	}
	if ((list_length(tables) != 2 || original->hasSubLinks ||
		 gp_slice_join_derived(original)) &&
		!outer_same && flat_stay == NULL && !outer_mixed &&
		!gp_slice_join_all_inner_levels(tables))
		return false;
	stay = flat_stay != NULL ? flat_stay :
		gp_slice_join_kept_side(original, tables);
	if (stay != NULL)
	{
		*agg_stay = stay;
		*kept_rows = true;
		foreach(lc, tables)
		{
			move = lfirst(lc);

			if (move == stay || move->policy.replicated)
				continue;
			if (!gp_slice_join_reads_share(original, stay,
										   tables, conds, true, false))
				return false;
			if (!gp_slice_redistribute_rte(original, stay, move, true, 0, 0))
				return false;
		}
		return true;
	}
	if (outer_mixed)
	{
		/* Every table comes whole to the segment the slice runs on */
		stay = linitial(tables);
		foreach(lc, tables)
		{
			move = lfirst(lc);

			if (move->policy.replicated)
				continue;
			if (!gp_slice_redistribute_rte(original, stay, move, true, 0, 0))
				return false;
		}
		*single_segment = true;
		return true;
	}

	/*
	 * A query the partial machinery cannot split — grouping sets, or a
	 * window riding above the join — still leaves the coordinator when
	 * every table comes whole to one segment: the segment replays the
	 * joins, the grouping and the windows of the query whole, and the
	 * coordinator reads the finished rows.  The broadcast costs the whole
	 * of every table on one server, so only the shapes nothing smarter
	 * answers take it, and only when the tables fit the move
	 */
	if ((original->groupingSets != NIL || original->hasWindowFuncs) &&
		gp_slice_join_motion_affordable(original, tables, conds))
	{
		stay = linitial(tables);
		foreach(lc, tables)
		{
			move = lfirst(lc);

			if (move->policy.replicated)
				continue;
			if (!gp_slice_redistribute_rte(original, stay, move, true, 0, 0))
				return false;
		}
		*single_segment = true;
		return true;
	}
	redistributing = false;
	if (!outer_same)
	{
		redistributing = gp_slice_join_redistributable(original, tables, conds,
													   &stay, &moves);

		/*
		 * A two-way inner join whose conditions pair the whole key of one
		 * side with plain columns of the other can move that other side by
		 * the columns of the join: the rows of a pair hash to one segment
		 * by the map of the staying side, whatever key the moving side is
		 * distributed by.  The move answers when the moving side is the
		 * smaller one: the broadcast of the smaller side sends it to every
		 * segment, the move sends every row to the one segment of its pair
		 */
		if (!redistributing && jointype == JOIN_INNER &&
			!original->hasSubLinks &&
			!gp_slice_join_derived_excluding_synthetic(original, tables) &&
			gp_slice_join_redistributable_columns(tables, conds, &stay, &move,
												  &keyatts))
		{
			double		rows;
			double		other_rows;

			if (gp_slice_join_rows(original, move, &rows) &&
				gp_slice_join_rows(original, stay, &other_rows) &&
				rows <= other_rows)
				columns = true;
		}
		if (!redistributing && !columns && list_length(tables) > 2)
			multiway = gp_slice_join_broadcast_component(original, tables, conds,
														&stay, &moves);
		else if (!redistributing && !columns &&
														 !gp_slice_join_broadcastable(tables))
			return false;
		if (!redistributing && !columns && list_length(tables) > 2 && !multiway)
			return false;
	}
	if ((list_length(tables) != 2 || original->hasSubLinks ||
		 gp_slice_join_derived(original)) &&
		!outer_same && !outer_mixed &&
		!gp_slice_join_all_inner_levels(tables))
		return false;
	if (redistributing)
	{
		move = linitial(moves);

		/* Either side of a two-way inner join can stay: move the smaller */
		if (jointype == JOIN_INNER && list_length(tables) == 2)
		{
			GpJoinTable *other_stay;
			List	   *other_moves;
			List	   *reverse = list_make2(lsecond(tables), linitial(tables));
			double		rows;
			double		other_rows;

			if (gp_slice_join_redistributable(original, reverse, conds,
											  &other_stay, &other_moves) &&
				gp_slice_join_rows(original, move, &rows) &&
				gp_slice_join_rows(original, linitial(other_moves), &other_rows) &&
				other_rows < rows)
			{
				stay = other_stay;
				moves = other_moves;
				move = linitial(moves);
			}
		}
	}
	else if (columns)
	{
		/* The direction of the move is fixed by the key of the stay */
	}
	else if (multiway)
		*agg_stay = stay;
	else
	{
		stay = linitial(tables);
		move = lsecond(tables);

		/* Broadcast the smaller side when there is no useful join key */
		if (jointype == JOIN_INNER)
		{
			double		rows;
			double		other_rows;

			if (gp_slice_join_rows(original, stay, &rows) &&
				gp_slice_join_rows(original, move, &other_rows) && rows < other_rows &&
				gp_slice_join_reads_share(original, lsecond(tables),
										  tables, conds, true, false))
			{
				stay = lsecond(tables);
				move = linitial(tables);
			}
		}
		*agg_stay = stay;
	}

	/*
	 * The tables that stay read their rows on their segments alone, beside
	 * the tables that move.  A table of a derived table that cuts or
	 * groups its rows cannot: the join then answers on one segment, or on
	 * the coordinator
	 */
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (!table->policy.replicated && table->depth > 0 &&
			!gp_slice_join_reads_share(original, table, tables, conds,
									   table == stay, multiway))
			return false;
	}
	switch (jointype)
	{
		case JOIN_INNER:
			if (redistributing)
			{
				foreach(lc, moves)
				{
					move = lfirst(lc);
					if (!gp_slice_redistribute_rte(original, stay, move, false, 0, 0))
						return false;
			}
		}
			else if (columns)
			{
				if (!gp_slice_redistribute_rte_keys(original, stay, move, false,
													stay->policy.nkeys, keyatts,
													NULL, false, 0, 0))
					return false;
		}
			else if (multiway)
			{
				foreach(lc, moves)
				{
					move = lfirst(lc);
					if (!gp_slice_redistribute_rte(original, stay, move, true, keep_rti, keep_attno))
						return false;
			}
		}
			else if (!gp_slice_redistribute_rte(original, stay, move, true, keep_rti, keep_attno))
				return false;
			break;
		case JOIN_LEFT:
			if (list_length(tables) > 2)
			{
				foreach(lc, tables)
				{
					move = lfirst(lc);

					if (move == stay || move->policy.replicated)
						continue;
					if (!gp_slice_redistribute_rte(original, stay, move, true, 0, 0))
						return false;
			}
		}
			else if (!gp_slice_redistribute_rte(original, stay, move, true, 0, 0))
				return false;
			break;
		case JOIN_RIGHT:
			if (!gp_slice_redistribute_rte(original, move, stay, true, 0, 0))
				return false;
			break;
		case JOIN_FULL:
			if (list_length(tables) > 2)
			{
				/*
				 * The slice runs on one segment, so every table, the
				 * first included, must be whole there
				 */
				foreach(lc, tables)
				{
					move = lfirst(lc);

					if (move->policy.replicated)
						continue;
					if (!gp_slice_redistribute_rte(original, stay, move, true, 0, 0))
						return false;
			}
		}
			else if (!gp_slice_redistribute_rte(original, stay, move, true, 0, 0) ||
			 !gp_slice_redistribute_rte(original, move, stay, true, 0, 0))
				return false;
			*single_segment = true;
			break;
		default:
			return false;	}
	return true;
}

/*
 * Resolve a column of a plan to the column of a base table it comes from,
 * through the OUTER_VAR and INNER_VAR references of the plans above
 */
static bool
gp_slice_base_column(Plan *plan, TargetEntry *tle, Index *rti,
					 AttrNumber *attno)
{
	Var		   *var;
	Plan	   *side;
	TargetEntry *stle;

	if (!IsA(tle->expr, Var))
		return false;
	var = (Var *) tle->expr;
	if (var->varno != OUTER_VAR && var->varno != INNER_VAR)
	{
		*rti = var->varno;
		*attno = var->varattno;
		return true;
	}

	side = var->varno == OUTER_VAR ? plan->lefttree : plan->righttree;
	if (side == NULL)
		return false;
	stle = list_nth(side->targetlist, var->varattno - 1);
	return gp_slice_base_column(side, stle, rti, attno);
}

/*
 * Whether an outer join can supply nulls for the columns of a base table.
 * A group by a key of such a table is not local to a segment: unmatched rows
 * on different segments all belong to its null group, which must be finished
 * on the coordinator rather than returned as several groups
 */
static bool
gp_slice_join_nullable(Node *node, Index rti, bool nullable)
{
	JoinExpr   *join;
	bool		left_nullable = nullable;
	bool		right_nullable = nullable;

	if (IsA(node, RangeTblRef))
		return nullable && ((RangeTblRef *) node)->rtindex == rti;
	if (!IsA(node, JoinExpr))
		return false;
	join = (JoinExpr *) node;
	if (join->jointype == JOIN_LEFT || join->jointype == JOIN_FULL)
		right_nullable = true;
	if (join->jointype == JOIN_RIGHT || join->jointype == JOIN_FULL)
		left_nullable = true;

	return gp_slice_join_nullable(join->larg, rti, left_nullable) ||
		gp_slice_join_nullable(join->rarg, rti, right_nullable);
}

/*
 * Whether every column of the expression reads the table of the fromlist:
 * the rows of the answer of a join the sublinks drive alone are the rows of
 * that table, so any grouping over its columns keeps every group on one
 * segment
 */
static bool
gp_slice_join_stay_vars(Node *node, void *context)
{
	Index		rti = *((Index *) context);

	if (node == NULL)
		return true;
	if (IsA(node, Var))
		return ((Var *) node)->varlevelsup == 0 &&
			((Var *) node)->varno == rti &&
			((Var *) node)->varattno > 0;
	if (IsA(node, Query))
		return false;
	return expression_tree_walker(node, gp_slice_join_stay_vars, context);
}

/*
 * Whether the grouping of the aggregate covers the distribution key of
 * some hashed table of the join, so that every group is on one segment.
 * All hashed tables are colocated by their keys, so grouping by the whole
 * key of any one of them that is not null-supplying is enough.  A broadcast
 * join is the exception: only the key of its stationary table is local.
 * The grouping columns are read from the plan
 */
static bool
gp_slice_join_agg_keys(Agg *agg, List *tables, Query *original,
					   GpJoinTable *only)
{
	ListCell   *lc;

	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);
		bool		all_keys = true;

		if (table->policy.replicated || (only != NULL && table != only) ||
			gp_slice_join_nullable(linitial(original->jointree->fromlist),
								  table->rti, false))
			continue;
		for (int i = 0; i < table->policy.nkeys; i++)
		{
			bool		grouped = false;

			for (int j = 0; j < agg->numCols; j++)
			{
				TargetEntry *tle = list_nth(agg->plan.lefttree->targetlist,
											agg->grpColIdx[j] - 1);
				Index		grti;
				AttrNumber	gattno;

				if (!gp_slice_base_column(agg->plan.lefttree, tle, &grti, &gattno))
					return false;
				if (grti == table->rti && gattno == table->policy.keys[i])
				{
					grouped = true;
					break;
				}
			}
			if (!grouped)
			{
				all_keys = false;
				break;
			}
		}
		if (all_keys)
			return true;
	}
	return false;
}

/*
 * The checks of the detection for the motions of the whole tables.  The
 * detection skips them when depth-one tables ride along, for their
 * placement decides at the plan; the motion of the whole tables runs only
 * when the placement could not be built and these allow it
 */
static bool
gp_slice_join_whole_ok(Query *parse, List *tables, List *conds)
{
	GpJoinTable *stay;
	List	   *moves;

	if (gp_slice_join_derived(parse) &&
		!gp_slice_join_outer_mixed_level(parse) &&
		(!gp_slice_join_all_inner_levels(tables) ||
		 !gp_slice_join_motion_affordable(parse, tables, conds)))
	{
		if (!parse->hasAggs || parse->groupClause == NIL ||
			!gp_slice_join_motion_affordable(parse, tables, conds) ||
			gp_slice_join_derived_full(parse))
		{
			return false;
		}
	}
	if (!gp_slice_join_colocated(parse, tables, conds) &&
		list_length(tables) > 2 &&
		!gp_slice_join_broadcast_component(parse, tables, conds,
										   &stay, &moves) &&
		!gp_slice_join_redistributable(parse, tables, conds,
									   &stay, &moves) &&
		!gp_slice_join_broadcastable(tables))
	{
		return false;
	}
	return true;
}

/*
 * Whether a derived table of the fromlist cuts or reshapes its rows: a
 * partial aggregate re-executes the derived table on every segment, and a
 * cut of its rows there is a cut of a share, not of the whole
 */
/*
 * A UNION ALL of scans of single tables cuts no rows: the partial
 * aggregate re-executes it on every segment, and the rows of a segment
 * are the rows of the leaves there
 */
static bool
gp_slice_join_union_cuts(Query *union_query)
{
	List	   *rtis = NIL;
	ListCell   *lc;

	if (!gp_slice_union_all_tree(union_query, union_query->setOperations, &rtis))
		return true;
	foreach(lc, rtis)
	{
		int			leaf_rti = lfirst_int(lc);
		RangeTblEntry *leaf_rte;
		Query	   *leaf;

		/*
		 * A leaf the rtable of the union does not name a subquery of its
		 * own cuts the rows of the union in a way the leaves of the tree
		 * did not promise
		 */
		if (leaf_rti <= 0 || leaf_rti > list_length(union_query->rtable))
			return true;
		leaf_rte = rt_fetch(leaf_rti, union_query->rtable);
		if (leaf_rte->rtekind != RTE_SUBQUERY || leaf_rte->subquery == NULL)
			return true;
		leaf = leaf_rte->subquery;
		if (leaf->limitCount != NULL || leaf->limitOffset != NULL ||
			leaf->hasWindowFuncs || leaf->setOperations != NULL ||
			leaf->hasAggs || leaf->distinctClause != NIL ||
			leaf->groupingSets != NIL)
			return true;
	}
	return false;
}

static bool
gp_slice_join_derived_cuts(Query *parse)
{
	ListCell   *lc;

	if (!gp_slice_join_derived(parse))
		return false;
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		Query	   *sub = rte->subquery;

		if (rte->rtekind != RTE_SUBQUERY || sub == NULL)
			continue;
		if (sub->limitCount != NULL || sub->limitOffset != NULL ||
			sub->hasWindowFuncs || sub->distinctClause != NIL ||
			sub->groupingSets != NIL)
			return true;
		if (sub->setOperations != NULL && gp_slice_join_union_cuts(sub))
			return true;
	}
	return false;
}

/*
 * Whether the expression of the one output column of a scalar aggregate
 * sublink answers NULL when its aggregates have no rows: a constant, an
 * aggregate whose answer over no rows is NULL, and the strict calls over
 * them.  count answers 0 over no rows, and a coalesce of an aggregate
 * answers its second argument, so neither unnests
 */
static bool
gp_slice_unnest_expr_null(Node *node)
{
	ListCell   *lc;

	if (node == NULL)
		return false;
	if (IsA(node, Const))
		return true;
	if (IsA(node, Aggref))
	{
		/*
		 * The groups of the derived table are the groups of the columns
		 * of the correlation, and a group stands only where a row of the
		 * table matches it, so an aggregate answers its rows the way it
		 * answered the rows of the sublink, initial value or not
		 */
		return ((Aggref *) node)->aggkind == AGGKIND_NORMAL;
	}
	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;

		if (!op_strict(op->opno))
			return false;
		foreach(lc, op->args)
		{
			if (!gp_slice_unnest_expr_null(lfirst(lc)))
				return false;
		}
		return true;
	}
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *func = (FuncExpr *) node;

		if (func->funcretset || !func_strict(func->funcid))
			return false;
		foreach(lc, func->args)
		{
			if (!gp_slice_unnest_expr_null(lfirst(lc)))
				return false;
		}
		return true;
	}
	if (IsA(node, RelabelType))
		return gp_slice_unnest_expr_null((Node *) ((RelabelType *) node)->arg);
	if (IsA(node, CoerceViaIO))
		return gp_slice_unnest_expr_null((Node *) ((CoerceViaIO *) node)->arg);
	return false;
}

/* One equality of the correlation of a scalar sublink: a plain column of
 * the probe against a variable of the query above */
typedef struct GpUnnestPair
{
	OpExpr	   *op;				/* the equality, its operator joins again */
	Var		   *probe;			/* the column of the probe */
	Var		   *outer;			/* the variable of the query above */
} GpUnnestPair;

/*
 * Split the conditions of a scalar aggregate sublink: the equalities of a
 * plain column of the probe with a variable of the query above become the
 * pairs of the correlation, every other condition must keep off the query
 * above to stay with the derived table
 */
static bool
gp_slice_unnest_quals(Node *qual, Index probe_rti, List **pairs, List **rest)
{
	List	   *args;
	ListCell   *lc;

	if (qual == NULL)
		return true;
	if (IsA(qual, BoolExpr) && ((BoolExpr *) qual)->boolop == AND_EXPR)
		args = ((BoolExpr *) qual)->args;
	else
		args = list_make1(qual);
	foreach(lc, args)
	{
		Node	   *arg = lfirst(lc);
		OpExpr	   *op = NULL;
		Var		   *probe = NULL;
		Var		   *outer = NULL;

		if (IsA(arg, OpExpr))
		{
			OpExpr	   *o = (OpExpr *) arg;

			if (list_length(o->args) == 2 &&
				get_opname(o->opno) != NULL &&
				strcmp(get_opname(o->opno), "=") == 0 &&
				IsA(linitial(o->args), Var) && IsA(lsecond(o->args), Var))
			{
				Var		   *v1 = (Var *) linitial(o->args);
				Var		   *v2 = (Var *) lsecond(o->args);

				if (v1->varlevelsup == 0 && v1->varno == probe_rti &&
					v1->varattno > 0 && v2->varlevelsup == 1)
				{
					op = o;
					probe = v1;
					outer = v2;
				}
				else if (v2->varlevelsup == 0 && v2->varno == probe_rti &&
						 v2->varattno > 0 && v1->varlevelsup == 1)
				{
					op = o;
					probe = v2;
					outer = v1;
				}
			}
		}
		if (op != NULL)
		{
			GpUnnestPair *pair = palloc_object(GpUnnestPair);

			pair->op = op;
			pair->probe = probe;
			pair->outer = outer;
			*pairs = lappend(*pairs, pair);
			continue;
		}
		if (contain_vars_of_level(arg, 1))
			return false;
		/* a correlation of another form */
		*rest = lappend(*rest, arg);
	}
	return true;
}

/*
 * Unnest one scalar aggregate sublink of a WHERE conjunct into a join of
 * a grouped derived table: the strict operator of the conjunct drops the
 * rows the NULL of the empty answer dropped, and the groups of the
 * derived table answer the rows the sublink answered.  The probe of the
 * sublink becomes a derived table of the fromlist, the shape the slices
 * place
 */

/* The scalar sublinks of an expression, as the walker collects them */
static bool
gp_slice_unnest_find_walker(Node *node, List **subs)
{
	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
	{
		*subs = lappend(*subs, node);
		return false;			/* the subqueries hold no sublinks of their own here */
	}
	return expression_tree_walker(node, gp_slice_unnest_find_walker, subs);
}

/*
 * The one scalar sublink of a conjunct, or NULL when the conjunct has
 * none or has one of another kind: the conjunct may compare the column
 * with a computation over the aggregate, and the aggregate rides
 * wherever the computation keeps it
 */
static SubLink *
gp_slice_unnest_conj_sublink(OpExpr *op)
{
	List	   *subs = NIL;
	SubLink    *sub;

	gp_slice_unnest_find_walker((Node *) op->args, &subs);
	if (list_length(subs) != 1)
		return NULL;
	sub = linitial_node(SubLink, subs);
	if (sub->subLinkType != EXPR_SUBLINK || sub->testexpr != NULL)
		return NULL;
	return sub;
}

/* The sublink of a conjunct becomes the aggregate of the derived table */
static Node *
gp_slice_unnest_replace_walker(Node *node, Var *aggvar)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, SubLink))
		return (Node *) copyObject(aggvar);
	return expression_tree_mutator(node, gp_slice_unnest_replace_walker, aggvar);
}

static bool
gp_slice_unnest_one(Query *parse, Node *conj, Node **replacement)
{
	OpExpr	   *op = (OpExpr *) conj;
	SubLink    *sub;
	Query	   *q;
	RangeTblEntry *probe_rte;
	TargetEntry *tle;
	List	   *pairs = NIL;
	List	   *rest = NIL;
	Index		probe_rti;
	List	   *colnames = NIL;
	Query	   *derived;
	ListCell   *lc;
	int			resno;
	RangeTblEntry *s_rte;
	Alias	   *alias;
	Index		s_rti;
	Var		   *aggvar;
	Node	   *newconj;
	ListCell   *lp;

	if (!IsA(conj, OpExpr))
		return false;
	if (!op_strict(op->opno) || list_length(op->args) != 2)
		return false;
	sub = gp_slice_unnest_conj_sublink(op);
	if (sub == NULL || !IsA(sub->subselect, Query))
		return false;
	q = (Query *) sub->subselect;

	/* The one aggregate of one table, and nothing that cuts or reshapes */
	if (q->commandType != CMD_SELECT || !q->hasAggs ||
		list_length(q->targetList) != 1 ||
		q->groupClause != NIL || q->groupingSets != NIL ||
		q->havingQual != NULL || q->distinctClause != NIL ||
		q->sortClause != NIL || q->limitCount != NULL ||
		q->limitOffset != NULL || q->cteList != NIL ||
		q->setOperations != NULL || q->hasWindowFuncs || q->hasSubLinks ||
		q->rowMarks != NIL || q->rtable == NIL ||
		!IsA(q->jointree, FromExpr) ||
		list_length(q->jointree->fromlist) != 1 ||
	!IsA(linitial(q->jointree->fromlist), RangeTblRef))
		return false;
	probe_rte = rt_fetch(((RangeTblRef *) linitial(q->jointree->fromlist))->rtindex,
						 q->rtable);
	/*
	 * The source of the rows of the aggregate is a table or a CTE of
	 * the query: the rows of a CTE the machinery of the CTEs answers
	 * like the rows of a table
	 */
	if ((probe_rte->rtekind != RTE_RELATION &&
		 probe_rte->rtekind != RTE_CTE) ||
		probe_rte->tablesample != NULL)
		return false;
	probe_rti = ((RangeTblRef *) linitial(q->jointree->fromlist))->rtindex;
	tle = linitial_node(TargetEntry, q->targetList);
	if (tle->resjunk || !gp_slice_unnest_expr_null((Node *) tle->expr) ||
		contain_vars_of_level((Node *) tle->expr, 1))
		return false;
	if (!gp_slice_unnest_quals(q->jointree->quals, probe_rti, &pairs, &rest) ||
		pairs == NIL)
		return false;

	/* The derived table: the groups of the columns of the correlation */
	derived = copyObject(q);
	derived->jointree->quals = NULL;
	if (rest != NIL)
	{
		if (list_length(rest) == 1)
			derived->jointree->quals = linitial(rest);
		else
		{
			BoolExpr   *and = makeNode(BoolExpr);

			and->boolop = AND_EXPR;
			and->args = rest;
			and->location = -1;
			derived->jointree->quals = (Node *) and;
		}
	}
	resno = 1;
	foreach(lp, pairs)
	{
		GpUnnestPair *pair = lfirst(lp);
		TargetEntry *gtle;
		SortGroupClause *sc;
		Oid			sortop;
		Oid			eqop;

		get_sort_group_operators(pair->probe->vartype, true, true, false,
								 &sortop, &eqop, NULL, NULL);
		if (!OidIsValid(eqop))
			return false;
		resno++;
		gtle = makeTargetEntry((Expr *) copyObject((Node *) pair->probe), resno,
							   get_attname(rt_fetch(probe_rti, q->rtable)->relid,
										   pair->probe->varattno, true),
							   false);
		gtle->ressortgroupref = resno - 1;
		derived->targetList = lappend(derived->targetList, gtle);
		sc = makeNode(SortGroupClause);
		sc->tleSortGroupRef = gtle->ressortgroupref;
		sc->eqop = eqop;
		sc->sortop = sortop;
		sc->nulls_first = false;
		derived->groupClause = lappend(derived->groupClause, sc);
	}

	/* The columns of the derived table, for the alias of its RTE */
	colnames = NIL;
	foreach(lc, derived->targetList)
	{
		TargetEntry *dtle = lfirst_node(TargetEntry, lc);

		colnames = lappend(colnames,
						   makeString(pstrdup(dtle->resname != NULL ?
											  dtle->resname : "?column?")));
	}

	/* The derived table joins the fromlist of the query */
	s_rte = makeNode(RangeTblEntry);
	s_rte->rtekind = RTE_SUBQUERY;
	s_rte->subquery = derived;
	alias = makeAlias("gp_unnest", colnames);
	s_rte->alias = alias;
	s_rte->eref = copyObject(alias);
	s_rte->inFromCl = true;
	s_rte->rellockmode = 0;
	parse->rtable = lappend(parse->rtable, s_rte);
	s_rti = list_length(parse->rtable);
	{
		RangeTblRef *ref = makeNode(RangeTblRef);

		ref->rtindex = s_rti;
		parse->jointree->fromlist = lappend(parse->jointree->fromlist, ref);
	}

	/* The pairs of the correlation become the conditions of the join */
	resno = 1;
	foreach(lp, pairs)
	{
		GpUnnestPair *pair = lfirst(lp);
		OpExpr	   *join = copyObject(pair->op);
		Var		   *svar = copyObject(pair->probe);
		Var		   *ovar = copyObject(pair->outer);

		resno++;
		svar->varno = s_rti;
		svar->varattno = resno;
		svar->varlevelsup = 0;
		svar->varnosyn = s_rti;
		svar->varattnosyn = svar->varattno;
		ovar->varlevelsup = 0;
		join->args = list_make2(svar, ovar);
		if (parse->jointree->quals == NULL)
			parse->jointree->quals = (Node *) join;
		else if (IsA(parse->jointree->quals, BoolExpr) &&
				 ((BoolExpr *) parse->jointree->quals)->boolop == AND_EXPR)
			((BoolExpr *) parse->jointree->quals)->args =
				lappend(((BoolExpr *) parse->jointree->quals)->args,
						join);
		else
		{
			BoolExpr   *and = makeNode(BoolExpr);

			and->boolop = AND_EXPR;
			and->args = list_make2(parse->jointree->quals, join);
			and->location = -1;
			parse->jointree->quals = (Node *) and;
		}
	}

	/* The conjunct compares with the aggregate of the derived table now */
	aggvar = makeVar(s_rti, 1, exprType((Node *) tle->expr),
					 exprTypmod((Node *) tle->expr),
					 exprCollation((Node *) tle->expr), 0);
	newconj = gp_slice_unnest_replace_walker(copyObject(conj), aggvar);
	*replacement = newconj;
	return true;
}

/* The sublinks of an expression tree, their subselects unnested in turn */
static bool
gp_slice_unnest_sublinks_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
	{
		SubLink    *sub = (SubLink *) node;

		if (IsA(sub->subselect, Query))
			gp_slice_unnest((Query *) sub->subselect);
		return false;
	}
	if (IsA(node, Query))
	{
		gp_slice_unnest((Query *) node);
		return false;
	}
	return expression_tree_walker(node, gp_slice_unnest_sublinks_walker,
								  context);
}

/*
 * Unnest the scalar aggregate sublinks of the WHERE conjuncts of the
 * query: the sublinks become derived tables of the fromlist, which the
 * slices place, and the per-row evaluation of the subplans goes away.
 * The subqueries of the query unnest their own sublinks the same way
 */
void
gp_slice_unnest(Query *parse)
{
	List	   *snapshot;
	ListCell   *lc;
	bool		rewritten = false;

	if (parse->jointree == NULL)
		return;

	/* The queries below unnest their own sublinks first */
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL)
			gp_slice_unnest(rte->subquery);
	}
	gp_slice_unnest_sublinks_walker((Node *) parse->jointree->quals, NULL);
	gp_slice_unnest_sublinks_walker((Node *) parse->targetList, NULL);

	if (parse->jointree->quals == NULL)
		return;
	if (IsA(parse->jointree->quals, BoolExpr) &&
		((BoolExpr *) parse->jointree->quals)->boolop == AND_EXPR)
		snapshot = list_copy(((BoolExpr *) parse->jointree->quals)->args);
	else
		snapshot = list_make1(parse->jointree->quals);

	/*
	 * The rewrites append the conditions of the joins to the quals of the
	 * query: the snapshot keeps the walk off the cells that grow
	 */
	foreach(lc, snapshot)
	{
		Node	   *old = lfirst(lc);
		Node	   *replacement = NULL;

		if (!gp_slice_unnest_one(parse, old, &replacement))
			continue;
		if (parse->jointree->quals == old)
			parse->jointree->quals = replacement;
		else if (IsA(parse->jointree->quals, BoolExpr) &&
				 ((BoolExpr *) parse->jointree->quals)->boolop == AND_EXPR)
		{
			ListCell   *lr;

			foreach(lr, ((BoolExpr *) parse->jointree->quals)->args)
			{
				if (lfirst(lr) == old)
				{
					lfirst(lr) = replacement;
					break;
				}
			}
		}
		rewritten = true;
	}
	if (!rewritten)
		return;

	/* The sublinks that stay decide the mark of the query */
	parse->hasSubLinks = gp_slice_cte_join_has_sublink((Node *) parse->jointree->quals, NULL) ||
		gp_slice_cte_join_has_sublink((Node *) parse->targetList, NULL) ||
		gp_slice_cte_join_has_sublink(parse->havingQual, NULL);
}

/* Whether the tree of a query holds a reference to a CTE of a level above it */
static bool
gp_slice_cte_ref_query(Query *query, bool skip_having);

static bool
gp_slice_cte_ref_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Query))
		return gp_slice_cte_ref_query((Query *) node, false);
	return expression_tree_walker(node, gp_slice_cte_ref_walker, context);
}

/* Whether any level of the query reads the CTE named */
static bool
gp_slice_cte_referenced(Query *query, const char *ctename)
{
	ListCell   *lc;

	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_CTE && rte->ctename != NULL &&
			strcmp(rte->ctename, ctename) == 0)
			return true;
		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			gp_slice_cte_referenced(rte->subquery, ctename))
			return true;
	}
	return query_tree_walker(query, gp_slice_cte_ref_walker,
							 unconstify(char *, ctename), 0);
}

/*
 * The tree of a query holds no reference to a CTE of a level above it:
 * the SQL of a fragment carries the lists of the CTEs of its own query
 * alone, and a reference upward names a CTE no segment holds
 */
static bool
gp_slice_cte_ref_query(Query *query, bool skip_having);

static bool
gp_slice_cte_ref_query(Query *query, bool skip_having)
{
	ListCell   *lc;

	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_CTE && rte->ctelevelsup != 0)
			return true;
		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			gp_slice_cte_ref_query(rte->subquery, false))
			return true;
	}
	if (expression_tree_walker((Node *) query->targetList,
							   gp_slice_cte_ref_walker, NULL))
		return true;
	if (query->jointree != NULL &&
		gp_slice_cte_ref_walker(query->jointree->quals, NULL))
		return true;
	if (expression_tree_walker((Node *) query->sortClause,
							   gp_slice_cte_ref_walker, NULL))
		return true;
	if (gp_slice_cte_ref_walker(query->limitCount, NULL) ||
		gp_slice_cte_ref_walker(query->limitOffset, NULL))
		return true;
	return !skip_having &&
		gp_slice_cte_ref_walker(query->havingQual, NULL);
}

/*
 * Whether the query reads a CTE of a level above it anywhere but its own
 * having: the having of the query rides no fragment, and the sublinks of
 * it read the answers the coordinator finishes above the combine, while
 * a CTE any other part reads would have the fragment name a CTE no
 * segment holds
 */
static bool
gp_slice_query_cte_refs(Query *parse)
{
	ListCell   *lc;
	Index		rti = 0;

	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		rti++;
		if (rte->rtekind == RTE_CTE &&
			(rte->ctelevelsup != 0 ||
			 gp_slice_join_tree_refs((Node *) parse->jointree, rti)))
			return true;
		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			gp_slice_cte_ref_query(rte->subquery, false))
			return true;
	}
	return parse->jointree != NULL &&
		gp_slice_cte_ref_walker(parse->jointree->quals, NULL);
}

static Query *gp_slice_join_detect(Query *parse, bool ctes);

Query *
gp_slice_join_query(Query *parse)
{
	return gp_slice_join_detect(parse, false);
}

/*
 * The detection of the join for the statement itself, the one the planner
 * hook runs: the bodies of the CTEs the statement reads belong to the
 * walk of the single segment the way the tables of every level belong.  A
 * body, a branch or a probe another machinery asks the detection about
 * keeps its CTEs out of the walk: the machinery reads the answer as it
 * stands
 */
Query *
gp_slice_join_statement_query(Query *parse)
{
	return gp_slice_join_detect(parse, true);
}

/*
 * Whether the query is a join the segments can compute: distributed tables
 * joined so that every row of the join is on one segment — hashed tables
 * of one colocation group connected by the whole key, with replicated
 * tables anywhere.  An aggregate over the join is allowed when its
 * grouping covers the key of a hashed table, which is checked on the plan.
 * A copy of the query is returned, or NULL when it is not such a join.
 */
static Query *
gp_slice_join_detect(Query *parse, bool ctes)
{
	List	   *tables = NIL;
	List	   *conds = NIL;
	bool		nested = false;
	bool		whole = false;
	bool		windows;
	bool		deep;
	ListCell   *lc;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT)
		return NULL;
	/*
	 * A query the partial machinery cannot split — grouping sets, or a
	 * window riding above a join — passes when the plan can move every
	 * table of every level whole to one segment: the walk of the plan
	 * decides, and the checks the sublinks of the probes need keep out
	 */
	/*
	 * The statement alone groups the windows of the bodies of its CTEs
	 * with the windows of the levels below the top: a body, a branch or a
	 * probe of another machinery keeps to the levels of its own
	 */
	windows = gp_slice_single_has_windows(parse) ||
		(ctes && gp_slice_query_cte_refs(parse) &&
		 gp_slice_single_has_windows_ctes(parse));
	deep = !parse->hasWindowFuncs && windows;
	whole = (parse->groupingSets != NIL ||
			 (parse->hasWindowFuncs && !parse->hasAggs) ||
			 windows) &&
		parse->setOperations == NULL &&
		!parse->hasTargetSRFs &&
		!parse->hasRowSecurity &&
		parse->rowMarks == NIL &&
		!gp_dispatch_in_xact();
	/*
	 * A window of the query rides above the slice: the machinery answers
	 * the grouped rows of the join whole, and the window reads them whole
	 */
	if (parse->setOperations != NULL ||
		parse->rowMarks != NIL ||
		(!whole && parse->groupingSets != NIL) ||
		(parse->distinctClause != NIL && !gp_slice_arm_distinct_ok &&
		 !gp_bcast_distinct_ok))
		return NULL;
	/*
	 * The fragment of the whole query carries the CTEs with their bodies,
	 * where a slice of the top level alone would name a CTE no segment
	 * holds: a statement that groups a window in a body of a CTE reads
	 * its CTEs freely
	 */
	if (parse->cteList != NIL && !(ctes && deep) &&
		gp_slice_query_cte_refs(parse))
		return NULL;
	if (!IsA(parse->jointree, FromExpr) || parse->jointree->fromlist == NIL)
		return NULL;

	/*
	 * The planner flattens a top-level UNION ALL into an appendrel, and
	 * the entry of the appendrel in the range table is no table of a
	 * join: the branches are planned apart, and the union is answered by
	 * the slices of the branches
	 */
	if (gp_slice_from_union_parent(parse, (Node *) parse->jointree))
		return NULL;
	/*
	 * A statement that groups a window in a body of a CTE reads the tables
	 * of every level the way the walk of the single segment pulls them:
	 * the references to the answers of the CTEs carry no tables, and the
	 * tables of the bodies ride with the tables of the levels
	 */
	if (ctes && deep && gp_slice_query_cte_refs(parse))
	{
		if (!gp_slice_single_tables(parse, &tables))
			return NULL;
	}
	else if (!gp_slice_join_from(parse, &tables, &conds))
		return NULL;
	if (!whole && !gp_slice_join_sublinks(parse, &tables, &conds))
		return NULL;
	if (list_length(tables) < 2)
		return NULL;

	/*
	 * The base tables of derived tables and the probes of sublinks are
	 * placed by the plan of the join, which the checks of the detection
	 * cannot see
	 */
	foreach(lc, tables)
	{
		if (((GpJoinTable *) lfirst(lc))->depth > 0)
		{
			nested = true;
			break;
		}
	}

	/* The tables of every level of a whole query move to one segment */
	if (whole)
		return gp_slice_query_copy(parse);

	/*
	 * Large derived joins wait for a cost bound on their nested Motion.  A
	 * derived outer join cannot be rewritten into Motion at the top level,
	 * but a grouped aggregate over it can redistribute the whole derived
	 * answer, unless a full join keeps it whole on one segment alone.  A
	 * join whose depth-one tables the placement of the probes can answer
	 * passes either way: the plan builds the motion the detection only
	 * asks about here
	 */
	if (gp_slice_join_derived(parse) &&
		!gp_slice_join_outer_mixed_level(parse) &&
		(!gp_slice_join_all_inner_levels(tables) ||
		 !gp_slice_join_motion_affordable(parse, tables, conds)))
	{
		if ((!parse->hasAggs || parse->groupClause == NIL ||
			 !gp_slice_join_motion_affordable(parse, tables, conds) ||
			 gp_slice_join_derived_full(parse)) &&
			(!nested ||
			 !gp_slice_join_probe_motion(parse, tables, conds, true)))
			return NULL;
	}
	if (!gp_slice_join_colocated(parse, tables, conds))
	{
		GpJoinTable *stay;
		List	   *moves;
		bool		bc;
		bool		rd;
		bool		bl;

		if (gp_dispatch_in_xact())
			return NULL;
		bc = gp_slice_join_broadcast_component(parse, tables, conds,
											   &stay, &moves);
		rd = !bc &&
			gp_slice_join_redistributable(parse, tables, conds,
										  &stay, &moves);
		bl = !bc && !rd && gp_slice_join_broadcastable(tables);
		if (list_length(tables) > 2 &&
			!bc && !rd && !bl &&
			(!nested ||
			 !gp_slice_join_probe_motion(parse, tables, conds, true)) &&
			!(parse->hasAggs &&
			  !parse->hasWindowFuncs &&
			  !parse->distinctClause &&
			  parse->cteList == NIL &&
			  !gp_slice_has_distinct_aggs(parse)))
			return NULL;
	}

	return gp_slice_query_copy(parse);
}
/*
 * The aggregate of one join grouped by grouping sets: the sets group the
 * rows of the join everywhere, and the groups of a set that misses a key
 * of the distribution stand on every segment, so the aggregate moves
 * through the partial columns of the sums, the counts and the squares,
 * whose combine the coordinator sums up per set.  The join reads the way
 * the machinery of the join answers it: colocated, of tables the segments
 * hold
 */
static Query *
gp_slice_rollup_query(Query *query)
{
	List	   *tables = NIL;
	List	   *conds = NIL;
	ListCell   *lc;

	if (!IsUnderPostmaster || query->commandType != CMD_SELECT ||
		query->setOperations != NULL || query->cteList != NIL ||
		query->hasWindowFuncs || query->hasSubLinks ||
		query->hasTargetSRFs || query->hasRowSecurity ||
		query->distinctClause != NIL || query->rowMarks != NIL ||
		query->groupingSets == NIL || query->groupClause == NIL)
		return NULL;
	if (!IsA(query->jointree, FromExpr) || query->jointree->fromlist == NIL)
		return NULL;
	if (!gp_slice_join_from(query, &tables, &conds))
		return NULL;
	if (!gp_slice_join_sublinks(query, &tables, &conds))
		return NULL;
	if (!gp_slice_join_load_policies(query, tables))
		return NULL;
	if (list_length(tables) < 2)
		return NULL;
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (!table->policy.replicated &&
			(table->policy.nbuckets <= 0 ||
			 gp_policy_has_coordinator(&table->policy)))
			return NULL;
	}
	if (!gp_slice_join_colocated(query, tables, conds))
		return NULL;
	return gp_slice_query_copy(query);
}

/*
 * The wrappers of the query read, somewhere under them, the aggregate of
 * one join grouped by grouping sets: every wrapper reads the one subquery
 * of its FROM clause, and the windows and the filters among them keep the
 * coordinator above the slice.  A wrapper that keeps a set operation, a
 * CTE or a sublink of its own answers for the query whole
 */
Query *
gp_slice_rollup_chain_query(Query *parse)
{
	Query	   *query = parse;

	while (query != NULL)
	{
		RangeTblEntry *rte;

		/*
		 * The first candidate of the chain answers: the plan reads its
		 * wrappers outermost first, and the scan of the aggregate the
		 * plan holds is the scan of the first candidate the chain holds
		 */
		if (gp_slice_rollup_query(query) != NULL)
			return gp_slice_query_copy(query);
		if (query->commandType != CMD_SELECT ||
			query->setOperations != NULL || query->cteList != NIL ||
			query->hasSubLinks || query->hasRowSecurity ||
			!IsA(query->jointree, FromExpr) ||
			list_length(query->jointree->fromlist) != 1 ||
			!IsA(linitial(query->jointree->fromlist), RangeTblRef))
			return NULL;
		rte = rt_fetch(linitial_node(RangeTblRef,
									 query->jointree->fromlist)->rtindex,
					   query->rtable);
		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
			rte->lateral || rte->self_reference)
			return NULL;
		query = rte->subquery;
	}
	return NULL;
}

/*
 * Run the grouped-set aggregate on the segments.  The wrappers of the
 * query keep the plan of the coordinator above the slice, and the combine
 * of the aggregate keeps the sets of the query, whose groups the partials
 * of every segment feed
 */
/*
 * The scan of the query the machinery answers: the one whose subplan is
 * the grouped-set aggregate, past its sorts.  The wrappers between keep
 * their plans: the windows, the filters and the projections read the
 * answer the segments bring
 */
static Plan **
gp_slice_rollup_slot(Plan *plan)
{
	while (plan != NULL)
	{
		if (IsA(plan, SubqueryScan))
		{
			SubqueryScan *scan = (SubqueryScan *) plan;
			Plan	   *node = scan->subplan;

			while (node != NULL && (IsA(node, Sort) || IsA(node, Limit) ||
									IsA(node, IncrementalSort) ||
									IsA(node, Result)))
				node = node->lefttree;
			if (node != NULL && IsA(node, Agg) &&
				((Agg *) node)->groupingSets != NIL &&
				(((Agg *) node)->aggstrategy == AGG_SORTED ||
				 ((Agg *) node)->aggstrategy == AGG_MIXED))
				return &scan->subplan;
			plan = scan->subplan;
			continue;
		}
		if (plan->righttree != NULL || plan->lefttree == NULL ||
			!(IsA(plan, Sort) || IsA(plan, IncrementalSort) ||
			  IsA(plan, Limit) || IsA(plan, Result) || IsA(plan, WindowAgg)))
			return NULL;
		plan = plan->lefttree;
	}
	return NULL;
}

bool
gp_slice_rollup_chain_plan(Query *cand, PlannedStmt *stmt)
{
	Plan	  **slot;
	Index		rti = 0;
	PlannedStmt sub;
	Plan	   *plan;
	Plan	   *parent = NULL;
	bool		sort_above = false;
	bool		done;

	/*
	 * The aggregate of the query itself, under the sorts and the limit of
	 * it: the columns of its slice name themselves by the entries of the
	 * query, which are the entries of the statement, and no rename reads
	 * them
	 */
	plan = stmt->planTree;
	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit)))
	{
		if (IsA(plan, Sort))
			sort_above = true;
		parent = plan;
		plan = plan->lefttree;
	}
	if (plan != NULL && IsA(plan, Agg) &&
		((Agg *) plan)->groupingSets != NIL &&
		(((Agg *) plan)->aggstrategy == AGG_SORTED ||
		 ((Agg *) plan)->aggstrategy == AGG_MIXED))
	{
		done = gp_slice_join_partial(cand, stmt, plan, parent, sort_above,
									 false);
		return done;
	}

	slot = gp_slice_rollup_slot(stmt->planTree);
	if (slot == NULL)
		return false;
	rti = ((SubqueryScan *) *slot)->scan.scanrelid;
	plan = *slot;
	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit)))
	{
		if (IsA(plan, Sort))
			sort_above = true;
		parent = plan;
		plan = plan->lefttree;
	}
	memcpy(&sub, stmt, sizeof(PlannedStmt));
	sub.planTree = *slot;
	done = gp_slice_join_partial(cand, &sub, plan, parent, sort_above, false);
	if (!done)
		return false;
	gp_slice_arm_slice_rename(sub.planTree, rti, stmt);

	/*
	 * The columns of a scan name themselves by the place of their index,
	 * which the deparse of the statement does not read: the columns of the
	 * sort that reads the scan name themselves as the renamed columns of
	 * the answer, the way the columns of a CTE do.  A sort keeps no plan
	 * of its own (a sort hands the tuples of its input up whole), so the
	 * columns exist for the explain alone
	 */
	if (plan->lefttree != NULL && IsA(plan->lefttree, Sort))
		((Sort *) plan->lefttree)->plan.targetlist =
			copyObject(((CustomScan *) plan->lefttree->lefttree)->custom_scan_tlist);
	*slot = sub.planTree;
	return true;
}

/*
 * The candidate of one arm: its alias in the query and its aggregate */
typedef struct GpSublinkCand
{
	char	   *alias;
	Query	   *query;
} GpSublinkCand;

static bool gp_slice_has_sublink(Node *node);
static bool
gp_slice_sublink_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
	{
		*(bool *) context = true;
		return true;
	}
	return expression_tree_walker(node, gp_slice_sublink_walker, context);
}

/*
 * The candidate of an arm of the FROM clause: one aggregate over one
 * hashed table, grouped by the keys of it, whose condition reads the
 * aggregates and a sublink of its own.  The segments answer the partial
 * columns of the groups whole, and the condition of the aggregate, whose
 * sublink the planner has turned into a parameter, stays on the
 * coordinator above the combine
 */
static Query *
gp_slice_sublink_candidate(Query *sq)
{
	RangeTblEntry *rte;
	GpPolicy	policy;

	if (sq->commandType != CMD_SELECT || !sq->hasAggs ||
		sq->hasWindowFuncs || !sq->hasSubLinks ||
		sq->setOperations != NULL || sq->cteList != NIL ||
		sq->groupingSets != NIL || sq->distinctClause != NIL ||
		sq->rowMarks != NIL || sq->limitCount != NULL ||
		sq->limitOffset != NULL || sq->sortClause != NIL ||
		sq->havingQual == NULL)
		return NULL;
	if (!IsA(sq->jointree, FromExpr) ||
		list_length(sq->jointree->fromlist) != 1 ||
		!IsA(linitial(sq->jointree->fromlist), RangeTblRef))
		return NULL;
	rte = rt_fetch(linitial_node(RangeTblRef,
								 sq->jointree->fromlist)->rtindex,
				   sq->rtable);
	if (rte->rtekind != RTE_RELATION || !gp_policy_get(rte->relid, &policy) ||
		policy.replicated || policy.nbuckets <= 0 ||
		gp_policy_has_coordinator(&policy))
		return NULL;

	/*
	 * The sublinks ride the condition alone: the answer of the segments
	 * carries the groups of the table whole, and a sublink among the
	 * columns would read a share of the table for a whole
	 */
	if (gp_slice_has_sublink((Node *) sq->targetList) ||
		!gp_slice_has_sublink((Node *) sq->havingQual))
		return NULL;

	/* A correlated sublink would read the rows of one segment for a whole */
	if (contain_vars_of_level((Node *) sq->havingQual, 1))
		return NULL;
	return sq;
}

/* Whether the expression carries a sublink anywhere */
static bool
gp_slice_has_sublink(Node *node)
{
	bool		found = false;

	(void) expression_tree_walker(node, gp_slice_sublink_walker, &found);
	return found;
}

/*
 * The arms of the FROM clause read, somewhere under their wrappers, the
 * aggregate of one table whose condition carries a sublink: the wrappers
 * read the one subquery of their FROM clause each, and the aggregate
 * keeps the groups of the table whole on the segments.  The arms stand in
 * the entries of the range table of the query
 */
static void
gp_slice_sublink_walk(Query *query, const char *refalias, List **cands)
{
	RangeTblEntry *rte;
	Query	   *cand;

	cand = gp_slice_sublink_candidate(query);
	if (cand != NULL)
	{
		GpSublinkCand *c = palloc(sizeof(GpSublinkCand));

		c->alias = pstrdup(refalias);
		c->query = gp_slice_query_copy(cand);
		*cands = lappend(*cands, c);
		return;
	}
	if (query->commandType != CMD_SELECT ||
		query->setOperations != NULL || query->cteList != NIL ||
		!IsA(query->jointree, FromExpr) ||
		list_length(query->jointree->fromlist) != 1 ||
		!IsA(linitial(query->jointree->fromlist), RangeTblRef))
		return;
	rte = rt_fetch(linitial_node(RangeTblRef,
								 query->jointree->fromlist)->rtindex,
				   query->rtable);
	if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
		rte->lateral || rte->self_reference)
		return;
	gp_slice_sublink_walk(rte->subquery, rte->eref->aliasname, cands);
}

/*
 * The scan of the candidate of one arm: the scan names its entry by the
 * alias the query gave the arm, and the aggregate stands past the sorts
 * of the plan
 */
static Plan **
gp_slice_sublink_slot(Plan *plan, PlannedStmt *stmt, const char *alias)
{
	Plan	  **left;

	if (plan == NULL)
		return NULL;
	if (IsA(plan, SubqueryScan))
	{
		SubqueryScan *scan = (SubqueryScan *) plan;
		RangeTblEntry *rte;
		Plan	   *node;

		if (scan->scan.scanrelid <= 0 ||
			scan->scan.scanrelid > list_length(stmt->rtable))
			return NULL;
		rte = rt_fetch(scan->scan.scanrelid, stmt->rtable);
		if (rte->eref != NULL && rte->eref->aliasname != NULL &&
			strcmp(rte->eref->aliasname, alias) == 0)
		{
			node = scan->subplan;
			while (node != NULL && (IsA(node, Sort) || IsA(node, Limit) ||
									IsA(node, IncrementalSort) ||
									IsA(node, Result)))
				node = node->lefttree;
			if (node != NULL && IsA(node, Agg) &&
				((Agg *) node)->groupingSets == NIL)
				return &scan->subplan;
			return NULL;
		}
		return gp_slice_sublink_slot(scan->subplan, stmt, alias);
	}
	left = gp_slice_sublink_slot(plan->lefttree, stmt, alias);
	if (left != NULL || plan->righttree == NULL)
		return left;
	return gp_slice_sublink_slot(plan->righttree, stmt, alias);
}

List *
gp_slice_sublink_query(Query *parse)
{
	List	   *cands = NIL;
	ListCell   *lc;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		parse->hasSubLinks || parse->setOperations != NULL ||
		parse->cteList != NIL || parse->groupingSets != NIL)
		return NIL;
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL ||
			rte->lateral || rte->self_reference)
			continue;
		gp_slice_sublink_walk(rte->subquery, rte->eref->aliasname, &cands);
	}
	return cands;
}

/*
 * Run the aggregate of every arm on the segments: the segments answer the
 * partial columns of the groups whole, and the condition of the
 * aggregate, whose sublink the planner turned into a parameter, stays on
 * the coordinator above the combine.  An arm whose slice the machinery
 * refuses keeps its plan, and the join reads its rows whole either way
 */
bool
gp_slice_sublink_plan(Query *parse, List *cands, PlannedStmt *stmt)
{
	ListCell   *lc;
	bool		replaced = false;

	foreach(lc, cands)
	{
		GpSublinkCand *c = lfirst(lc);
		Plan	  **slot;
		Index		rti = 0;
		PlannedStmt sub;
		Plan	   *plan;
		Plan	   *parent = NULL;
		bool		sort_above = false;
		bool		done;

		slot = gp_slice_sublink_slot(stmt->planTree, stmt, c->alias);
		if (slot == NULL)
			continue;
		rti = ((SubqueryScan *) *slot)->scan.scanrelid;
		plan = *slot;
		while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit)))
		{
			if (IsA(plan, Sort))
				sort_above = true;
			parent = plan;
			plan = plan->lefttree;
		}
		memcpy(&sub, stmt, sizeof(PlannedStmt));
		sub.planTree = *slot;
		done = gp_slice_join_partial(c->query, &sub, plan, parent,
									 sort_above, false);
		if (!done)
			continue;
		gp_slice_arm_slice_rename(sub.planTree, rti, stmt);
		*slot = sub.planTree;
		replaced = true;
	}
	return replaced;
}

/* The outer references of an expression tree of one body of an EXISTS */
static bool
gp_slice_exists_outer_walker(Node *node, List **outers)
{
	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		if (((Var *) node)->varlevelsup > 0)
			*outers = lappend(*outers, node);
		return false;
	}
	if (IsA(node, Query))
		return false;
	return expression_tree_walker(node, gp_slice_exists_outer_walker, outers);
}

/* The equalities of one column of the outer query and one column of a body */
static bool
gp_slice_exists_correlations(Node *node, List **corrs)
{
	if (node == NULL || IsA(node, Query))
		return false;
	if (IsA(node, OpExpr) && list_length(((OpExpr *) node)->args) == 2)
	{
		Node	   *l = linitial(((OpExpr *) node)->args);
		Node	   *r = lsecond(((OpExpr *) node)->args);

		if (IsA(l, Var) && IsA(r, Var) &&
			(((Var *) l)->varlevelsup > 0) != (((Var *) r)->varlevelsup > 0))
			*corrs = lappend(*corrs, node);
		return false;
	}
	return expression_tree_walker(node, gp_slice_exists_correlations, corrs);
}

/* The conditions of a body without one equality, the correlation of it gone */
static Node *
gp_slice_exists_strip(Node *quals, OpExpr *corr)
{
	if (quals == NULL)
		return NULL;
	if ((Node *) corr == quals)
		return NULL;
	if (IsA(quals, BoolExpr) && ((BoolExpr *) quals)->boolop == AND_EXPR)
	{
		List	   *kept = NIL;
		ListCell   *lc;

		foreach(lc, ((BoolExpr *) quals)->args)
		{
			Node	   *arg = gp_slice_exists_strip(lfirst(lc), corr);

			if (arg != NULL)
				kept = lappend(kept, arg);
		}
		if (kept == NIL)
			return NULL;
		if (list_length(kept) == 1)
			return linitial(kept);
		((BoolExpr *) quals)->args = kept;
		return quals;
	}
	return quals;
}

/*
 * The column of the outer query inside one body reads the column of the
 * body: the correlation of the body equates the two, the conditions of the
 * body keep their meaning and the body reads uncorrelated
 */
static bool
gp_slice_exists_outer_fix_walker(Node *node, void *context)
{
	List	   *pair = (List *) context;
	Var		   *o = linitial(pair);
	Var		   *local = lsecond(pair);

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *v = (Var *) node;

		if (v->varlevelsup > 0 && v->varno == o->varno &&
			v->varattno == o->varattno && v->vartype == o->vartype)
			*v = *local;
		return false;
	}
	return expression_tree_walker(node, gp_slice_exists_outer_fix_walker,
								  context);
}

/*
 * Whether the body of an existence turns into one branch of a union of the
 * columns the correlations name: a plain select of joins, no aggregates of
 * its own, one column of the outer query in its conditions, no volatile
 * function that the one evaluation of the union would run once instead of
 * once a row.  The column of the outer query and the column of the body
 * come back
 */
static bool
gp_slice_exists_body(Query *body, Var **outer, Var **inner)
{
	List	   *corrs = NIL;
	List	   *outers = NIL;
	OpExpr	   *corr;
	Var		   *o;
	Var		   *i;
	ListCell   *lc;

	if (body == NULL || !IsA(body, Query) ||
		body->commandType != CMD_SELECT ||
		body->hasAggs || body->hasWindowFuncs || body->hasSubLinks ||
		body->hasRowSecurity || body->setOperations != NULL ||
		body->cteList != NIL || body->groupClause != NIL ||
		body->groupingSets || body->windowClause != NIL ||
		body->distinctClause != NIL || body->sortClause != NIL ||
		body->havingQual != NULL || body->limitCount != NULL ||
		body->limitOffset != NULL || body->jointree == NULL ||
		contain_volatile_functions(body->jointree->quals))
		return false;	/*
	 * An outer join of the body answers rows the columns of its own
	 * relations do not carry, and the machinery of the outer joins of
	 * the query keeps such a condition with the coordinator
	 */
	foreach(lc, body->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_JOIN && rte->jointype != JOIN_INNER)
			return false;
	}
	/*
	 * The body of one relation alone rides to the segments by the
	 * machinery of the loci of its own: the machine of the exists
	 * groups reads the bodies of joins, whose tables the motion of one
	 * relation cannot carry
	 */
	if (list_length(body->rtable) < 2)
		return false;
	gp_slice_exists_correlations(body->jointree->quals, &corrs);
	if (list_length(corrs) != 1)
		return false;
	corr = linitial(corrs);
	o = (Var *) linitial(corr->args);
	i = (Var *) lsecond(corr->args);
	if (o->varlevelsup == 0)
	{
		o = (Var *) lsecond(corr->args);
		i = (Var *) linitial(corr->args);
	}
	if (i->varlevelsup != 0 || i->varattno <= 0)
		return false;
	gp_slice_exists_outer_walker(body->jointree->quals, &outers);
	foreach(lc, outers)
	{
		Var		   *v = lfirst(lc);

		if (v->varno != o->varno || v->varattno != o->varattno ||
			v->varlevelsup != o->varlevelsup || v->vartype != o->vartype)
			return false;
	}
	/*
	 * The equality of the columns alone turns into the condition of the
	 * ANY kind, for the machine of the union reads one equality alone
	 */
	if (corr->opno != LookupOperName(NULL, list_make1(makeString("=")),
									 o->vartype, i->vartype, true, -1))
		return false;
	*outer = o;
	*inner = i;
	return true;
}

/*
 * One conjunct of the conditions of the query, whose sublinks name one
 * column of the query alone, turns into one condition of the ANY kind over
 * the union of the columns of the bodies: the OR of existences reads one
 * hashed scan of the union, and the negations of the existences read its
 * negation, instead of one evaluation of a subplan a row.  The columns of
 * the branches keep a condition of their own, that a null of a branch not
 * turn the negation of the existence away from a row it answers
 */
static bool
gp_slice_exists_any_conj(Node *conj, Node **replacement)
{
	List	   *subs = NIL;
	List	   *branches = NIL;
	Var		   *outer = NULL;
	Var		   *inner = NULL;
	OpExpr	   *corr;
	OpExpr	   *combine;
	Param	   *param;
	Oid			opno;
	SubLink    *any;
	Query	   *unionquery;
	bool		negated = false;
	ListCell   *lc;
	int			p;

	if (IsA(conj, BoolExpr) && ((BoolExpr *) conj)->boolop == OR_EXPR)
	{
		foreach(lc, ((BoolExpr *) conj)->args)
		{
			Node	   *arg = lfirst(lc);

			if (!IsA(arg, SubLink) ||
				((SubLink *) arg)->subLinkType != EXISTS_SUBLINK)
				return false;
			subs = lappend(subs, arg);
		}
	}
	else if (IsA(conj, BoolExpr) && ((BoolExpr *) conj)->boolop == AND_EXPR)
	{
		foreach(lc, ((BoolExpr *) conj)->args)
		{
			Node	   *arg = lfirst(lc);
			BoolExpr   *notexpr;

			if (!IsA(arg, BoolExpr) || ((BoolExpr *) arg)->boolop != NOT_EXPR ||
				list_length(((BoolExpr *) arg)->args) != 1 ||
				!IsA(linitial(((BoolExpr *) arg)->args), SubLink))
				return false;
			notexpr = (BoolExpr *) arg;
			if (((SubLink *) linitial(notexpr->args))->subLinkType !=
				EXISTS_SUBLINK)
				return false;
			negated = true;
			subs = lappend(subs, linitial(notexpr->args));
		}
	}
	else if (IsA(conj, SubLink) &&
			 ((SubLink *) conj)->subLinkType == EXISTS_SUBLINK)
	{
		subs = lappend(subs, conj);
	}
	else
		return false;
	foreach(lc, subs)
	{
		SubLink    *sub = lfirst(lc);
		Var		   *o;
		Var		   *i;

		if (!gp_slice_exists_body((Query *) sub->subselect, &o, &i))
			return false;
		if (outer == NULL)
		{
			outer = o;
			inner = i;
		}
		else if (outer->varno != o->varno || outer->varattno != o->varattno ||
				 outer->varlevelsup != o->varlevelsup ||
				 i->vartype != inner->vartype ||
				 i->vartypmod != inner->vartypmod)
			return false;	}

	if (outer->vartype != inner->vartype ||
		outer->vartypmod != inner->vartypmod)
		return false;

	foreach(lc, subs)
	{
		SubLink    *sub = lfirst(lc);
		Query	   *branch = (Query *) copyObject(sub->subselect);
		List	   *corrs = NIL;
		NullTest   *nullt;
		Var		   *local;

		gp_slice_exists_correlations(branch->jointree->quals, &corrs);
		corr = linitial(corrs);
		local = (Var *) linitial(corr->args);
		if (local->varlevelsup > 0)
			local = (Var *) lsecond(corr->args);
		branch->jointree->quals =
			gp_slice_exists_strip(branch->jointree->quals, corr);
		gp_slice_exists_outer_fix_walker(branch->jointree->quals,
										 list_make2(outer, local));
		if (negated)
		{
			nullt = makeNode(NullTest);
			nullt->arg = (Expr *) copyObject(local);
			nullt->nulltesttype = IS_NOT_NULL;
			nullt->argisrow = false;
			nullt->location = -1;
			branch->jointree->quals = branch->jointree->quals != NULL ?
				(Node *) make_ands_explicit(list_make2(branch->jointree->quals,
													   (Node *) nullt)) :
				(Node *) nullt;
		}
		branch->targetList = list_make1(makeTargetEntry((Expr *) copyObject(local),
														1, "gp_col",
														false));
		branches = lappend(branches, branch);
	}

	/*
	 * The union of the branches, read back through the parser: the query
	 * of the union carries the shape of the branches of one column the
	 * planner reads hashed once
	 */
	{
		StringInfoData u;

		initStringInfo(&u);
		for (p = 0; p < list_length(branches); p++)
			appendStringInfo(&u, "%s%s",
							 p > 0 ? " UNION " : "",
							 pg_get_querydef(list_nth(branches, p), false));
		unionquery = parse_analyze_fixedparams(
			linitial(pg_parse_query(u.data)), u.data, NULL, 0, NULL);
	}
	/*
	 * The condition of the ANY kind, the way the parser reads it: the
	 * column of the query on one side of the equality, and a parameter of
	 * the subquery output on the other
	 */
	/*
	 * The condition reads the way the parser of the server reads one
	 * equality against the output of one subquery: the column of the
	 * query on one side, and the parameter of the column of the subquery
	 * on the other
	 */
	opno = LookupOperName(NULL, list_make1(makeString("=")),
						  outer->vartype, inner->vartype, true, -1);
	if (!OidIsValid(opno) || !OidIsValid(get_opcode(opno)))
		return false;
	param = makeNode(Param);
	param->paramkind = PARAM_SUBLINK;
	param->paramid = 1;
	param->paramtype = inner->vartype;
	param->paramtypmod = inner->vartypmod;
	param->paramcollid = exprCollation((Node *) inner);
	param->location = -1;
	combine = makeNode(OpExpr);
	combine->opno = opno;
	combine->opfuncid = get_opcode(opno);
	combine->opresulttype = BOOLOID;
	combine->opcollid = InvalidOid;
	combine->inputcollid = exprCollation((Node *) inner) != InvalidOid ?
		exprCollation((Node *) inner) : exprCollation((Node *) outer);
	combine->location = -1;
	any = makeNode(SubLink);
	any->subLinkType = ANY_SUBLINK;
	any->subLinkId = 1;
	any->location = -1;
	any->operName = NIL;
	any->testexpr = (Node *) copyObject(outer);
	((Var *) any->testexpr)->varlevelsup = 0;
	any->subselect = (Node *) unionquery;
	combine->args = list_make2(any->testexpr, (Node *) param);
	any->testexpr = (Node *) combine;
	if (negated)
	{
		BoolExpr   *notexpr = makeNode(BoolExpr);

		notexpr->boolop = NOT_EXPR;
		notexpr->args = list_make1(any);
		notexpr->location = -1;
		*replacement = (Node *) notexpr;
	}
	else
		*replacement = (Node *) any;
	return true;
}

/*
 * The conjuncts of the conditions of the query, the OR of existences and
 * the negations of existences among them, turn into conditions of the ANY
 * kind over the unions of the columns of their bodies, the way the
 * planner of the query reads them hashed once instead of a subplan a row.
 * The subqueries of the query turn their own sublinks the same way
 */
/*
 * The broadcast of the sets behind the ANY sublinks of the EXISTS
 * groups: the group of the exists machine is answered as the column of
 * a union of the branch joins, which the coordinator computes whole.
 * The union is answered by the slices of the branches now, and the
 * subselect reads the replicated set of the answer
 */
void		gp_bcast_any(Query *parse);

/* Whether the comparison of the set carries a row of the query */
static bool
contain_rowexpr_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, RowExpr))
		return true;
	if (IsA(node, Query))
		return false;
	return expression_tree_walker(node, contain_rowexpr_walker, context);
}

static bool
gp_bcast_any_walker(Node *node, void *context)
{
	SubLink    *sub;
	Query	   *subselect;
	char	   *setq;
	char	   *name;
	char	   *sql;
	bool		saved;
	bool		distinct_saved;
	int16		coltypmod = -1;
	Oid			coltype = InvalidOid;
	StringInfoData ins;
	StringInfoData vals;
	int			r;
	int			c;

	if (node == NULL)
		return false;
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, gp_bcast_any_walker,
								 context, 0);
	if (!IsA(node, SubLink) || ((SubLink *) node)->subLinkType != ANY_SUBLINK)
	{
		return expression_tree_walker(node, gp_bcast_any_walker, context);
	}
	sub = (SubLink *) node;
	/*
	 * The sets of the machine of the exists groups alone read the
	 * replicas: a sublink of the query of the user keeps its subselect,
	 * for the machinery of the machine does not number its parameters
	 */
	if (sub->subLinkId != 1)
		return false;
	if (!IsA(sub->subselect, Query))
		return false;
	/*
	 * The replica of the set reads one column alone, so the comparison of
	 * the row of the query against the set does not turn into a read of
	 * the replica: the rows compare whole
	 */
	if (contain_rowexpr_walker(sub->testexpr, NULL))
		return false;
	subselect = (Query *) sub->subselect;
	if (subselect->hasAggs || subselect->hasSubLinks ||
		subselect->limitCount != NULL)
		return false;
	setq = pg_get_querydef(gp_slice_time_copy(subselect), false);

	saved = gp_bcast_busy;
	distinct_saved = gp_bcast_distinct_ok;
	gp_bcast_busy = false;
	gp_bcast_distinct_ok = true;
	SPI_connect();

	/*
	 * The table of the replica lives in the schema the path of the
	 * session names first, and a session that names the schema of the
	 * catalog first grants no creation: the machinery of the query
	 * leaves such a query to the planner of the server
	 */
	{
		volatile bool errored = false;
		volatile bool ok = true;
		MemoryContext oldcxt = CurrentMemoryContext;
		char	   *msg = NULL;
		char	   *detail = NULL;

		/*
		 * The making of the replica runs in a subtransaction of its own.
		 * An error of it dies with the subtransaction, and the table of
		 * the replica with it: the subselect keeps its place in the
		 * query.  An error caught bare would leave the snapshot of the
		 * failed statement on the stack of the session, and the statement
		 * would end on the assertion of the portal
		 */
		BeginInternalSubTransaction("gp replica");

		PG_TRY();
		{
			/*
			 * Phase A: the set is answered by the slices of the branches
			 * when the machinery takes it, and by the coordinator when it
			 * does not; either way the rows of the set are here
			 */
			if (SPI_execute(setq, false, 0) != SPI_OK_SELECT ||
				SPI_processed == 0 || SPI_processed > 10000000)
				ok = false;
			if (ok)
			{
				coltype = TupleDescAttr(SPI_tuptable->tupdesc, 0)->atttypid;
				coltypmod = TupleDescAttr(SPI_tuptable->tupdesc, 0)->atttypmod;
			}

			/*
			 * The rows leave the result with the next SPI_execute: the
			 * typed values of the rows are written out once, and the
			 * empty table of the set and its filling read them.  The
			 * name and the strings of the rewrite outlive the SPI
			 * connection, so the name is named in the memory context of
			 * the session
			 */
			if (ok)
			{
				static int	gp_bcast_any_serial;
				MemoryContext oldcontext;

				oldcontext = MemoryContextSwitchTo(TopMemoryContext);
				name = psprintf("gp_any_%d_%d", MyProcPid,
								++gp_bcast_any_serial);
				MemoryContextSwitchTo(oldcontext);
			}
			if (ok)
			{
				initStringInfo(&vals);
				for (r = 0; r < (int) SPI_processed; r++)
				{
					appendStringInfoString(&vals, r > 0 ? ", (" : "(");
					for (c = 1; c <= (int) SPI_tuptable->tupdesc->natts; c++)
					{
						char	   *v = SPI_getvalue(SPI_tuptable->vals[r],
													 SPI_tuptable->tupdesc, c);
						char	   *typ = format_type_with_typemod(
							TupleDescAttr(SPI_tuptable->tupdesc,
										  c - 1)->atttypid,
							TupleDescAttr(SPI_tuptable->tupdesc,
										  c - 1)->atttypmod);

						appendStringInfoString(&vals, c > 1 ? ", " : "");
						if (v == NULL)
							appendStringInfo(&vals, "NULL::%s", typ);
						else
							appendStringInfo(&vals, "'%s'::%s", v, typ);
					}
					appendStringInfoString(&vals, ")");
				}

				initStringInfo(&ins);
				appendStringInfo(&ins,
								 "CREATE TABLE %s AS SELECT * FROM (VALUES ",
								 name);
				appendStringInfoString(&ins, vals.data);
				appendStringInfoString(&ins, ") q WHERE false");
				if (SPI_execute(ins.data, false, 0) != SPI_OK_UTILITY)
					ok = false;
				sql = psprintf("SELECT gp.distribute('%s', NULL)", name);
				if (ok && SPI_execute(sql, false, 0) != SPI_OK_SELECT)
					ok = false;
				if (ok)
				{
					initStringInfo(&ins);
					appendStringInfo(&ins,
									 "INSERT INTO %s SELECT * FROM (VALUES ",
									 name);
					appendStringInfoString(&ins, vals.data);
					appendStringInfoString(&ins, ") q");
					if (SPI_execute(ins.data, false, 0) != SPI_OK_INSERT)
						ok = false;
				}
			}
		}
		PG_CATCH();
		{
			ErrorData  *edata;

			/* The words of the error live past the subtransaction */
			MemoryContextSwitchTo(TopMemoryContext);
			edata = CopyErrorData();
			msg = pstrdup(edata->message);
			if (edata->detail != NULL)
				detail = pstrdup(edata->detail);
			FreeErrorData(edata);
			FlushErrorState();
			RollbackAndReleaseCurrentSubTransaction();
			errored = true;
		}
		PG_END_TRY();
		if (!errored)
			ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldcxt);

		/*
		 * The query goes on with the subselect of the user, and the
		 * session learns what turned the machinery away
		 */
		if (errored)
		{
			ereport(WARNING,
					errmsg("an ANY keeps its subselect: the replica of its set failed"),
					errdetail("%s%s%s", msg,
							  detail != NULL ? ": " : "",
							  detail != NULL ? detail : ""));
			pfree(msg);
			if (detail != NULL)
				pfree(detail);
		}
		if (errored || !ok)
		{
			gp_bcast_distinct_ok = distinct_saved;
			gp_bcast_busy = saved;
			SPI_finish();
			pfree(setq);
			return false;
		}
	}

	SPI_finish();

	/*
	 * The rewrite reads the replicated set: the nodes of the rewrite
	 * live in the memory context of the planner, for the context of the
	 * SPI connection died with its finish
	 */
	subselect->setOperations = NULL;
	subselect->jointree = makeFromExpr(NIL, NULL);
	{
		RangeTblEntry *rte = makeNode(RangeTblEntry);
		RangeTblRef *ref = makeNode(RangeTblRef);

		rte->rtekind = RTE_RELATION;
		rte->relid = DatumGetObjectId(DirectFunctionCall1(regclassin,
										CStringGetDatum(name)));
		rte->relkind = RELKIND_RELATION;
		rte->rellockmode = AccessShareLock;
		rte->eref = makeAlias(name, NIL);
		rte->inh = false;
		rte->inFromCl = true;
		subselect->rtable = list_make1(rte);
		addRTEPermissionInfo(&subselect->rteperminfos, rte)->requiredPerms =
			ACL_SELECT;
		ref->rtindex = 1;
		subselect->jointree->fromlist = list_make1((Node *) ref);
	}
	subselect->targetList = list_make1(makeTargetEntry(
		(Expr *) makeVar(1, 1, coltype, coltypmod, InvalidOid, 0),
		1, "gp_col", false));
	pfree(setq);
	pfree(name);
	return false;
}

/*
 * The broadcast of the sets behind the ANY sublinks of the EXISTS
 * groups of the query
 */
void
gp_bcast_any(Query *parse)
{
	if (!IsUnderPostmaster || gp_bcast_busy || parse == NULL ||
		parse->commandType != CMD_SELECT || !parse->hasSubLinks)
		return;

	/*
	 * The functions of the extension live in one database: a database
	 * they do not live in takes no materialization, and the tests of
	 * PostgreSQL keep their answers
	 */
	if (get_extension_oid("gp", true) == InvalidOid)
		return;
	query_tree_walker(parse, gp_bcast_any_walker, NULL, 0);
}

/*
 * The walk of one level of the AND of the conditions: the conjuncts
 * that the exists machine takes are replaced in place, and the nested
 * ANDs of the level are walked too, for the parser leaves the
 * conjunctions of the WHERE left-deep and the conjuncts of the
 * broadcast live at every depth
 */
static bool
gp_slice_exists_any_args(List *args)
{
	bool		mutated = false;
	ListCell   *lc;

	foreach(lc, args)
	{
		Node	   *conj = lfirst(lc);
		Node	   *replacement = NULL;

		if (IsA(conj, BoolExpr) && ((BoolExpr *) conj)->boolop == AND_EXPR)
		{
			if (gp_slice_exists_any_args(((BoolExpr *) conj)->args))
				mutated = true;
			continue;
		}
		if (!gp_slice_exists_any_conj(conj, &replacement))
			continue;
		lfirst(lc) = replacement;
		mutated = true;
	}
	return mutated;
}

/* The sublinks of one level of the conditions of the query */
static bool
gp_slice_exists_sublink_walker(Node *node, List **subs)
{
	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
	{
		*subs = lappend(*subs, node);
		return false;
	}
	if (IsA(node, Query))
		return false;
	return expression_tree_walker(node, gp_slice_exists_sublink_walker, subs);
}

void
gp_slice_exists_any(Query *parse)
{
	ListCell   *lc;
	List	   *subs = NIL;
	bool		mutated = false;

	if (parse->jointree == NULL)
		return;
	/*
	 * The functions of the extension live in one database: a database
	 * they do not live in keeps the conditions of the query the way the
	 * planner of the server reads them, and the tests of PostgreSQL keep
	 * their answers
	 */
	if (get_extension_oid("gp", true) == InvalidOid)
		return;
	/*
	 * An outer join of the level keeps the query with the coordinator,
	 * the way the machinery of the outer joins reads it: the groups of
	 * the exists machine leave such a level to that machinery
	 */
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_JOIN && rte->jointype != JOIN_INNER)
			return;
	}
	/*
	 * The sublinks of the EXPR and the MULTIEXPR kinds keep parameters the
	 * machine of the ANY kind does not number: one of them beside the
	 * groups of the exists machine breaks the reading of the conditions,
	 * so a level with one of them plans the way the planner of the server
	 * reads it, untouched
	 */
	gp_slice_exists_sublink_walker(parse->jointree->quals, &subs);
	foreach(lc, subs)
	{
		SubLink    *sub = lfirst(lc);

		if (sub->subLinkType != EXISTS_SUBLINK)
			return;
	}
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL)
			gp_slice_exists_any(rte->subquery);
	}
	if (parse->jointree->quals == NULL)
		return;
	if (IsA(parse->jointree->quals, BoolExpr) &&
		((BoolExpr *) parse->jointree->quals)->boolop == AND_EXPR)
		mutated = gp_slice_exists_any_args(
			((BoolExpr *) parse->jointree->quals)->args);
	else
	{
		Node	   *replacement = NULL;

		if (gp_slice_exists_any_conj(parse->jointree->quals, &replacement))
		{
			parse->jointree->quals = replacement;
			mutated = true;
		}
	}
	if (mutated)
		parse->hasSubLinks = true;
}

/*
 * The fragment replays the plan of the query on one segment, so every scan
 * it makes reads the local rows of that segment.  An init plan that scans
 * a distributed table would answer from one segment only: uncorrelated
 * sublinks become init plans, and nothing wires their scans through the
 * the coordinator (TPC-DS q09 keeps its bucket sublinks that way).
 */
static void
gp_slice_join_initplans_of(Plan *plan, List **subs)
{
	ListCell   *lc;

	if (plan == NULL)
		return;
	*subs = list_concat(*subs, plan->initPlan);
	gp_slice_join_initplans_of(plan->lefttree, subs);
	gp_slice_join_initplans_of(plan->righttree, subs);
	if (IsA(plan, Append))
		foreach(lc, ((Append *) plan)->appendplans)
			gp_slice_join_initplans_of(lfirst(lc), subs);
	if (IsA(plan, MergeAppend))
		foreach(lc, ((MergeAppend *) plan)->mergeplans)
			gp_slice_join_initplans_of(lfirst(lc), subs);
	if (IsA(plan, BitmapAnd))
		foreach(lc, ((BitmapAnd *) plan)->bitmapplans)
			gp_slice_join_initplans_of(lfirst(lc), subs);
	if (IsA(plan, BitmapOr))
		foreach(lc, ((BitmapOr *) plan)->bitmapplans)
			gp_slice_join_initplans_of(lfirst(lc), subs);
	if (IsA(plan, SubqueryScan))
		gp_slice_join_initplans_of(((SubqueryScan *) plan)->subplan, subs);
}

static Oid	gp_slice_peer_query_oid = InvalidOid;

/* The oid of gp.peer_query(text), looked up once per backend */
static Oid
gp_slice_peer_query(void)
{
	if (gp_slice_peer_query_oid == InvalidOid)
		gp_slice_peer_query_oid = DatumGetObjectId(DirectFunctionCall1(
													   regprocedurein,
													   CStringGetDatum("gp.peer_query(text)")));
	return gp_slice_peer_query_oid;
}

/*
 * Count the reads of the plan that make its answer vary by segment: a scan
 * of a distributed table of its own, a gp.peer_query the sublinks of the
 * query rewrote into, a slice, or a motion.  Scans under a gather custom
 * scan do not count: the gather pulls every row to the node that runs the
 * plan, so the answer is whole there, and so is a scan of a replicated
 * table.
 */
static void
gp_slice_join_plan_reads(PlannedStmt *stmt, Plan *plan, int *distributed)
{
	ListCell   *lc;

	if (plan == NULL)
		return;
	if (IsA(plan, SeqScan) || IsA(plan, IndexScan) ||
		IsA(plan, IndexOnlyScan) || IsA(plan, BitmapHeapScan))
	{
		RangeTblEntry *rte;
		GpPolicy	policy;
		Scan	   *scan = (Scan *) plan;

		if (scan->scanrelid > 0 &&
			scan->scanrelid <= list_length(stmt->rtable))
		{
			rte = rt_fetch(scan->scanrelid, stmt->rtable);
			if (rte->rtekind == RTE_RELATION &&
				gp_policy_get(rte->relid, &policy) &&
				!policy.replicated)
				(*distributed)++;
		}
	}
	if (IsA(plan, FunctionScan))
	{
		RangeTblEntry *rte = rt_fetch(((Scan *) plan)->scanrelid,
									  stmt->rtable);

		if (rte->rtekind == RTE_FUNCTION && rte->functions != NIL)
		{
			RangeTblFunction *rtf = linitial_node(RangeTblFunction,
												  rte->functions);
			FuncExpr   *func = (FuncExpr *) rtf->funcexpr;

			if (IsA(func, FuncExpr) && func->funcid == gp_slice_peer_query())
				(*distributed)++;
		}
	}
	if (IsA(plan, CustomScan))
	{
		CustomScan *custom = (CustomScan *) plan;

		if (custom->methods == &gp_slice_plan_methods ||
			gp_is_motion(&custom->scan.plan))
		{
			(*distributed)++;
			return;
		}
		if (gp_is_gather(&custom->scan.plan))
			return;
	}
	gp_slice_join_plan_reads(stmt, plan->lefttree, distributed);
	gp_slice_join_plan_reads(stmt, plan->righttree, distributed);
	if (IsA(plan, Append))
		foreach(lc, ((Append *) plan)->appendplans)
			gp_slice_join_plan_reads(stmt, lfirst(lc), distributed);
	if (IsA(plan, MergeAppend))
		foreach(lc, ((MergeAppend *) plan)->mergeplans)
			gp_slice_join_plan_reads(stmt, lfirst(lc), distributed);
	if (IsA(plan, BitmapAnd))
		foreach(lc, ((BitmapAnd *) plan)->bitmapplans)
			gp_slice_join_plan_reads(stmt, lfirst(lc), distributed);
	if (IsA(plan, BitmapOr))
		foreach(lc, ((BitmapOr *) plan)->bitmapplans)
			gp_slice_join_plan_reads(stmt, lfirst(lc), distributed);
	if (IsA(plan, SubqueryScan))
		gp_slice_join_plan_reads(stmt, ((SubqueryScan *) plan)->subplan,
								 distributed);
	if (IsA(plan, CustomScan))
		foreach(lc, ((CustomScan *) plan)->custom_plans)
			gp_slice_join_plan_reads(stmt, lfirst(lc), distributed);
}

static bool
gp_slice_join_initplan_distributed(PlannedStmt *stmt)
{
	List	   *subs = NIL;
	ListCell   *lc;

	gp_slice_join_initplans_of(stmt->planTree, &subs);
	foreach(lc, subs)
	{
		SubPlan    *sub = lfirst(lc);
		Plan	   *subplan;
		int			distributed = 0;

		if (!sub->isInitPlan || sub->plan_id <= 0 ||
			sub->plan_id > list_length(stmt->subplans))
			continue;
		subplan = (Plan *) list_nth(stmt->subplans, sub->plan_id - 1);
		gp_slice_join_plan_reads(stmt, subplan, &distributed);
		if (distributed > 0)
			return true;
	}
	return false;
}

/*
 * A global aggregate inside a derived table of the FROM list has no group
 * to stay on one segment: replayed on a segment it answers from the local
 * rows (TPC-DS q28 crosses five such derived tables).  Grouped aggregates
 * are fine: a group of the key lives on one segment, and a redistribution
 * by plain grouping columns lands every group whole.
 */
static bool
gp_slice_join_derived_global(Query *parse)
{
	foreach_node(RangeTblEntry, rte, parse->rtable)
		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			rte->subquery->hasAggs && rte->subquery->groupClause == NIL)
			return true;
	return false;
}

/*
 * The sublinks of an expression ride to the walk of the single-segment
 * slice: the walker answers a sublink with itself, so the walk descends
 * into its subselect as a level of its own
 */
static bool
gp_slice_single_links(Node *node, void *context)
{
	List	  **subs = context;

	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
	{
		*subs = lappend(*subs, node);
		return false;
	}
	return expression_tree_walker(node, gp_slice_single_links, context);
}

/* The sublinks of the tree of the joins of a level, and of its quals */
static void
gp_slice_single_jointree(Node *node, List **subs)
{
	ListCell   *lc;

	if (node == NULL)
		return;
	if (IsA(node, FromExpr))
	{
		foreach(lc, ((FromExpr *) node)->fromlist)
			gp_slice_single_jointree(lfirst(lc), subs);
		(void) gp_slice_single_links(((FromExpr *) node)->quals, subs);
		return;
	}
	if (IsA(node, JoinExpr))
	{
		gp_slice_single_jointree(((JoinExpr *) node)->larg, subs);
		gp_slice_single_jointree(((JoinExpr *) node)->rarg, subs);
		(void) gp_slice_single_links(((JoinExpr *) node)->quals, subs);
		return;
	}
	(void) gp_slice_single_links(node, subs);
}

/* The columns of one table that the tree of a level reads */
typedef struct GpSingleNeeded
{
	int			depth;			/* the depth of the query under the walk */
	Index		rti;			/* the entry the columns belong to */
	bool		wholerow;		/* a whole row or a system column rides */
	Bitmapset  *attnos;			/* the columns of the table seen so far */
} GpSingleNeeded;

/*
 * The columns of the table the tree reads: a column of the level the walk
 * pulls for counts at the depth of its own, never one a level below reads
 * for a level above its own
 */
static bool
gp_slice_single_needed_walker(Node *node, void *context)
{
	GpSingleNeeded *ctx = context;

	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		if (var->varlevelsup != (Index) ctx->depth || var->varno != ctx->rti)
			return false;
		if (var->varattno <= 0)
		{
			ctx->wholerow = true;
			return false;
		}
		ctx->attnos = bms_add_member(ctx->attnos, var->varattno);
		return false;
	}
	if (IsA(node, Query))
	{
		Query	   *query = (Query *) node;
		int			depth = ctx->depth;
		bool		found;

		ctx->depth = depth + 1;
		found = query_tree_walker(query, gp_slice_single_needed_walker,
								  ctx, 0);
		ctx->depth = depth;
		return found;
	}
	return expression_tree_walker(node, gp_slice_single_needed_walker, context);
}

/*
 * The columns of the table the level reads: the pull carries these alone,
 * and the columns nothing reads ride as typed nulls, so the wire carries
 * the values of the query, not the whole width of the table.  A table
 * whose whole rows ride keeps every column
 */
static Bitmapset *
gp_slice_single_needed(Query *parse, Index rti)
{
	GpSingleNeeded ctx;

	memset(&ctx, 0, sizeof(ctx));
	ctx.depth = 0;
	ctx.rti = rti;
	(void) query_tree_walker(parse, gp_slice_single_needed_walker, &ctx, 0);
	if (ctx.wholerow)
	{
		bms_free(ctx.attnos);
		return NULL;
	}
	return ctx.attnos;
}

/*
 * Whether a query of the tree groups and answers a window at one level.
 * The context says whether the bodies of the CTEs are levels of their own:
 * the walker of the query tree never descends into them
 */
static bool
gp_slice_single_deep_walker(Node *node, void *context)
{
	bool	   *ctes = (bool *) context;

	if (node == NULL)
		return false;
	if (IsA(node, Query))
	{
		Query	   *query = (Query *) node;

		if (query->hasWindowFuncs && query->hasAggs)
			return true;
		if (ctes != NULL && *ctes)
		{
			foreach_node(CommonTableExpr, cte, query->cteList)
			{
				if (!cte->cterecursive && IsA(cte->ctequery, Query) &&
					gp_slice_single_deep_walker(cte->ctequery, context))
					return true;
			}
		}
		return query_tree_walker(query, gp_slice_single_deep_walker,
								 context, 0);
	}
	return expression_tree_walker(node, gp_slice_single_deep_walker,
								  context);
}

/*
 * A window that groups at the level of its own rides the fragment of the
 * single segment: the segment replays the grouping and the window over
 * the whole data, and the pull carries the finished rows alone, where the
 * gathers would carry the rows of the join for the coordinator to group
 * them here.  A window above a grouped subquery keeps out: the plan of
 * the gathers answers it already, and the fragment on one segment would
 * replan the same aggregation by worse guesses.  The top level keeps to
 * the gate of its own, which names its windows directly
 */
static bool
gp_slice_single_has_windows(Query *parse)
{
	if (parse->hasWindowFuncs && parse->hasAggs)
		return false;
	return gp_slice_single_deep_walker((Node *) parse, NULL);
}

/*
 * The same with the bodies of the CTEs of the query tree as levels of
 * their own: a window that groups in a body of a CTE — TPC-DS q51 sums
 * the sales of an item over its days — rides the fragment of the single
 * segment the way a window of a subquery of the fromlist rides it.  The
 * statement alone reads its CTEs this way: the whole of the fragment
 * carries the CTEs with their bodies, where a slice of the top level
 * alone would name a CTE no segment holds
 */
static bool
gp_slice_single_has_windows_ctes(Query *parse)
{
	bool		ctes = true;

	if (parse->hasWindowFuncs && parse->hasAggs)
		return false;
	return gp_slice_single_deep_walker((Node *) parse, &ctes);
}

/*
 * The tables of every level of the query, the way the walk of the single
 * segment pulls them: the levels of the fromlist and the bodies of the
 * CTEs answer their tables here.  The entries that carry no table of their
 * own ride no pull — the reference to the answer of a CTE, the join and
 * the grouping step — and a level the walk keeps out keeps the collection
 * out as well
 */
static bool
gp_slice_single_tables(Query *parse, List **tables)
{
	ListCell   *lc;

	if (parse->hasRowSecurity || parse->rowMarks != NIL)
		return false;
	foreach(lc, parse->cteList)
	{
		CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);

		if (cte->cterecursive || !IsA(cte->ctequery, Query) ||
			((Query *) cte->ctequery)->commandType != CMD_SELECT ||
			!gp_slice_single_tables((Query *) cte->ctequery, tables))
			return false;
	}
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		GpJoinTable *table;

		if (rte->rtekind == RTE_SUBQUERY)
		{
			if (rte->subquery == NULL ||
				!gp_slice_single_tables(rte->subquery, tables))
				return false;
			continue;
		}
		if (rte->rtekind == RTE_CTE || rte->rtekind == RTE_JOIN ||
			rte->rtekind == RTE_GROUP || rte->rtekind == RTE_RESULT)
			continue;
		if (rte->rtekind != RTE_RELATION)
			return false;
		table = palloc0(sizeof(GpJoinTable));
		table->rti = foreach_current_index(lc) + 1;
		table->query = parse;
		*tables = lappend(*tables, table);
	}
	return true;
}

/*
 * Whether an aggregate of the query carries a DISTINCT of its own.  A
 * DISTINCT aggregate over the whole of a join answers on the segment, but
 * the whole of a join costs the move of every table to one server, and the
 * partial machinery answers the DISTINCT aggregates of its own shares: the
 * whole keeps out where a partial reads the distinct rows the cheaper way
 */
static bool
gp_slice_has_distinct_aggs_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Aggref) && ((Aggref *) node)->aggdistinct != NIL)
		return true;
	if (IsA(node, Query))
		return query_tree_walker((Query *) node,
								 gp_slice_has_distinct_aggs_walker,
								 context, 0);
	return expression_tree_walker(node, gp_slice_has_distinct_aggs_walker,
								  context);
}

static bool
gp_slice_has_distinct_aggs(Query *parse)
{
	return gp_slice_has_distinct_aggs_walker((Node *) parse, NULL);
}

/*
 * Whether the query carries a sublink that answers existence or a set
 * comparison — an EXISTS, a NOT EXISTS or an ALL/ANY of a set.  The whole
 * of such a query replans the sublinks on the segment by the estimates of
 * the default, and the plans of the coordinated forms run the orders of
 * magnitudes past the plan of the coordinator: the whole keeps out, and
 * the scalar sublinks the machinery of the unnest builds itself keep
 * their place
 */
static bool
gp_slice_has_exists_sublink_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
		return ((SubLink *) node)->subLinkType == EXISTS_SUBLINK ||
			((SubLink *) node)->subLinkType == ALL_SUBLINK ||
			((SubLink *) node)->subLinkType == MULTIEXPR_SUBLINK;
	if (IsA(node, Query))
		return query_tree_walker((Query *) node,
								 gp_slice_has_exists_sublink_walker,
								 context, 0);
	return expression_tree_walker(node, gp_slice_has_exists_sublink_walker,
								  context);
}

static bool
gp_slice_has_exists_sublink(Query *parse)
{
	return gp_slice_has_exists_sublink_walker((Node *) parse, NULL);
}

/*
 * Whether the range table of the level holds the tables the whole moves
 * and reads alone.  A level of a derived table, a union or a CTE answers
 * by the machinery that built it: the whole of such a level answers one
 * arm alone, and the machinery above expects the plan of the arm rooted
 * in its own aggregate — the whole keeps out, and the machinery that
 * placed the level answers it.  The transient entry of the grouping and
 * the unnest subquery the machinery of the scalar sublinks builds itself
 * ride no move of a foreign table and deparse with the query they belong
 * to: the whole of such a level keeps its place
 */
static bool
gp_slice_rtable_whole(Query *parse)
{
	ListCell   *lc;

	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_RELATION || rte->rtekind == RTE_GROUP)
			continue;
		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			rte->eref != NULL && rte->eref->aliasname != NULL &&
			strcmp(rte->eref->aliasname, "gp_unnest") == 0)
			continue;
		return false;
	}
	return true;
}

/*
 * The single-segment slice replays the whole query on one segment, and
 * every table of every level of it must be whole on that segment: the
 * walk turns every base table of every level into a pull of its whole
 * rows from the peers, and the subselects of the sublinks walk as levels
 * of their own.  A level with a row lock or a row security keeps no such
 * walk.  A CTE keeps no such walk either, unless the statement alone
 * groups a window in a body of a CTE: the bodies of its CTEs walk as
 * levels of their own then, and their tables ride the pulls the way the
 * tables of any level ride
 */
static bool
gp_slice_single_walk(Query *parse, GpJoinTable *stay, bool ctes)
{
	List	   *subs = NIL;
	ListCell   *lc;

	if ((parse->cteList != NIL && !ctes) || parse->hasRowSecurity ||
		parse->rowMarks != NIL)
		return false;

	/*
	 * The bodies of the CTEs of the query walk as levels of their own:
	 * the references to the answers of the CTEs carry no tables, and the
	 * tables of a body ride the pulls of the walk of the body.  A CTE that
	 * reads itself never ends the walk, and a body that modifies rows is
	 * no level of a select: the fragment replays the rows it reads alone
	 */
	foreach(lc, parse->cteList)
	{
		CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);
		Query	   *body;

		if (cte->cterecursive || !IsA(cte->ctequery, Query))
			return false;
		body = (Query *) cte->ctequery;
		if (body->commandType != CMD_SELECT ||
			(!gp_slice_single_partial(body) &&
			 !gp_slice_single_walk(body, stay, ctes)))
			return false;
	}

	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
		GpJoinTable move;
		Bitmapset  *needed;

		/*
		 * A synthetic level of the machinery of the CTEs and the unions
		 * carries the entries of the whole statement in its range table:
		 * the tables and the subqueries of the sibling arms ride dead —
		 * the jointree of the level reads its own entries alone, and a
		 * move of a dead entry would ride a marker of a table the deparse
		 * of the fragment never prints.  A level of a set operation keeps
		 * no fromlist: its arms name the entries they read, and the tree
		 * of the set operation reads for the jointree there.  The walk
		 * reads the entries the level references alone
		 */
		if (!gp_slice_join_tree_refs((Node *) (parse->jointree != NULL &&
											   parse->jointree->fromlist != NIL ?
											   (void *) parse->jointree :
											   (void *) parse->setOperations),
									 foreach_current_index(lc) + 1))
			continue;
		if (rte->rtekind == RTE_SUBQUERY)
		{
			if (rte->subquery == NULL ||
				(!gp_slice_single_partial(rte->subquery) &&
				 !gp_slice_single_walk(rte->subquery, stay, ctes)))
				return false;
			continue;
		}
		if (rte->rtekind != RTE_RELATION)
			continue;
		memset(&move, 0, sizeof(move));
		move.rti = foreach_current_index(lc) + 1;
		move.query = parse;
		if (!gp_slice_join_load_policies(parse, list_make1(&move)))
			return false;
		if (move.policy.replicated)
			continue;

		/*
		 * The pull carries the columns the level reads alone: the rest of
		 * the width of the table rides as typed nulls, and the wire carries
		 * the values of the query instead of the width of the table
		 */
		needed = gp_slice_single_needed(parse, move.rti);
		if (!gp_slice_redistribute_rte_keys(parse, stay, &move, true,
											move.policy.nkeys,
											move.policy.keys,
											needed, false, 0, 0))
		{
			bms_free(needed);
			return false;
		}
		bms_free(needed);
	}

	(void) gp_slice_single_links((Node *) parse->targetList, &subs);
	gp_slice_single_jointree((Node *) parse->jointree, &subs);
	(void) gp_slice_single_links(parse->havingQual, &subs);
	foreach(lc, subs)
	{
		SubLink   *sub = lfirst(lc);

		if (!IsA(sub->subselect, Query) ||
			(!gp_slice_single_partial((Query *) sub->subselect) &&
			 !gp_slice_single_walk((Query *) sub->subselect, stay, ctes)))
			return false;
	}
	return true;
}

/* The expression behind the target entry an argument of the parse rides as */
static Node *
gp_slice_parse_arg(Node *arg)
{
	if (IsA(arg, TargetEntry))
		arg = (Node *) ((TargetEntry *) arg)->expr;
	return arg;
}

/*
 * Whether an aggregate rides the pull of the partial of its level: the
 * normal kind over one plain column, or over every row, with no distinct,
 * order or filter, under a name the combine knows — count, sum, min or
 * max
 */
static bool
gp_slice_single_partial_agg(Aggref *aggref)
{
	Node	   *aggarg;
	Form_pg_proc procform;
	const char *name;
	HeapTuple	tup;

	if (aggref->aggkind != AGGKIND_NORMAL || aggref->aggvariadic ||
		aggref->aggdirectargs != NIL || aggref->aggdistinct != NIL ||
		aggref->aggorder != NIL || aggref->aggfilter != NULL)
		return false;

	/*
	 * The arguments of an aggregate of the parse ride as target entries:
	 * the column the aggregate reads stands behind one
	 */
	if (aggref->aggstar ? aggref->args != NIL :
		list_length(aggref->args) != 1)
		return false;
	if (aggref->args != NIL)
	{
		aggarg = gp_slice_parse_arg((Node *) linitial(aggref->args));

		if (!IsA(aggarg, Var))
			return false;
	}
	tup = SearchSysCache1(PROCOID, ObjectIdGetDatum(aggref->aggfnoid));
	if (!HeapTupleIsValid(tup))
		return false;
	procform = (Form_pg_proc) GETSTRUCT(tup);
	name = pstrdup(NameStr(procform->proname));
	ReleaseSysCache(tup);
	return strcmp(name, "count") == 0 || strcmp(name, "sum") == 0 ||
		strcmp(name, "min") == 0 || strcmp(name, "max") == 0;
}

/*
 * The combine of an aggregate over the column of its partial: the level
 * reads the partials of the groups from the pull and combines them by its
 * own grouping — min and max keep their own names, a sum keeps its type,
 * a count moves through a sum of the counts
 */
static Aggref *
gp_slice_single_partial_combine(List *combfns, int k, AttrNumber pos,
								Aggref *aggref)
{
	Aggref	   *combine = makeNode(Aggref);
	Var		   *var;

	var = makeVar(1, pos, aggref->aggtype, -1, aggref->aggcollid, 0);
	combine->aggfnoid = list_nth_oid(combfns, k);
	combine->aggtype = aggref->aggtype;
	combine->aggcollid = aggref->aggcollid;
	combine->inputcollid = aggref->inputcollid;
	combine->aggargtypes = list_make1_oid(aggref->aggtype);
	combine->aggstar = false;
	combine->aggkind = AGGKIND_NORMAL;

	/*
	 * The argument of an aggregate of the parse rides a target entry, the
	 * way the parser builds every aggregate
	 */
	combine->args = list_make1(makeTargetEntry((Expr *) var, 1,
										   NULL, false));
	combine->location = -1;
	gp_partial_transtype(combine);
	return combine;
}

/*
 * A level of the single-segment walk that groups the rows of one join and
 * answers the aggregates of it: the whole join rides the pull as partials
 * of the groups, and the level combines them by its own grouping, so the
 * pull carries the partials of the groups alone, never the rows of the
 * tables.  Every table of the level is whole on every segment already, or
 * it sits by the hash of its key in one colocation group, and the join
 * pairs the hashed tables by their whole keys.  The aggregates must move
 * through one plain column: min and max keep their own names, a sum keeps
 * its result type, a count moves through a sum of the counts.  The
 * grouping and the windows of the level stay above the pull: a window over
 * the aggregates of the level — the running sum of the sums of the groups
 * of TPC-DS q51 — reads their combines.
 */
static bool
gp_slice_single_partial(Query *sub)
{
	List	   *aggs = NIL;
	List	   *coltypes = NIL;
	List	   *coltypmods = NIL;
	List	   *colnames = NIL;
	List	   *colcolls = NIL;
	List	   *keys = NIL;
	List	   *combfns;
	Query	   *remote;
	RangeTblEntry *rte;
	RangeTblRef *rtr;
	List	   *tables = NIL;
	List	   *conds = NIL;
	StringInfoData sql;
	RangeTblFunction *rtf;
	FuncExpr   *func;
	Const	   *arg;
	Const	   *est;
	Relation	rel;
	double		rows = 0;
	int			nkeys;
	int			nagg = 0;
	int			p;
	int			k;
	int			kp;
	int			nhashed = 0;
	ListCell   *lc;
	ListCell   *lg;

	if (sub->commandType != CMD_SELECT ||
		sub->cteList != NIL || sub->setOperations != NULL ||
		sub->hasSubLinks || sub->hasRowSecurity ||
		sub->rowMarks != NIL || sub->distinctClause != NIL ||
		sub->sortClause != NIL || sub->limitOffset != NULL ||
		sub->limitCount != NULL || sub->havingQual != NULL ||
		sub->groupClause == NIL || sub->groupingSets != NIL ||
		sub->hasTargetSRFs || sub->jointree == NULL)
		return false;

	/*
	 * A level that reads a column of a level above its own rides no such
	 * pull: the query of the partial would read what it cannot name
	 */
	if (contain_vars_of_level((Node *) sub, 1))
		return false;

	/* The jointree carries plain ranges only: a level that joins through
	 * an outer join or a derived table keeps no such walk */
	foreach(lc, sub->jointree->fromlist)
	{
		RangeTblEntry *frte;

		if (!IsA(lfirst(lc), RangeTblRef))
			return false;
		rtr = lfirst_node(RangeTblRef, lc);
		frte = rt_fetch(rtr->rtindex, sub->rtable);

		if (frte->rtekind != RTE_RELATION)
			return false;
	}

	/*
	 * Every table of the level that is not whole on every segment already
	 * sits by the hash of its key, and the hashed tables join by their whole
	 * keys: one colocation group, where every row of the join lives on one
	 * segment.  The partials of the groups of a share are the partials of
	 * whole groups then, and the level combines them.  A table with a share
	 * on the coordinator keeps out
	 */
	if (!gp_slice_join_from(sub, &tables, &conds))
		return false;
	if (!gp_slice_join_load_policies(sub, tables))
		return false;
	foreach(lc, tables)
	{
		GpJoinTable *move = lfirst(lc);

		if (move->policy.replicated)
			continue;
		if (gp_policy_has_coordinator(&move->policy))
			return false;
		nhashed++;
		rte = rt_fetch(move->rti, sub->rtable);
		rel = table_open(rte->relid, AccessShareLock);
		if (rel->rd_rel->reltuples > rows)
			rows = rel->rd_rel->reltuples;
		table_close(rel, AccessShareLock);
	}
	if (nhashed == 0)
		return false;

	/*
	 * A join of two hashed tables and more takes the partial where the join
	 * pairs the tables by their whole keys: every row of such a join sits on
	 * one segment.  A join that pairs the tables by other columns spreads
	 * the pairs of a key over the segments, and the partials of a share
	 * would count a part of a group
	 */
	if (nhashed > 1 && !gp_slice_join_colocated(sub, tables, conds))
		return false;

	nkeys = list_length(sub->groupClause);

	/* The grouping columns first: the expressions of the level grouped by */
	foreach(lg, sub->groupClause)
	{
		TargetEntry *gtle = get_sortgroupclause_tle(lfirst_node(SortGroupClause,
																lg),
													sub->targetList);
		Node	   *expr = (Node *) gtle->expr;

		if (IsA(expr, Aggref) || IsA(expr, WindowFunc) || IsA(expr, SubLink))
			return false;
		keys = lappend(keys, gtle);
	}

	/*
	 * The aggregates next: one plain column each, no distinct, order or
	 * filter, the names the combine knows.  A window function rides the
	 * level whole above the grouping: a window without arguments takes no
	 * column of its own, and a window over the aggregates of the level — a
	 * sum of the sums of the groups — reads the combines of the aggregates
	 * the pull carries
	 */
	foreach(lc, sub->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Node	   *expr = (Node *) tle->expr;

		if (IsA(expr, Aggref))
		{
			if (!gp_slice_single_partial_agg((Aggref *) expr))
				return false;
			aggs = lappend(aggs, expr);
			nagg++;
			continue;
		}
		if (IsA(expr, WindowFunc))
		{
			ListCell   *la;

			if (((WindowFunc *) expr)->aggfilter != NULL)
				return false;
			foreach(la, ((WindowFunc *) expr)->args)
			{
				Node	   *warg = gp_slice_parse_arg((Node *) lfirst(la));

				if (!IsA(warg, Aggref) ||
					!gp_slice_single_partial_agg((Aggref *) warg))
					return false;
				aggs = lappend(aggs, warg);
				nagg++;
			}
			continue;
		}
		/* The grouping column of the level: it rides the pull as a key */
		foreach(lg, keys)
		{
			if (lfirst(lg) == tle)
				break;
		}
		if (lg != NULL)
			continue;
		return false;
	}

	/*
	 * The frame of every window rides whole: one that moves its bounds
	 * through expressions of its own keeps no such walk.  The clauses of
	 * the windows of the parse ride as WindowClause nodes
	 */
	foreach(lc, sub->windowClause)
	{
		WindowClause *win = lfirst_node(WindowClause, lc);

		if (win->startOffset != NULL || win->endOffset != NULL)
			return false;
	}
	if (nagg == 0)
		return false;

	/*
	 * The combine of every aggregate: min and max keep their own names, a
	 * sum keeps the type of its result, a count moves through a sum of the
	 * counts.  Every lookup lands here, before the level changes at all
	 */
	combfns = NIL;
	foreach(lc, aggs)
	{
		Aggref	   *aggref = lfirst(lc);
		Form_pg_proc procform;
		const char *name;
		HeapTuple	tup;
		Oid			fnoid;

		tup = SearchSysCache1(PROCOID, ObjectIdGetDatum(aggref->aggfnoid));
		if (!HeapTupleIsValid(tup))
			return false;
		procform = (Form_pg_proc) GETSTRUCT(tup);
		name = pstrdup(NameStr(procform->proname));
		ReleaseSysCache(tup);
		if (strcmp(name, "count") == 0)
			name = "sum";
		fnoid = gp_partial_func(name, aggref->aggtype);
		if (!OidIsValid(fnoid) ||
			get_func_rettype(fnoid) != aggref->aggtype)
			return false;
		combfns = lappend_oid(combfns, fnoid);
	}

	/*
	 * The query of the partial: the keys and the aggregates of the level
	 * alone, no window above them, the rows of its tables joined and
	 * filtered the way the level joins and filters them.  Every segment
	 * answers the partials of the groups of its own share, so the pull
	 * carries the groups, never the rows
	 */
	remote = copyObject(sub);
	remote->hasWindowFuncs = false;
	remote->windowClause = NIL;
	remote->targetList = NIL;
	p = 1;
	foreach(lg, sub->groupClause)
	{
		TargetEntry *gtle = get_sortgroupclause_tle(lfirst_node(SortGroupClause,
																lg),
													sub->targetList);
		TargetEntry *tle = makeTargetEntry((Expr *) copyObject(gtle->expr), p,
										   psprintf("gp_k%u", p), false);
		char	   *name = psprintf("gp_k%u", p);

		tle->ressortgroupref = gtle->ressortgroupref;
		remote->targetList = lappend(remote->targetList, tle);
		coltypes = lappend_oid(coltypes, exprType((Node *) gtle->expr));
		coltypmods = lappend_int(coltypmods, exprTypmod((Node *) gtle->expr));
		colnames = lappend(colnames, makeString(name));
		colcolls = lappend_oid(colcolls, exprCollation((Node *) gtle->expr));
		p++;
	}
	foreach(lc, aggs)
	{
		Aggref	   *aggref = lfirst(lc);
		TargetEntry *tle = makeTargetEntry((Expr *) copyObject(aggref), p,
										   psprintf("gp_p%u", p), false);

		remote->targetList = lappend(remote->targetList, tle);
		coltypes = lappend_oid(coltypes, aggref->aggtype);
		coltypmods = lappend_int(coltypmods, -1);
		colnames = lappend(colnames, makeString(psprintf("gp_p%u", p)));
		colcolls = lappend_oid(colcolls, InvalidOid);
		p++;
	}
	remote->havingQual = NULL;
	if (remote->jointree->quals != NULL &&
		IsA(remote->jointree->quals, List))
		remote->jointree->quals =
			(Node *) make_ands_explicit(castNode(List,
												 remote->jointree->quals));

	initStringInfo(&sql);
	appendStringInfo(&sql, "SELECT * FROM (%s) AS gp_partial",
					 pg_get_querydef(gp_slice_time_copy(remote), false));
	arg = makeConst(TEXTOID, -1, DEFAULT_COLLATION_OID, -1,
					PointerGetDatum(cstring_to_text(gp_fragment_plan_nosort(sql.data))),
					false, false);
	est = makeConst(INT4OID, -1, InvalidOid, 4,
					Int32GetDatum(rows > 0 ? (int) ceil(rows) : 1000),
					false, true);
	func = makeNode(FuncExpr);
	func->funcid = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
										  CStringGetDatum("gp.peer_query(text,integer)")));
	func->funcresulttype = RECORDOID;
	func->funcretset = true;
	func->funcformat = COERCE_EXPLICIT_CALL;
	func->funccollid = InvalidOid;
	func->inputcollid = DEFAULT_COLLATION_OID;
	func->args = list_make2(arg, est);

	rtf = makeNode(RangeTblFunction);
	rtf->funccolcount = list_length(coltypes);
	rtf->funccoltypes = coltypes;
	rtf->funccoltypmods = coltypmods;
	rtf->funccolnames = colnames;
	rtf->funccolcollations = colcolls;
	rtf->funcexpr = (Node *) func;

	rte = makeNode(RangeTblEntry);
	rte->rtekind = RTE_FUNCTION;
	rte->functions = list_make1(rtf);
	rte->eref = makeAlias("gp_partial", colnames);
	rte->inFromCl = true;

	/*
	 * The level reads the pull alone: the rows of its tables joined and
	 * filtered have become the partials of its groups, so the entries of
	 * its range table gave way to the one of the pull.  Nothing fails past
	 * this line: the pulls of the level would leak into the query of the
	 * coordinator otherwise
	 */
	rtr = makeNode(RangeTblRef);
	rtr->rtindex = 1;
	sub->rtable = list_make1(rte);
	sub->jointree = makeFromExpr(list_make1(rtr), NULL);
	k = 0;
	p = nkeys + 1;
	foreach(lc, sub->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Node	   *expr = (Node *) tle->expr;

		if (IsA(expr, Aggref))
		{
			tle->expr = (Expr *)
				gp_slice_single_partial_combine(combfns, k, (AttrNumber) p,
													(Aggref *) expr);
			k++;
			p++;
			continue;
		}
		if (IsA(expr, WindowFunc))
		{
			ListCell   *la;
			List	   *args = NIL;

			/*
			 * The window of the level stays where it is: every aggregate it
			 * reads becomes the combine of the partial of that aggregate.  The
			 * arguments of a window function ride as plain expressions, where
			 * the arguments of an aggregate ride as target entries
			 */
			foreach(la, ((WindowFunc *) expr)->args)
			{
				Aggref	   *combine;
				Node	   *warg = gp_slice_parse_arg((Node *) lfirst(la));

				combine = gp_slice_single_partial_combine(combfns, k,
				                                              (AttrNumber) p,
				                                              (Aggref *) warg);
				args = lappend(args, combine);
				k++;
				p++;
			}
			((WindowFunc *) expr)->args = args;
			continue;
		}
		kp = 1;
		foreach(lg, keys)
		{
			if (lfirst(lg) == tle)
				break;
			kp++;
		}
		if (lg != NULL)
		{
			TargetEntry *gtle = lfirst(lg);

			tle->expr = (Expr *) makeVar(1,
										 (AttrNumber) kp,
										 exprType((Node *) gtle->expr),
										 exprTypmod((Node *) gtle->expr),
										 exprCollation((Node *) gtle->expr), 0);
			continue;
		}
	}
	return true;
}
/*
 * The window functions of the target list ride out to a typed null
 * wherever they stand in an expression of an entry: the plan above the
 * slice reads the columns of the answer alone, and the deparse of the
 * entry names the expression by the nodes it keeps
 */
static Node *
gp_slice_window_null_mutator(Node *node, void *context)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, WindowFunc))
		return (Node *) makeConst(exprType(node), exprTypmod(node),
								  exprCollation(node), -1, (Datum) 0,
								  true, false);
	return expression_tree_mutator(node, gp_slice_window_null_mutator,
								   context);
}

/*
 * Replace the whole plan of a colocated join with a scan that runs it on
 * the segments, keeping the sort and the limit of the query here
 */
bool
gp_slice_join_plan(Query *original, PlannedStmt *stmt,
				   Index keep_rti, AttrNumber keep_attno)
{
	Plan	   *parent = NULL;
	Plan	   *plan = stmt->planTree;
	bool		sort_above = false;
	bool		replicated = true;
	bool		single_segment = false;
	bool		motion = false;
	bool		kept_rows = false;
	bool		dedup_ok;
	bool		probes_keyed;
	bool		colocated;
	bool		whole = false;
	bool		deep;
	bool		ctes;
	GpJoinTable whole_stay;
	GpJoinTable *agg_stay = NULL;
	GpLocus	locus;
	List	   *tables = NIL;
	List	   *conds = NIL;
	ListCell   *lc;
	CustomScan *cscan;

	/*
	 * A dedup node (an aggregate with no aggregate functions, or a
	 * unique) keeps its place above the slice: the segments answer the
	 * rows of the join with the duplicates of their shares, and the
	 * dedup above gathers the distinct rows whole.  The skip walks only
	 * for the body of a broadcast, whose DISTINCT the dedup above
	 * carries.  The plain path of a join without aggregates walks the
	 * dedup nodes as well: a group the query keeps without aggregates
	 * dedups the shares of the segments the same way, and the sort its
	 * input keeps stays above the join
	 */
	dedup_ok = gp_bcast_distinct_ok || !original->hasAggs;

	/*
	 * A window that groups at the level of its own below the top: the
	 * flag of the top names nothing of it, and the plan of the query
	 * carries the subquery and its nodes above the join.  The walk of the
	 * single segment replaces the plan of such a query whole, so the walk
	 * of the unary nodes above the join decides nothing here: the sort
	 * and the limit of the query stay above the slice by the machinery of
	 * the single segment alone
	 */
	/*
	 * A window that groups in a body of a CTE is a window of a level below
	 * the top as well.  The statement alone reads the bodies of its CTEs:
	 * a branch or a body another machinery asks the plan about keeps to
	 * the levels of its own, the way its detection answered it
	 */
	ctes = !gp_slice_machinery_rides && !original->hasWindowFuncs &&
		gp_slice_single_has_windows_ctes(original) &&
		gp_slice_query_cte_refs(original);
	deep = (gp_slice_single_has_windows(original) &&
			!original->hasWindowFuncs) || ctes;
	if (deep)
		sort_above = true;
	else
	{
		while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit) ||
								(original->hasWindowFuncs &&
								 IsA(plan, WindowAgg)) ||
								(dedup_ok &&
								 (IsA(plan, Unique) || IsA(plan, Group) ||
								  (IsA(plan, Agg) &&
								   !gp_slice_plan_has_aggref(plan))))))
		{
			if (IsA(plan, Sort))
				sort_above = true;
			parent = plan;
			plan = plan->lefttree;
		}
		if (plan == NULL)
			return false;

		/* Non-aggregate plans without a final Sort keep their ordering here */
		if (original->sortClause != NIL && !sort_above && !original->hasAggs)
		{
			return false;
		}
	}

		/*
	 * An aggregate above the join reads the plan positions with the types
	 * of the plan; a rewritten FROM changes what a position means (a
	 * grouping over an expression delivers the expression, not its
	 * argument), so the types must agree position by position
	 */
	if (!original->hasWindowFuncs)
	{
		if (list_length(plan->targetlist) !=
			list_length(original->targetList))
			return false;
		{
			ListCell   *lt;
			ListCell   *lo;

			forboth(lt, plan->targetlist, lo, original->targetList)
			{
				TargetEntry *ptle = lfirst_node(TargetEntry, lt);
				TargetEntry *otle = lfirst_node(TargetEntry, lo);

				if (exprType((Node *) ptle->expr) !=
					exprType((Node *) otle->expr))
					return false;
			}
		}
	}

locus = gp_locus_plan(plan, stmt->rtable, stmt->subplans);
	if (ctes)
	{
		/*
		 * The tables of every level of the statement ride the pulls of the
		 * walk of the single segment: the tables of the bodies of the CTEs
		 * ride with them, and the references to the answers carry none
		 */
		if (!gp_slice_single_tables(original, &tables))
			return false;
	}
	else if (!gp_slice_join_from(original, &tables, &conds))
	{
		return false;
	}

	/*
	 * A query the partial machinery cannot split — grouping sets, or a
	 * window riding above a join — still leaves the coordinator when every
	 * table of every level comes whole to one segment: the segment replays
	 * the joins, the grouping sets, the windows and the sublinks of the
	 * query whole, and the coordinator reads the finished rows.  The move
	 * costs the whole of every table on one server, so only the shapes
	 * nothing smarter answers take it, and only when the tables fit the
	 * move.  A query the path below answers with a motion keeps out: a
	 * failed slice after the rewrite would leak its pulls into the plan of
	 * the coordinator
	 */
	/*
	 * The colocation of the tables of the join decides the whole of a plain
	 * aggregate: the partial machinery answers the colocated ones, and the
	 * whole costs the move of every table to one server, so only the shape
	 * nothing smarter answers takes it.  The join of the sublinks reads its
	 * own colocation below, where the tables of the probes ride in
	 */
	colocated = gp_slice_join_colocated(original, tables, conds);
	memset(&whole_stay, 0, sizeof(whole_stay));
	whole_stay.policy.replicated = true;
	whole = (original->groupingSets != NIL ||
			 (original->hasWindowFuncs && !original->hasAggs) ||
			 deep ||
			 (original->hasAggs &&
			  !original->hasWindowFuncs &&
			  !colocated &&
			  !gp_slice_has_distinct_aggs(original) &&
			  !gp_slice_has_exists_sublink(original) &&
			  !gp_slice_machinery_rides &&
			  gp_slice_rtable_whole(original))) &&
		original->setOperations == NULL &&
		!original->hasTargetSRFs &&
		(original->sortClause == NIL || sort_above) &&
		gp_slice_join_load_policies(original, tables) &&
		gp_slice_join_motion_affordable(original, tables, conds) &&
		!gp_slice_union_rides_distributed(original, tables);
	if (whole)
	{
		/*
		 * The walk rewrites the copy it reads: a table the move answers
		 * becomes the pull of its rows, and a failed walk leaves the pull
		 * of its own progress behind.  The walk reads a copy of its own:
		 * a failed walk discards the copy, and the query the path below
		 * answers with a motion reads the clean one
		 */
		Query	   *wcopy = copyObject(original);

		if (gp_slice_single_walk(wcopy, &whole_stay, ctes))
			original = wcopy;
		else
			whole = false;
	}
	if (whole)
	{
		motion = true;
		single_segment = true;
		replicated = true;
	}
	else
	{
		/*
		 * A window that groups at the level of its own rides no placement
		 * of a join: the segments would answer the window over the rows of
		 * their own shares, and the partitions would miss the rows of the
		 * others
		 */
		if (deep)
			return false;
		if (!gp_slice_join_sublinks(original, &tables, &conds))
		{
			return false;
		}
		if (!gp_slice_join_load_policies(original, tables))
		{
			return false;
		}

		/*
		 * A join of tables that sit by the ranges or the values of their
		 * keys is answered by the coordinator: the rules of the join ride
		 * the hash of the keys, and such tables keep no rows by it.  The
		 * gathers bring every row here, and the join pairs them whole
		 */
		foreach(lc, tables)
		{
			GpJoinTable *table = lfirst(lc);

			if (!table->policy.replicated &&
				(table->policy.nbuckets <= 0 ||
				 gp_policy_has_coordinator(&table->policy)))
			{
				return false;
			}
		}
		probes_keyed = gp_slice_join_probes_keyed(tables, conds);
		colocated = gp_slice_join_colocated(original, tables, conds);

		/*
		 * Over libpq the fragment deparses the query and the segment
		 * replays it over its local tables: a join that needs a broadcast
		 * or a redistribution would read a part of a foreign table and
		 * answer with the pairs that happen to share a segment.  Only a
		 * colocated join (every hashed table of one group, joined by the
		 * whole key) is locally whole, so over libpq the slices of joins
		 * that need a motion are refused, and the coordinator answers
		 */
		if (!colocated &&
			(locus.kind == GP_LOCUS_COORDINATOR ||
			 locus.kind == GP_LOCUS_ONE_SEGMENT || original->hasSubLinks))
		{
		if (!probes_keyed)
		{
			/*
			 * A probe correlated by columns that are no key of its own
			 * asks for the placement of the table it reads by the hash of
			 * the correlation and a move of its own by the columns of the
			 * correlation through the same map
			 */
			if (!original->hasSubLinks ||
				!gp_slice_join_probe_motion(original, tables, conds, false))
			{
				return false;
			}
		}
		else
		{
			bool		motion_ok = false;
			ListCell   *lt;


			/*
			 * The base tables of derived tables of the fromlist read
			 * their rows by the pairing of the derived table, the way the
			 * probes of sublinks read theirs by the correlation: their
			 * placement decides before the motions of the whole tables
			 */
			foreach(lt, tables)
			{
				if (((GpJoinTable *) lfirst(lt))->depth > 0)
				{
					motion_ok = gp_slice_join_probe_motion(original, tables,
														   conds, false);
					break;
				}
			}
			if (!motion_ok &&
				gp_slice_join_whole_ok(original, tables, conds))
				motion_ok = gp_slice_join_motion(original, tables, conds,
												 &single_segment, &agg_stay,
												 &kept_rows, keep_rti,
												 keep_attno);
			if (!motion_ok)
			{
				return false;
			}
		}

		motion = true;
	}
	else if (!probes_keyed)
	{
		return false;
	}
	else if (gp_slice_join_type_of(original) == JOIN_FULL &&
			 locus.kind == GP_LOCUS_ONE_SEGMENT && !locus.replicated)
	{
		if (original->hasSubLinks)
			return false;
		if (!gp_slice_join_motion(original, tables, conds, &single_segment,
								  &agg_stay, &kept_rows, keep_rti,
								  keep_attno))
			return false;
		motion = true;
	}
		else if (!colocated)

			/*
			 * A join that is not colocated answers wrong without its
			 * motion, whatever the locus of the plan of the coordinator
			 */
		{
			return false;
		}
	}
	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (!table->policy.replicated)
			replicated = false;
	}
	if (single_segment)
		replicated = true;
	if (replicated && gp_slice_union_rides_distributed(original, tables))
		replicated = false;

	/* The columns the segments return are the target list of the plan.
	 * A window of the query rides above the slice: its entries live in
	 * the target list of the query and have no column of the plan of the
	 * join, and the check of the positions reads the rest
	 */
	if (!original->hasWindowFuncs &&
		list_length(plan->targetlist) != list_length(original->targetList))
		return false;

	/* An aggregate over the join can be partial even when it is not by a key */
	if (original->hasAggs && !replicated)
	{
		Plan	   *agg = plan;


		if (gp_slice_join_partial(original, stmt, plan, parent, sort_above, motion))
			return true;
		if (gp_slice_join_redistributed_agg(original, stmt, plan, parent,
										 sort_above, tables))
			return true;
		/*
		 * Keeping the aggregate above the pushed join reads its grouping
		 * and arguments by the positions of the join, while the slice
		 * answers with the columns of the query: the two agree only by
		 * luck.  Until the rewrite remaps the aggregate over the columns
		 * of the answer, an aggregate the partial path does not take
		 * stays on the coordinator.
		 */
		return false;
		if (original->groupClause == NIL)
			return false;

		if (kept_rows)
		{
			RangeTblRef *ref = linitial_node(RangeTblRef,
											 original->jointree->fromlist);
			RangeTblEntry *rte = rt_fetch(ref->rtindex, original->rtable);
			Index		rti = ref->rtindex;
			ListCell   *lgroup;
			Plan	   *join = plan;

			if (rte->rtekind != RTE_SUBQUERY || rte->subquery == NULL)
				return false;
			foreach(lgroup, original->groupClause)
			{
				SortGroupClause *sc = lfirst_node(SortGroupClause, lgroup);
				TargetEntry *tle = get_sortgroupclause_tle(sc,
														   original->targetList);

				if (!gp_slice_join_stay_vars((Node *) tle->expr, &rti))
					return false;
			}

			/*
			 * The rows of the answer are the rows of the subquery: the
			 * aggregate keeps its place above, and its input, the join
			 * below, becomes the slice of the segments.  The order of the
			 * groups stays with the aggregate and the sort above the join
			 */
			while (join != NULL && (IsA(join, Agg) || IsA(join, Sort) ||
									IsA(join, IncrementalSort) ||
									IsA(join, Limit)))
			{
				parent = join;
				join = join->lefttree;
			}
			if (join == NULL)
				return false;
			cscan = gp_slice_make(join, rte->subquery, replicated, motion,
								  NIL);
			parent->lefttree = &cscan->scan.plan;
			return true;
		}
		else
		{
			if (original->groupClause == NIL)
				return false;
			while (agg != NULL && !IsA(agg, Agg))
			{
				if (agg->righttree != NULL)
					return false;
				agg = agg->lefttree;
			}
			if (agg == NULL ||
				!gp_slice_join_agg_keys((Agg *) agg, tables, original, agg_stay))
				return false;
		}
	}

	/* A failed partial aggregate must keep the original ordering here */
	if (original->sortClause != NIL && !sort_above)
		return false;

	/*
	 * An aggregate that stays above the slice reads its grouping columns
	 * by the positions of the plan below, while the slice answers with
	 * the columns of the query: where the two differ in type (a grouping
	 * over an expression delivers the expression, not its argument) the
	 * executor reads the answer with the wrong types
	 */
	if (original->hasAggs && !replicated)
	{
		Plan	   *agg = plan;

		while (agg != NULL && !IsA(agg, Agg))
		{
			if (agg->righttree != NULL)
				return false;
			agg = agg->lefttree;
		}
		if (agg != NULL)
		{
			Agg		   *a = (Agg *) agg;

			for (int i = 0; i < a->numCols; i++)
			{
				int			p = a->grpColIdx[i];
				TargetEntry *ptle;
				TargetEntry *rtle;

				if (p <= 0 || p > list_length(a->plan.lefttree->targetlist) ||
					p > list_length(original->targetList))
					return false;
				ptle = list_nth(a->plan.lefttree->targetlist, p - 1);
				rtle = list_nth(original->targetList, p - 1);
				if (exprType((Node *) ptle->expr) != exprType((Node *) rtle->expr))
					return false;
			}
		}
	}

	/*
	 * The segments do not run the plan of the coordinator: the slice
	 * deparses the query, and every segment re-plans it over its local
	 * tables.  A query whose own FROM reads only replicated tables answers
	 * identically wherever it runs; when the slice still fans out to every
	 * segment — a hashed table of a sublink marks it distributed — the
	 * answer is concatenated once per segment (TPC-DS q09 scans one
	 * replicated row and evaluates its bucket sublinks: one row per
	 * segment instead of one).  An init plan that scans a distributed
	 * table without a gather, or a global aggregate inside a derived table
	 * of the FROM list, would answer from one segment (q09 without the
	 * gathers, q28).  Until the rewrite tells such answers from the
	 * coordinator, it does not push the slice.
	 */
	{
		bool		saw_outer = false;
		bool		outer_replicated = true;
		ListCell   *lc2;

		foreach(lc2, tables)
		{
			GpJoinTable *table = lfirst(lc2);

			if (table->depth == 0)
			{
				saw_outer = true;
				if (!table->policy.replicated)
					outer_replicated = false;
			}
		}
		if ((saw_outer && outer_replicated && !replicated) ||
			original->jointree->fromlist == NIL ||
			(!whole &&
			 !gp_slice_cteprobe_rides &&
			 gp_slice_join_initplan_distributed(stmt)) ||
			(!whole && gp_slice_join_derived_global(original)))
			return false;
	}

	if (whole)
	{
		Plan	   *hook = NULL;
		Plan	   *top = stmt->planTree;
		Plan	   *src = stmt->planTree;

		/*
		 * The fragment answers the query whole: the windows of the query
		 * ride in it, and the window nodes of the plan go with the plan
		 * they read.  The sort and the limit of the query stay: the
		 * fragment answers unsorted and unlimited, and the columns of its
		 * answer are the columns of the query the sort and the limit read
		 */
		while (top != NULL && (IsA(top, Sort) || IsA(top, Limit) ||
							   IsA(top, IncrementalSort)))
		{
			if (IsA(top, IncrementalSort))
			{
				Sort	   *full = makeNode(Sort);

				*full = ((IncrementalSort *) top)->sort;
				full->plan.type = T_Sort;
				full->plan.lefttree = top->lefttree;
				if (hook != NULL)
					hook->lefttree = (Plan *) full;
				else
					stmt->planTree = (Plan *) full;
				top = (Plan *) full;
			}
			hook = top;
			top = top->lefttree;
		}
		gp_slice_deep_load = deep;
		cscan = gp_slice_make(src, original, replicated, motion,
							  original->sortClause);
		gp_slice_deep_load = false;

		/*
		 * The copy of the target list of the query in the scan names the
		 * columns of the answer by their expressions, and a window of the
		 * query cannot be read: the plan carries no window node for the
		 * deparse to name it by.  The expression of a window entry rides
		 * to a typed null: the type of the column keeps, and no plan above
		 * reads the expression again
		 */
		foreach(lc, cscan->custom_scan_tlist)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);

			/* The window of the query rides the fragment whole: the
			 * plan above carries no window node for the deparse to name
			 * it by, and a window function rides out of the target list
			 * wherever it stands in an expression of it */
			if (IsA(tle->expr, WindowFunc))
				tle->expr = (Expr *) makeConst(exprType((Node *) tle->expr),
											   exprTypmod((Node *) tle->expr),
											   exprCollation((Node *) tle->expr),
											   -1, (Datum) 0, true, false);
			else
				tle->expr = (Expr *) gp_slice_window_null_mutator((Node *) tle->expr,
																  NULL);
		}
		if (hook == NULL)
			stmt->planTree = &cscan->scan.plan;
		else
			hook->lefttree = &cscan->scan.plan;
		return true;
	}
	cscan = gp_slice_make(plan, original, replicated, motion, original->sortClause);

	if (parent == NULL)
		stmt->planTree = &cscan->scan.plan;
	else
		parent->lefttree = &cscan->scan.plan;

	return true;

}

/*
 * Whether a subquery is answered by one segment: a replicated table for a
 * single-table aggregate, or all replicated tables for a join
 */
static bool
gp_slice_subquery_replicated(Query *subquery, bool is_join)
{
	ListCell   *lc;

	if (!is_join)
	{
		foreach(lc, subquery->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
			GpPolicy	policy;

			if (rte->rtekind == RTE_RELATION &&
				gp_policy_get(rte->relid, &policy) && policy.replicated)
				return true;
		}
		return false;
	}
	else
	{
		List	   *tables = NIL;
		List	   *conds = NIL;

		if (!gp_slice_join_from(subquery, &tables, &conds))
			return false;
		if (!gp_slice_join_sublinks(subquery, &tables, &conds))
			return false;
		if (!gp_slice_join_colocated(subquery, tables, conds))
		{
			GpJoinTable *stay;
			List	   *moves;

			/* Both sides of a full join are broadcast to one segment */
			return !subquery->hasSubLinks && list_length(tables) == 2 &&
				gp_slice_join_type_of(subquery) == JOIN_FULL &&
				(gp_slice_join_redistributable(subquery, tables, conds,
											   &stay, &moves) ||
				 gp_slice_join_broadcastable(tables));
		}
		foreach(lc, tables)
		{
			GpJoinTable *table = lfirst(lc);

			if (!table->policy.replicated)
				return false;
		}
		return !gp_slice_union_rides_distributed(subquery, tables);
	}
}

/*
 * Whether the query is a select over one subquery, with nothing of its own
 * but a projection, a condition, a sort and a limit: whatever the planner put
 * below the sort and the limit is the plan of the subquery alone — an
 * aggregate, a join, or a SubqueryScan the planner chose to keep
 */
static bool
gp_slice_subquery_outer(Query *parse, RangeTblEntry **rte_out)
{
	RangeTblRef *ref;
	RangeTblEntry *rte;

	/* A condition pushed into the subquery may leave hasAggs set here.  A real
	 * aggregate of the outer query is not a unary node and never reaches this
	 * predicate through the walker's unary chain */
	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		parse->hasWindowFuncs || parse->hasSubLinks ||
		parse->setOperations != NULL || parse->cteList != NIL ||
		parse->groupClause != NIL || parse->groupingSets != NIL ||
		parse->distinctClause != NIL || parse->rowMarks != NIL)
		return false;
	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef))
		return false;
	ref = linitial_node(RangeTblRef, parse->jointree->fromlist);
	rte = rt_fetch(ref->rtindex, parse->rtable);
	if (rte->rtekind != RTE_SUBQUERY || rte->inh)
		return false;

	*rte_out = rte;
	return true;
}

/*
 * A subquery in FROM has a locus of its own: if it is a colocated join or
 * a single-table aggregate by the key, it runs on the segments even when
 * the query above it is not colocated at all.  The subquery keeps no
 * limit of its own: a limit taken on every segment is not the limit of
 * the whole.  The planner often inlines the plan of a simple subquery
 * with no SubqueryScan of its own, so the plan below the sort and the
 * limit of the outer query is replaced, whatever node it is.  A plan that
 * answers the ORDER BY by its own order, with no sort on top, is left
 * alone: the replacement would not answer it
 */
static GpLocus
gp_slice_subquery_walk(Query *parse, Plan **planp, bool sort_above)
{
	Plan	   *plan = *planp;
	RangeTblEntry *rte;
	Query	   *subquery;
	Query	   *candidate;
	bool		is_agg;
	bool		replicated;
	bool		motion = false;
	bool		copies = false;
	CustomScan *cscan;
	GpLocus	locus = gp_locus_make(GP_LOCUS_COORDINATOR);

	if (plan == NULL)
		return gp_locus_make(GP_LOCUS_COORDINATOR);

	/* A condition or projection above the subquery changes rows, not their locus */
	if (IsA(plan, Sort) || IsA(plan, Limit) || IsA(plan, Result) ||
		IsA(plan, SubqueryScan))
	{
		Plan	  **childp = IsA(plan, SubqueryScan) ?
			&((SubqueryScan *) plan)->subplan : &plan->lefttree;
		GpLocus	child = gp_slice_subquery_walk(parse, childp,
							   sort_above || IsA(plan, Sort));
		return gp_locus_unary(plan, child);
	}

	if (parse->sortClause != NIL && !sort_above)
		return gp_locus_make(GP_LOCUS_COORDINATOR);
	if (!gp_slice_subquery_outer(parse, &rte))
		return gp_locus_make(GP_LOCUS_COORDINATOR);
	subquery = rte->subquery;
	if (subquery->limitCount != NULL || subquery->limitOffset != NULL)
		return gp_locus_make(GP_LOCUS_COORDINATOR);

	candidate = gp_slice_agg_query(subquery);
	is_agg = candidate != NULL;
	if (candidate == NULL)
		candidate = gp_slice_join_query(subquery);
	if (candidate == NULL)
		return gp_locus_make(GP_LOCUS_COORDINATOR);

	/* The columns the segments return are the non-junk outputs of the subquery */
	if (parse->sortClause != NIL)
	{
		if (list_length(plan->targetlist) != list_length(subquery->targetList))
			return gp_locus_make(GP_LOCUS_COORDINATOR);
	}
	else
	{
		int			planned = 0;
		int			needed = 0;
		ListCell   *lc;

		/* The planner may prune a subquery output the outer query never reads */
		foreach(lc, candidate->targetList)
		{
			TargetEntry *subtle = lfirst_node(TargetEntry, lc);
			ListCell   *plc;
			bool		returned = false;

			foreach(plc, plan->targetlist)
			{
				TargetEntry *ptle = lfirst_node(TargetEntry, plc);

				if (ptle->resno == subtle->resno && !ptle->resjunk)
				{
					returned = true;
					break;
				}
			}
			if (!returned)
				subtle->resjunk = true;
		}
		foreach(lc, plan->targetlist)
			if (!lfirst_node(TargetEntry, lc)->resjunk)
				planned++;
		foreach(lc, candidate->targetList)
			if (!lfirst_node(TargetEntry, lc)->resjunk)
				needed++;
		if (planned != needed)
			return gp_locus_make(GP_LOCUS_COORDINATOR);
	}

	if (is_agg)
	{
		Plan	   *agg = plan;
		Plan	   *below;

		while (agg != NULL && !IsA(agg, Agg))
		{
			if (agg->righttree != NULL)
				return gp_locus_make(GP_LOCUS_COORDINATOR);
			agg = agg->lefttree;
		}
		if (agg == NULL)
			return gp_locus_make(GP_LOCUS_COORDINATOR);
		below = agg->lefttree;
		while (below != NULL && IsA(below, Sort))
			below = below->lefttree;
		if (below == NULL || !gp_is_gather(below) ||
			!gp_slice_agg_locus(candidate, (Agg *) agg, below,
								&replicated, &motion, &locus))
			return gp_locus_make(GP_LOCUS_COORDINATOR);
	}
	else
	{
		List	   *tables = NIL;
		List	   *conds = NIL;
		bool		single_segment = false;
		bool		kept_rows = false;
		GpJoinTable *agg_stay = NULL;

		locus = gp_locus_plan(plan, candidate->rtable, NULL);
		replicated = gp_slice_subquery_replicated(subquery, true);
		copies = replicated;

		if (!gp_slice_join_from(candidate, &tables, &conds))
			return gp_locus_make(GP_LOCUS_COORDINATOR);
		if (candidate->hasSubLinks &&
			!gp_slice_join_sublinks(candidate, &tables, &conds))
			return gp_locus_make(GP_LOCUS_COORDINATOR);
		if (!gp_slice_join_colocated(candidate, tables, conds) &&
			(locus.kind == GP_LOCUS_COORDINATOR ||
			 locus.kind == GP_LOCUS_ONE_SEGMENT || candidate->hasSubLinks))
		{
			if (candidate->hasSubLinks && candidate->hasAggs)
				return gp_locus_make(GP_LOCUS_COORDINATOR);
			if (!gp_slice_join_motion(candidate, tables, conds, &single_segment,
									  &agg_stay, &kept_rows, 0, 0))
				return gp_locus_make(GP_LOCUS_COORDINATOR);
			motion = true;
		}
		else if (gp_slice_join_type_of(candidate) == JOIN_FULL &&
				 locus.kind == GP_LOCUS_ONE_SEGMENT && !locus.replicated)
		{
			/* A full join that is not colocated still broadcasts both sides */
			if (!gp_slice_join_motion(candidate, tables, conds, &single_segment,
									  &agg_stay, &kept_rows, 0, 0))
				return gp_locus_make(GP_LOCUS_COORDINATOR);
			motion = true;
		}
		else if (!gp_slice_join_colocated(candidate, tables, conds))

			/*
			 * A join that is not colocated reads the foreign tables a
			 * segment at a time without its motion: the coordinator
			 * answers, as the plan of a join without a motion is no
			 * slice
			 */
			return gp_locus_make(GP_LOCUS_COORDINATOR);
		replicated = replicated || single_segment;
		if (subquery->hasAggs && !replicated)
		{
			Plan	   *agg = plan;

			while (agg != NULL && !IsA(agg, Agg))
			{
				if (agg->righttree != NULL)
					return gp_locus_make(GP_LOCUS_COORDINATOR);
				agg = agg->lefttree;
			}
			if (agg == NULL ||
				!gp_slice_join_agg_keys((Agg *) agg, tables, subquery, agg_stay))
				return gp_locus_make(GP_LOCUS_COORDINATOR);
		}
	}
	if (is_agg)
		/* The planner puts both the original HAVING and a pushed outer condition
		 * in the aggregate's qual, not necessarily in the subquery's havingQual */
		candidate->havingQual = (Node *) copyObject((Node *) plan->qual);
	cscan = gp_slice_make(plan, candidate, replicated, motion, parse->sortClause);
	*planp = &cscan->scan.plan;
	if (is_agg)
		return locus;
	if (locus.kind != GP_LOCUS_COORDINATOR)
		return locus;
	locus = gp_locus_make(replicated ? GP_LOCUS_ONE_SEGMENT : GP_LOCUS_SEGMENTS);
	locus.replicated = copies;
	return locus;
}

void
gp_slice_subquery_plans(Query *parse, PlannedStmt *stmt)
{
	(void) gp_slice_subquery_walk(parse, &stmt->planTree, false);
}

/* An aggregate of the query, answered by the segments as a column */
typedef struct GpPartialAgg
{
	Aggref	   *aggref;			/* the aggregate of the query */
	Index		pos;			/* its column in the answer of the segments */
	bool		iscount;		/* count moves through a sum of its counts */
	bool		isdistinct;		/* the segments move the distinct values */
} GpPartialAgg;

/* A grouping column of the segments' answer */
typedef struct GpPartialKey
{
	Expr	   *expr;			/* the expression grouped by */
	Node	   *planned;		/* its form in the plan, for the mutator */
	Index		pos;
	Index		ressortgroupref;	/* its mark in the grouping */
} GpPartialKey;

/* What is collected from a query on the way to its partial form */
/* An average, answered by a partial sum and a partial count */
typedef struct GpPartialAvg
{
	Aggref	   *aggref;			/* the average of the query */
	Expr	   *sum;			/* partial sum over its argument */
	Expr	   *count;			/* partial count over its argument */
	int			pos_sum;
	int			pos_count;
} GpPartialAvg;

typedef struct GpPartialStdDev
{
	Aggref	   *aggref;			/* the stddev of the query */
	Expr	   *sum;			/* partial sum over its argument */
	Expr	   *count;			/* partial count over its argument */
	Expr	   *sumsq;			/* partial sum of the squares, in numeric */
	int			pos_sum;
	int			pos_count;
	int			pos_sumsq;
} GpPartialStdDev;

typedef struct GpPartialState
{
	List	   *aggs;			/* GpPartialAgg */
	List	   *avgs;			/* GpPartialAvg */
	List	   *stddevs;		/* GpPartialStdDev */
	List	   *keys;			/* GpPartialKey */
	bool		allow_avg;		/* the segments may answer an average */
	bool		allow_stddev;		/* the segments may answer a stddev */
	bool		allow_distinct;		/* the segments may move distinct values */
	Index		npos;			/* columns of the answer so far */
	int			nextaggno;		/* aggno for the next combining aggregate */
	Plan	   *below;			/* old input, for resolving planned join Vars */
	List	   *below_seen;	/* vars of the resolution, against self-references */
	bool		ok;				/* false once anything unsplittable is met */
} GpPartialState;

/*
 * Whether the segments can answer an aggregate with a column the coordinator
 * finishes over the columns of every segment: min and max of any type, sum of
 * a type it adds up in, and count, whose partial counts the coordinator sums
 * up.  The average divides, so it moves through a partial sum and a partial
 * count of its own.
 */

static bool
gp_partial_splittable(Aggref *aggref)
{
	HeapTuple	agg_tup;
	HeapTuple	proc_tup;
	Form_pg_aggregate aggform;
	Form_pg_proc procform;
	const char *name;
	bool		ok;
	bool		iscount = aggref->aggstar;

	if (aggref->aggkind != AGGKIND_NORMAL || aggref->aggvariadic ||
		aggref->aggdirectargs != NIL ||
		(aggref->aggdistinct != NIL && list_length(aggref->aggdistinct) != 1) ||
		aggref->aggorder != NIL || aggref->aggfilter != NULL)
		return false;
	if (iscount)
	{
		if (aggref->args != NIL)
			return false;
	}
	else if (list_length(aggref->args) != 1 ||
			 list_length(aggref->aggargtypes) != 1)
		return false;
	agg_tup = SearchSysCache1(AGGFNOID, ObjectIdGetDatum(aggref->aggfnoid));
	if (!HeapTupleIsValid(agg_tup))
		return false;
	aggform = (Form_pg_aggregate) GETSTRUCT(agg_tup);
	ok = OidIsValid(aggform->aggcombinefn);
	ReleaseSysCache(agg_tup);
	if (!ok)
		return false;

	proc_tup = SearchSysCache1(PROCOID, ObjectIdGetDatum(aggref->aggfnoid));
	if (!HeapTupleIsValid(proc_tup))
		return false;
	procform = (Form_pg_proc) GETSTRUCT(proc_tup);
	name = pstrdup(NameStr(procform->proname));
	ReleaseSysCache(proc_tup);
	if (iscount)
		return strcmp(name, "count") == 0;
	ok = (strcmp(name, "min") == 0 || strcmp(name, "max") == 0 ||
		  strcmp(name, "sum") == 0 || strcmp(name, "avg") == 0 ||
		  strcmp(name, "count") == 0 || strcmp(name, "stddev_samp") == 0);
	if (!ok)
		return false;

	/*
	 * An average moves through a partial sum and a partial count, so its
	 * result type may differ from the type of its argument.  So may the
	 * result of a sum: sum of int4 answers in int8.  min, max and count
	 * answer in the type of the result itself, and so does a stddev:
	 * the squares of its argument answer in numeric.
	 */
	return strcmp(name, "avg") == 0 || strcmp(name, "sum") == 0 ||
		strcmp(name, "count") == 0 || strcmp(name, "stddev_samp") == 0 ||
		linitial_oid(aggref->aggargtypes) == aggref->aggtype;
}

/* Collect the aggregates of an expression tree, in the order they appear */
/* The OID of a pg_catalog function of one argument, or InvalidOid */
static Oid
gp_partial_func(const char *name, Oid argtype)
{
	Oid			funcoid;

	funcoid = LookupFuncName(list_make2(makeString("pg_catalog"),
										makeString(unconstify(char *, name))),
							 1, &argtype, true);
	return funcoid;
}

/*
 * The transition type the executor reads from the aggregate itself: the
 * planner resolves it in the tree it plans, and a copy taken before the
 * planner carries none
 */
static void
gp_partial_transtype(Aggref *aggref)
{
	HeapTuple	tup = SearchSysCache1(AGGFNOID, ObjectIdGetDatum(aggref->aggfnoid));

	if (HeapTupleIsValid(tup))
	{
		Form_pg_aggregate aggform = (Form_pg_aggregate) GETSTRUCT(tup);
		Oid			inputTypes[FUNC_MAX_ARGS];

		get_aggregate_argtypes(aggref, inputTypes);
		aggref->aggtranstype = resolve_aggregate_transtype(aggref->aggfnoid,
														   aggform->aggtranstype,
														   inputTypes,
														   list_length(aggref->args));
		ReleaseSysCache(tup);
	}
}

/* The partial column of an average: its sum, or the count of its argument */
static Expr *
gp_partial_avg_column(Aggref *avgref, Oid funcoid, Oid resulttype)
{
	Aggref	   *agg = copyObject(avgref);

	agg->aggfnoid = funcoid;
	agg->aggtype = resulttype;
	gp_partial_transtype(agg);
	return (Expr *) agg;
}

/* The expression cast to another type by the function of its cast, or NULL */
static Expr *
gp_partial_cast(Expr *expr, Oid fromtype, Oid totype)
{
	HeapTuple	tup = SearchSysCache2(CASTSOURCETARGET,
									  ObjectIdGetDatum(fromtype),
									  ObjectIdGetDatum(totype));
	Form_pg_cast castform;
	FuncExpr   *func;

	if (!HeapTupleIsValid(tup))
		return NULL;
	castform = (Form_pg_cast) GETSTRUCT(tup);
	if (!OidIsValid(castform->castfunc))
	{
		ReleaseSysCache(tup);
		return NULL;
	}
	func = makeNode(FuncExpr);
	func->funcid = castform->castfunc;
	func->funcresulttype = totype;
	func->args = list_make1(expr);
	ReleaseSysCache(tup);
	return (Expr *) func;
}

/*
 * The final answer of an average: the sum of the partial sums divided by
 * the sum of the partial counts, NULL when no row had a value.  The two
 * combining aggregates take the numbers of the state the executor reads
 * from the plan, as every aggregate of the final target does
 */
static Expr *
gp_partial_avg_final(GpPartialAvg *avg, GpPartialState *state)
{
	Aggref	   *sum;
	Aggref	   *count;
	Expr	   *divisor;
	Expr	   *zero;
	FuncExpr   *eq;
	CaseWhen   *when;
	CaseExpr   *caseexpr;
	FuncExpr   *divide;
	Var		   *var;
	Oid			casetype;
	Oid			eqop;
	Oid			sumoid = gp_partial_func("sum",
							  exprType((Node *) avg->sum));
	Oid			cntsumoid = gp_partial_func("sum",
							  exprType((Node *) avg->count));
	Oid			opno;

	if (!OidIsValid(sumoid) || !OidIsValid(cntsumoid))
		return NULL;

	var = makeVar(OUTER_VAR, avg->pos_sum, exprType((Node *) avg->sum),
				  -1, 0, 0);
	sum = makeNode(Aggref);
	sum->aggfnoid = sumoid;
	sum->aggtype = get_func_rettype(sumoid);
	sum->aggkind = AGGKIND_NORMAL;
	sum->args = list_make1(makeTargetEntry((Expr *) var, 1, NULL, false));
	sum->aggargtypes = list_make1_oid(exprType((Node *) var));
	sum->aggsplit = AGGSPLIT_SIMPLE;
	gp_partial_transtype(sum);
	sum->aggno = state->nextaggno;
	sum->aggtransno = state->nextaggno;
	state->nextaggno++;

	/*
	 * The sum of the partial counts: a sum over a whole-number column
	 * answers in numeric, whatever the catalog keeps in the transition
	 */
	var = makeVar(OUTER_VAR, avg->pos_count, exprType((Node *) avg->count),
				  -1, 0, 0);
	count = makeNode(Aggref);
	count->aggfnoid = cntsumoid;
	count->aggtype = get_func_rettype(cntsumoid);
	count->aggkind = AGGKIND_NORMAL;
	count->args = list_make1(makeTargetEntry((Expr *) var, 1, NULL, false));
	count->aggargtypes = list_make1_oid(exprType((Node *) var));
	count->aggsplit = AGGSPLIT_SIMPLE;
	gp_partial_transtype(count);
	count->aggno = state->nextaggno;
	count->aggtransno = state->nextaggno;
	state->nextaggno++;

	/*
	 * The guard against the zero count: there is no nullif function in
	 * the catalog, NULLIF is the sugar of the parser, so the case it
	 * stands for is written out
	 */
	eqop = LookupOperName(NULL, list_make1(makeString((char *) "=")),
						  count->aggtype, count->aggtype, true, -1);
	if (!OidIsValid(eqop))
		return NULL;
	zero = gp_partial_cast((Expr *) makeConst(INT8OID, -1, InvalidOid, 8,
											  Int64GetDatum(0), false, true),
						   INT8OID, count->aggtype);
	if (zero == NULL)
		return NULL;

	/*
	 * The divide: by the sum of the counts in numeric where the sum
	 * divides by numeric, else in the type of the sum through the cast of
	 * the count sum, as the average of an interval divides by its whole
	 * count
	 */
	opno = LookupOperName(NULL, list_make1(makeString((char *) "/")),
						  sum->aggtype, count->aggtype, true, -1);
	if (OidIsValid(opno))
	{
		divisor = (Expr *) count;
		casetype = count->aggtype;
	}
	else
	{
		opno = LookupOperName(NULL, list_make1(makeString((char *) "/")),
							  sum->aggtype, sum->aggtype, true, -1);
		if (OidIsValid(opno))
			casetype = sum->aggtype;
		else
		{
			opno = LookupOperName(NULL, list_make1(makeString((char *) "/")),
								  sum->aggtype, INT8OID, true, -1);
			if (!OidIsValid(opno))
				return NULL;
			casetype = INT8OID;
		}
		divisor = gp_partial_cast((Expr *) copyObject(count), count->aggtype,
								  casetype);
		if (divisor == NULL)
			return NULL;
	}

	/*
	 * The answer must be of the type of the average itself: a divide that
	 * answers another type would hand the executor a value of another type
	 */
	if (sum->aggtype != avg->aggref->aggtype)
		return NULL;

	eq = makeNode(FuncExpr);
	eq->funcid = get_opcode(eqop);
	eq->funcresulttype = BOOLOID;
	eq->args = list_make2((Expr *) copyObject(count), zero);
	when = makeNode(CaseWhen);
	when->expr = (Expr *) eq;
	when->result = (Expr *) makeNullConst(casetype, -1, InvalidOid);
	caseexpr = makeNode(CaseExpr);
	caseexpr->casetype = casetype;
	caseexpr->casecollid = InvalidOid;
	caseexpr->args = list_make1(when);
	caseexpr->defresult = divisor;

	divide = makeNode(FuncExpr);
	divide->funcid = get_opcode(opno);
	divide->funcresulttype = sum->aggtype;
	divide->args = list_make2(sum, caseexpr);
	return (Expr *) divide;
}

/*
 * The final answer of a stddev: the square root of the variance, the
 * variance computed from the sums of the value, of its square and of the
 * count, NULL when fewer than two rows carried a value.  The three
 * combining aggregates take the numbers of the state the executor reads
 * from the plan, as every aggregate of the final target does
 */
static Expr *
gp_partial_stddev_final(GpPartialStdDev *sd, GpPartialState *state)
{
	Var		   *var;
	Aggref	   *sumagg;
	Aggref	   *cntagg;
	Aggref	   *sqagg;
	Expr	   *num;
	Expr	   *one;
	Expr	   *zero;
	Expr	   *two;
	FuncExpr   *mulfn;
	FuncExpr   *subfn;
	FuncExpr   *nmfn;
	FuncExpr   *vdfn;
	FuncExpr   *ratiofn;
	FuncExpr   *sqrtfn;
	FuncExpr   *ltfn;
	FuncExpr   *lefn;
	CaseWhen   *when;
	CaseExpr   *caseexpr;
	CaseExpr   *inner;
	Oid			opno;
	Oid			mulopno;
	Oid			sqrtoid;

	/* Every column of the answer is a numeric column already */
	var = makeVar(OUTER_VAR, sd->pos_sum, exprType((Node *) sd->sum),
				  -1, 0, 0);
	sumagg = makeNode(Aggref);
	sumagg->aggfnoid = gp_partial_func("sum", exprType((Node *) var));
	sumagg->aggtype = get_func_rettype(sumagg->aggfnoid);
	sumagg->aggkind = AGGKIND_NORMAL;
	sumagg->args = list_make1(makeTargetEntry((Expr *) var, 1, NULL, false));
	sumagg->aggargtypes = list_make1_oid(exprType((Node *) var));
	sumagg->aggsplit = AGGSPLIT_SIMPLE;
	gp_partial_transtype(sumagg);
	sumagg->aggno = state->nextaggno;
	sumagg->aggtransno = state->nextaggno;
	state->nextaggno++;

	var = makeVar(OUTER_VAR, sd->pos_sumsq, exprType((Node *) sd->sumsq),
				  -1, 0, 0);
	sqagg = makeNode(Aggref);
	sqagg->aggfnoid = gp_partial_func("sum", exprType((Node *) var));
	sqagg->aggtype = get_func_rettype(sqagg->aggfnoid);
	sqagg->aggkind = AGGKIND_NORMAL;
	sqagg->args = list_make1(makeTargetEntry((Expr *) var, 1, NULL, false));
	sqagg->aggargtypes = list_make1_oid(exprType((Node *) var));
	sqagg->aggsplit = AGGSPLIT_SIMPLE;
	gp_partial_transtype(sqagg);
	sqagg->aggno = state->nextaggno;
	sqagg->aggtransno = state->nextaggno;
	state->nextaggno++;

	var = makeVar(OUTER_VAR, sd->pos_count, exprType((Node *) sd->count),
				  -1, 0, 0);
	cntagg = makeNode(Aggref);
	cntagg->aggfnoid = gp_partial_func("sum", exprType((Node *) var));
	cntagg->aggtype = get_func_rettype(cntagg->aggfnoid);
	cntagg->aggkind = AGGKIND_NORMAL;
	cntagg->args = list_make1(makeTargetEntry((Expr *) var, 1, NULL, false));
	cntagg->aggargtypes = list_make1_oid(exprType((Node *) var));
	cntagg->aggsplit = AGGSPLIT_SIMPLE;
	gp_partial_transtype(cntagg);
	cntagg->aggno = state->nextaggno;
	cntagg->aggtransno = state->nextaggno;
	state->nextaggno++;

	if (cntagg->aggtype != NUMERICOID)
		return NULL;

	/*
	 * The variance of the sample is the ratio of N * sumX2 - sumX * sumX
	 * and N * (N - 1).  The products ride into the numerator first, the
	 * way the stddev of the coordinator builds it: the arithmetic of
	 * numeric answers a product of whole numbers exactly, and the
	 * numerator of a group whose values agree never comes back negative.
	 * A numerator that rounds to zero answers a zero, and a square root of
	 * a negative number fails the query
	 */
	opno = LookupOperName(NULL, list_make1(makeString((char *) "*")),
						  NUMERICOID, NUMERICOID, true, -1);
	if (!OidIsValid(opno))
		return NULL;
	mulopno = opno;
	mulfn = makeNode(FuncExpr);
	mulfn->funcid = get_opcode(opno);
	mulfn->funcresulttype = NUMERICOID;
	mulfn->args = list_make2((Expr *) cntagg, (Expr *) sqagg);
	num = (Expr *) mulfn;
	mulfn = makeNode(FuncExpr);
	mulfn->funcid = get_opcode(opno);
	mulfn->funcresulttype = NUMERICOID;
	mulfn->args = list_make2((Expr *) sumagg, (Expr *) sumagg);
	subfn = makeNode(FuncExpr);
	opno = LookupOperName(NULL, list_make1(makeString((char *) "-")),
						  NUMERICOID, NUMERICOID, true, -1);
	if (!OidIsValid(opno))
		return NULL;
	subfn->funcid = get_opcode(opno);
	subfn->funcresulttype = NUMERICOID;
	subfn->args = list_make2(num, (Expr *) mulfn);
	num = (Expr *) subfn;
	one = gp_partial_cast((Expr *) makeConst(INT8OID, -1, InvalidOid, 8,
											Int64GetDatum(1), false, true),
						  INT8OID, NUMERICOID);
	if (one == NULL)
		return NULL;
	nmfn = makeNode(FuncExpr);
	nmfn->funcid = get_opcode(opno);
	nmfn->funcresulttype = NUMERICOID;
	nmfn->args = list_make2((Expr *) cntagg, one);
	vdfn = makeNode(FuncExpr);
	vdfn->funcid = get_opcode(mulopno);
	vdfn->funcresulttype = NUMERICOID;
	vdfn->args = list_make2((Expr *) cntagg, (Expr *) nmfn);
	opno = LookupOperName(NULL, list_make1(makeString((char *) "/")),
						  NUMERICOID, NUMERICOID, true, -1);
	if (!OidIsValid(opno))
		return NULL;
	ratiofn = makeNode(FuncExpr);
	ratiofn->funcid = get_opcode(opno);
	ratiofn->funcresulttype = NUMERICOID;
	ratiofn->args = list_make2(num, (Expr *) vdfn);
	sqrtoid = gp_partial_func("sqrt", NUMERICOID);
	if (!OidIsValid(sqrtoid))
		return NULL;
	sqrtfn = makeNode(FuncExpr);
	sqrtfn->funcid = sqrtoid;
	sqrtfn->funcresulttype = NUMERICOID;
	sqrtfn->args = list_make1((Expr *) ratiofn);
	zero = gp_partial_cast((Expr *) makeConst(INT8OID, -1, InvalidOid, 8,
											 Int64GetDatum(0), false, true),
						   INT8OID, NUMERICOID);
	if (zero == NULL)
		return NULL;
	two = gp_partial_cast((Expr *) makeConst(INT8OID, -1, InvalidOid, 8,
											Int64GetDatum(2), false, true),
						  INT8OID, NUMERICOID);
	if (two == NULL)
		return NULL;
	opno = LookupOperName(NULL, list_make1(makeString((char *) "<=")),
						  NUMERICOID, NUMERICOID, true, -1);
	if (!OidIsValid(opno))
		return NULL;
	lefn = makeNode(FuncExpr);
	lefn->funcid = get_opcode(opno);
	lefn->funcresulttype = BOOLOID;
	lefn->args = list_make2(num, zero);
	when = makeNode(CaseWhen);
	when->expr = (Expr *) lefn;
	when->result = (Expr *) zero;
	inner = makeNode(CaseExpr);
	inner->casetype = NUMERICOID;
	inner->casecollid = InvalidOid;
	inner->args = list_make1(when);
	inner->defresult = (Expr *) sqrtfn;
	opno = LookupOperName(NULL, list_make1(makeString((char *) "<")),
						  NUMERICOID, NUMERICOID, true, -1);
	if (!OidIsValid(opno))
		return NULL;
	ltfn = makeNode(FuncExpr);
	ltfn->funcid = get_opcode(opno);
	ltfn->funcresulttype = BOOLOID;
	ltfn->args = list_make2((Expr *) cntagg, two);
	when = makeNode(CaseWhen);
	when->expr = (Expr *) ltfn;
	when->result = (Expr *) makeNullConst(NUMERICOID, -1, InvalidOid);
	caseexpr = makeNode(CaseExpr);
	caseexpr->casetype = NUMERICOID;
	caseexpr->casecollid = InvalidOid;
	caseexpr->args = list_make1(when);
	caseexpr->defresult = (Expr *) inner;
	return (Expr *) caseexpr;
}

static bool
gp_partial_walker(Node *node, GpPartialState *state)
{
	ListCell   *lc;

	if (node == NULL)
		return false;
	/*
	 * A parameter of the query has no value in the SQL text of a fragment;
	 * the aggregate stays whole where the parameter lives
	 */
	if (IsA(node, Param) && ((Param *) node)->paramkind == PARAM_EXTERN)
	{
		state->ok = false;
		return true;
	}
	if (IsA(node, Aggref))
	{
		Aggref	   *aggref = (Aggref *) node;
		GpPartialAgg *partial;

		if (!gp_partial_splittable(aggref))
		{
			state->ok = false;
			return true;
		}

		/*
		 * The segments answer a distinct aggregate through the distinct
		 * values of their share, and not every builder of a fragment
		 * carries those
		 */
		if (aggref->aggdistinct != NIL && !state->allow_distinct)
		{
			state->ok = false;
			return true;
		}
		foreach(lc, state->aggs)
		{
			partial = lfirst(lc);
			if (equal(partial->aggref, aggref))
				return false;
		}
		foreach(lc, state->avgs)
		{
			GpPartialAvg *pa = lfirst(lc);

			if (equal(pa->aggref, aggref))
				return false;
		}
		foreach(lc, state->stddevs)
		{
			GpPartialStdDev *sd = lfirst(lc);

			if (equal(sd->aggref, aggref))
				return false;
		}
		{
			HeapTuple	tup = SearchSysCache1(PROCOID,
											  ObjectIdGetDatum(aggref->aggfnoid));
			const char *proname;

			if (!HeapTupleIsValid(tup))
			{
				state->ok = false;
				return true;
			}
			proname = pstrdup(NameStr(((Form_pg_proc) GETSTRUCT(tup))->proname));
			ReleaseSysCache(tup);
			if (strcmp(proname, "avg") == 0 && !state->allow_avg)
			{
				state->ok = false;
				return true;
			}
			if (strcmp(proname, "avg") == 0)
			{
				GpPartialAvg *pa = palloc0(sizeof(GpPartialAvg));
				Oid			sumoid = gp_partial_func("sum",
									 linitial_oid(aggref->aggargtypes));
				Oid			cntoid = gp_partial_func("count", ANYOID);

				if (!OidIsValid(sumoid) || !OidIsValid(cntoid))
				{
					state->ok = false;
					return true;
				}
				pa->aggref = aggref;
				pa->sum = gp_partial_avg_column(aggref, sumoid,
												get_func_rettype(sumoid));
				pa->count = gp_partial_avg_column(aggref, cntoid,
												  get_func_rettype(cntoid));
				pa->pos_sum = ++state->npos;
				pa->pos_count = ++state->npos;
				state->avgs = lappend(state->avgs, pa);
				return false;
			}
		if (strcmp(proname, "stddev_samp") == 0)
		{
			GpPartialStdDev *sd = palloc0(sizeof(GpPartialStdDev));
			Oid			argtype = linitial_oid(aggref->aggargtypes);
			Oid			sumoid;
			Oid			cntoid;
			Node	   *arg;
			Expr	   *xnum;
			Expr	   *mul;
			Oid			opno;
			FuncExpr   *mulfn;
			Aggref	   *sumsq;

			if (!state->allow_stddev)
			{
				state->ok = false;
				return true;
				}

			/*
			 * The squares of a float argument lose digits in their sum:
			 * only the arguments whose squares the numeric arithmetic
			 * answers exactly take the split
			 */
			if (argtype != NUMERICOID && argtype != INT2OID &&
				argtype != INT4OID && argtype != INT8OID)
			{
				state->ok = false;
				return true;
				}
			sumoid = gp_partial_func("sum", argtype);
			cntoid = gp_partial_func("count", ANYOID);
			if (!OidIsValid(sumoid) || !OidIsValid(cntoid))
			{
				state->ok = false;
				return true;
				}
			opno = LookupOperName(NULL, list_make1(makeString((char *) "*")),
								  NUMERICOID, NUMERICOID, true, -1);
			if (!OidIsValid(opno))
			{
				state->ok = false;
				return true;
				}
			arg = linitial(aggref->args);
			if (IsA(arg, TargetEntry))
				arg = (Node *) ((TargetEntry *) arg)->expr;
			xnum = (Expr *) copyObject(arg);
			if (argtype != NUMERICOID)
			{
				xnum = gp_partial_cast(xnum, argtype, NUMERICOID);
				if (xnum == NULL)
				{
					state->ok = false;
					return true;
					}
				}
			mulfn = makeNode(FuncExpr);
			mulfn->funcid = get_opcode(opno);
			mulfn->funcresulttype = NUMERICOID;
			mulfn->args = list_make2(xnum, xnum);
			mul = (Expr *) mulfn;
			sd->aggref = aggref;
			sd->sum = gp_partial_avg_column(aggref, sumoid,
											get_func_rettype(sumoid));
			sd->count = gp_partial_avg_column(aggref, cntoid,
											  get_func_rettype(cntoid));
			sumsq = makeNode(Aggref);
			sumsq->aggfnoid = gp_partial_func("sum", NUMERICOID);
			sumsq->aggtype = get_func_rettype(sumsq->aggfnoid);
			sumsq->aggkind = AGGKIND_NORMAL;
			sumsq->args = list_make1(makeTargetEntry(mul, 1, NULL, false));
			sumsq->aggargtypes = list_make1_oid(NUMERICOID);
			sumsq->aggsplit = AGGSPLIT_SIMPLE;
			gp_partial_transtype(sumsq);
			sd->sumsq = (Expr *) sumsq;
			sd->pos_sum = ++state->npos;
			sd->pos_count = ++state->npos;
			sd->pos_sumsq = ++state->npos;
			state->stddevs = lappend(state->stddevs, sd);
			return false;		}
		partial = palloc0(sizeof(GpPartialAgg));
		partial->aggref = aggref;
		partial->iscount = strcmp(proname, "count") == 0;
		partial->isdistinct = aggref->aggdistinct != NIL;
		state->npos++;
		partial->pos = state->npos;
		state->aggs = lappend(state->aggs, partial);
		return false;	}
	}
	return expression_tree_walker(node, gp_partial_walker, state);
}

/* A parameter of the query has no value in the SQL text of a fragment */
static bool
gp_slice_extern_param_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Param) && ((Param *) node)->paramkind == PARAM_EXTERN)
		return true;
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, gp_slice_extern_param_walker,
								 context, 0);
	return expression_tree_walker(node, gp_slice_extern_param_walker, context);
}

/* The checker of contain_mutable_functions(): a function of no immutability */
static bool
gp_partial_mutable_checker(Oid func_id, void *context)
{
	return func_volatile(func_id) != PROVOLATILE_IMMUTABLE;
}

/* The checker of contain_mutable_functions(), over a part of the query */
static bool
gp_partial_mutable_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;

	/*
	 * The segment of the row is the value of one server: it answers the
	 * same on every row of the server, and the SQL of the fragment keeps
	 * it as it is
	 */
	if (IsA(node, FuncExpr) &&
		((FuncExpr *) node)->funcid == *(Oid *) context)
		return false;
	if (check_functions_in_node(node, gp_partial_mutable_checker, NULL))
		return true;

	/* These nodes need the rules of contain_mutable_functions() too.  Be
	 * conservative rather than duplicate its detailed JSON and XML rules. */
	if (IsA(node, SQLValueFunction) || IsA(node, NextValueExpr) ||
		IsA(node, JsonConstructorExpr) || IsA(node, JsonExpr) ||
		IsA(node, XmlExpr))
		return true;

	if (IsA(node, Query))
		return query_tree_walker((Query *) node, gp_partial_mutable_walker,
								 context, 0);
	return expression_tree_walker(node, gp_partial_mutable_walker, context);
}

/*
 * Whether the parts of the query that move to the segments verbatim answer
 * differently there: volatile functions read the state of the server they
 * run on.  The caller refuses the rewrite and the coordinator answers
 */
static bool
gp_partial_mutable_parts(Query *parse, GpPartialState *state)
{
	Oid			segment_fn;
	ListCell   *lc;

	segment_fn = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
			CStringGetDatum("gp.segment_id()")));
	if (parse->jointree->quals != NULL &&
		gp_partial_mutable_walker(parse->jointree->quals, &segment_fn))
		return true;
	foreach(lc, state->aggs)
	{
		GpPartialAgg *partial = lfirst(lc);

		if (gp_partial_mutable_walker((Node *) partial->aggref->args,
									  &segment_fn))
			return true;
	}
	foreach(lc, state->avgs)
	{
		GpPartialAvg *pa = lfirst(lc);

		if (gp_partial_mutable_walker((Node *) pa->aggref->args, &segment_fn))
			return true;
	}
	return false;
}

/* Replace a group key with its column, an aggregate with its combining one */
static Node *
gp_partial_mutator(Node *node, GpPartialState *state)
{
	ListCell   *lc;

	if (node == NULL)
		return NULL;
	/*
	 * A planned var of the old input resolves through the target lists of
	 * the plan below, down to a var the query knows.  The resolution is
	 * guarded against circles: a node without children whose target list
	 * refers to its own outputs — a gather of a replaced scan — leaves the
	 * var unresolved, and the caller refuses the rewrite
	 */
	if (IsA(node, Var) && state->below != NULL &&
		(((Var *) node)->varno == OUTER_VAR ||
		 ((Var *) node)->varno == INNER_VAR))
	{
		Plan	   *source = state->below;

		while (IsA(node, Var) &&
			   (((Var *) node)->varno == OUTER_VAR ||
				((Var *) node)->varno == INNER_VAR))
		{
			Var		   *var = (Var *) node;
			TargetEntry *tle;

			if (list_member_ptr(state->below_seen, node))
				break;
			state->below_seen = lappend(state->below_seen, node);
			if (var->varattno <= 0 ||
				var->varattno > list_length(source->targetlist))
				break;
			tle = list_nth(source->targetlist, var->varattno - 1);
			node = (Node *) tle->expr;
			if (IsA(node, Var) &&
				((Var *) node)->varno == INNER_VAR && source->righttree != NULL)
				source = source->righttree;
			else if (IsA(node, Var) &&
					 ((Var *) node)->varno == OUTER_VAR && source->lefttree != NULL)
				source = source->lefttree;
		}
	}
	foreach(lc, state->keys)
	{
		GpPartialKey *key = lfirst(lc);

		if (equal(key->expr, node) ||
			(key->planned != NULL && equal(key->planned, node)) ||
			(IsA(key->expr, Var) && IsA(node, Var) &&
			 ((Var *) key->expr)->varno == ((Var *) node)->varno &&
			 ((Var *) key->expr)->varattno == ((Var *) node)->varattno))
			return (Node *) makeVar(OUTER_VAR, key->pos,
									exprType(node), exprTypmod(node),
									exprCollation(node), 0);
	}
	if (IsA(node, Aggref))
	{
		Aggref	   *aggref = (Aggref *) node;
		Aggref	   *combine;
		Var		   *var;

		foreach(lc, state->avgs)
		{
			GpPartialAvg *pa = lfirst(lc);

			if (equal(pa->aggref, aggref))
			{
				Expr	   *final = gp_partial_avg_final(pa, state);

				if (final == NULL)
				{
					state->ok = false;
					return (Node *) copyObject(aggref);
				}
				return (Node *) final;
			}
		}
		foreach(lc, state->stddevs)
		{
			GpPartialStdDev *sd = lfirst(lc);

			if (equal(sd->aggref, aggref))
			{
				Expr	   *final = gp_partial_stddev_final(sd, state);

				if (final == NULL)
				{
					state->ok = false;
					return (Node *) copyObject(aggref);
				}
				return (Node *) final;
			}
		}
		foreach(lc, state->aggs)
		{
			GpPartialAgg *partial = lfirst(lc);
			HeapTuple	tup;
			Form_pg_proc procform;
			const char *proname;
			Oid			combineoid;
			Oid			combinetype;
			Expr	   *result;

			if (!equal(partial->aggref, aggref))
				continue;
			tup = SearchSysCache1(PROCOID, ObjectIdGetDatum(aggref->aggfnoid));
			if (!HeapTupleIsValid(tup))
			{
				state->ok = false;
				return node;
			}
			procform = (Form_pg_proc) GETSTRUCT(tup);
			proname = pstrdup(NameStr(procform->proname));
			ReleaseSysCache(tup);

			/*
			 * count counts the partial columns instead of adding them, so
			 * its combining aggregate is a sum.  The partial column of every
			 * aggregate has the result type of the aggregate itself.
			 */
			if (partial->iscount)
				proname = "sum";
			combineoid = gp_partial_func(proname, aggref->aggtype);
			if (!OidIsValid(combineoid))
			{
				state->ok = false;
				return node;
			}
			combinetype = get_func_rettype(combineoid);
			combine = makeNode(Aggref);
			combine->aggfnoid = combineoid;
			combine->aggtype = combinetype;
			combine->aggcollid = aggref->aggcollid;
			combine->inputcollid = aggref->inputcollid;
			combine->aggkind = AGGKIND_NORMAL;
			var = makeVar(OUTER_VAR, partial->pos, aggref->aggtype,
						  -1, aggref->aggcollid, 0);
			combine->args = list_make1(makeTargetEntry((Expr *) var, 1,
													   NULL, false));
			combine->aggargtypes = list_make1_oid(aggref->aggtype);
			combine->aggsplit = AGGSPLIT_SIMPLE;
			gp_partial_transtype(combine);
			combine->aggno = state->nextaggno;
			combine->aggtransno = state->nextaggno;
			state->nextaggno++;

			/*
			 * The combining aggregate runs over its own result type, which
			 * it may answer in another type: sum of int8 answers in numeric.
			 * The value must come back in the type of the original aggregate.
			 */
			if (combinetype == aggref->aggtype)
				return (Node *) combine;
			result = gp_partial_cast((Expr *) combine, combinetype,
									 aggref->aggtype);
			if (result == NULL)
			{
				state->ok = false;
				return node;
			}
			return (Node *) result;
		}
		state->ok = false;
		return node;
	}
	return expression_tree_mutator(node, gp_partial_mutator, state);
}

/* A final aggregate may read only the columns of the segments' answer */
static bool
gp_partial_final_vars(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Var) && ((Var *) node)->varno != OUTER_VAR)
		return true;
	return expression_tree_walker(node, gp_partial_final_vars, context);
}

/* The entries of a target list stand in the order of their numbers */
static int
gp_slice_targetentry_resno_cmp(const ListCell *a, const ListCell *b)
{
	return lfirst_node(TargetEntry, a)->resno - lfirst_node(TargetEntry, b)->resno;
}

/*
 * The slice that replaces the input of a partial aggregate: its columns are
 * those of the answer of the segments, and its SQL is given ready, deparsed
 * from the remote query of the caller or built for the fragment.
 */
static CustomScan *
gp_slice_partial_cscan(Agg *agg, GpPartialState *state, const char *remote_sql,
					   List *remote_cols, bool motion, bool autonomous,
					   int only)
{
	CustomScan *cscan = makeNode(CustomScan);
	Plan	   *below = agg->plan.lefttree;
	List	   *tlist = NIL;
	ListCell   *lc;
	int			pos = 0;

	foreach(lc, remote_cols)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		TargetEntry *out;
		Var		   *var;

		pos++;
		var = makeVar(INDEX_VAR, pos, exprType((Node *) tle->expr),
					  exprTypmod((Node *) tle->expr),
					  exprCollation((Node *) tle->expr), 0);
		out = makeTargetEntry((Expr *) var, tle->resno, NULL, false);
		out->ressortgroupref = tle->ressortgroupref;
		tlist = lappend(tlist, out);
	}
	cscan->scan.plan.targetlist = tlist;
	cscan->scan.plan.qual = NIL;
	cscan->scan.scanrelid = 0;
	cscan->scan.plan.startup_cost = below->startup_cost;
	cscan->scan.plan.total_cost = below->total_cost;
	cscan->scan.plan.plan_rows = below->plan_rows;
	cscan->scan.plan.plan_width = below->plan_width;
	cscan->custom_scan_tlist = copyObject(remote_cols);
	cscan->custom_private = list_make4(makeString(pstrdup(remote_sql)),
									   makeBoolean(false), makeBoolean(motion),
									   makeBoolean(autonomous));
	if (only != 0)
		cscan->custom_private = lappend(cscan->custom_private,
										makeInteger(only));
	cscan->methods = &gp_slice_plan_methods;
	return cscan;
}

/* Rebuild the final aggregate over the columns of the segments' answer */
static bool
gp_slice_partial_combine(Agg *agg, GpPartialState *state, Plan *below,
						 CustomScan *cscan, List *final_target, List *final_qual)
{
	List	   *tlist = NIL;
	ListCell   *lc;

	/* The final aggregate over the columns of the answer */
	state->ok = true;
	state->below = below;
	foreach(lc, final_target)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		TargetEntry *out;
		Node	   *expr = NULL;
		ListCell   *lk;

		/*
		 * A grouping column of the final aggregate reads its column of
		 * the answer by the mark of the grouping: the forms of an
		 * expression in the parse tree and in the plan differ, and the
		 * mutator below matches them one node at a time
		 */
		if (tle->ressortgroupref != 0)
		{
			ListCell   *lk2;

			foreach(lk2, state->keys)
			{
				GpPartialKey *key = lfirst(lk2);

				if (key->ressortgroupref == tle->ressortgroupref)
				{
					expr = (Node *) makeVar(OUTER_VAR, key->pos,
											exprType((Node *) tle->expr),
											exprTypmod((Node *) tle->expr),
											exprCollation((Node *) tle->expr),
											0);
					break;
				}
			}
		}
		state->below_seen = NIL;
		if (expr == NULL && !(IsA(tle->expr, Var) &&
							  ((Var *) tle->expr)->varno == OUTER_VAR))
			expr = gp_partial_mutator((Node *) tle->expr, state);
		if (expr == NULL)
			expr = (Node *) tle->expr;
		(void) lk;

		if (!state->ok)
			return false;
		out = makeTargetEntry((Expr *) expr, tle->resno,
							  tle->resname ? pstrdup(tle->resname) : NULL,
							  tle->resjunk);
		out->ressortgroupref = tle->ressortgroupref;
		tlist = lappend(tlist, out);
	}
	{
		List	   *qual = (List *) gp_partial_mutator((Node *) final_qual, state);

		if (!state->ok)
			return false;

		/*
		 * An unmatched key leaves a Var of the old input behind, and the
		 * executor asserts against it.  Planned grouping of a query whose
		 * grouping moved into a grouping rangetable entry is such a case:
		 * refuse the rewrite, the coordinator plan answers it as before.
		 */
		if (gp_partial_final_vars((Node *) tlist, NULL) ||
			gp_partial_final_vars((Node *) qual, NULL))
			return false;
		agg->plan.qual = qual;
	}

	{
		AttrNumber *oldcols = agg->grpColIdx;
		Oid		   *oldoperators = agg->grpOperators;
		Oid		   *oldcollations = agg->grpCollations;
		AttrNumber *grpColIdx = palloc_array(AttrNumber, list_length(state->keys));
		Oid		   *operators = palloc_array(Oid, list_length(state->keys));
		Oid		   *collations = palloc_array(Oid, list_length(state->keys));
		int			i = 0;

		foreach(lc, state->keys)
		{
			GpPartialKey *key = lfirst(lc);
			int			j;

			grpColIdx[i] = key->pos;
			for (j = 0; j < agg->numCols; j++)
			{
				TargetEntry *old = list_nth(below->targetlist, oldcols[j] - 1);

				if (old->ressortgroupref == key->ressortgroupref)
					break;
			}
			if (j == agg->numCols)
				return false;
			operators[i] = oldoperators[j];
			collations[i] = oldcollations[j];
			i++;
		}
		agg->grpColIdx = grpColIdx;
		agg->grpOperators = operators;
		agg->grpCollations = collations;
	}
	agg->aggsplit = AGGSPLIT_SIMPLE;
	agg->plan.targetlist = tlist;
	agg->plan.lefttree = &cscan->scan.plan;
	return true;
}

/* Finish a partial aggregate over the slice built from its remote query */
static bool
gp_slice_partial_finish(Agg *agg, GpPartialState *state,
						Query *remote, bool motion,
						List *final_target, List *final_qual, int only)
{
	char	   *sql;
	char	   *own;
	CustomScan *cscan;

	sql = pg_get_querydef(gp_slice_time_copy(remote), false);
	own = gp_slice_own_sql(remote);
	if (own != NULL)
		sql = psprintf("%s %s %s", sql,
					   remote->jointree->quals != NULL ? "AND" : "WHERE",
					   own);
	cscan = gp_slice_partial_cscan(agg, state, sql,
								   remote->targetList, motion,
								   gp_slice_autonomous(remote),
								   only);

	return gp_slice_partial_combine(agg, state, agg->plan.lefttree, cscan,
									final_target, final_qual);
}

/*
 * Whether a cast from one type to another answers through a function, so a
 * combine aggregate of the first type can come back in the second
 */
static bool
gp_partial_castable(Oid fromtype, Oid totype)
{
	HeapTuple	tup = SearchSysCache2(CASTSOURCETARGET,
									  ObjectIdGetDatum(fromtype),
									  ObjectIdGetDatum(totype));
	bool		ok = false;

	if (HeapTupleIsValid(tup))
	{
		ok = OidIsValid(((Form_pg_cast) GETSTRUCT(tup))->castfunc);
		ReleaseSysCache(tup);
	}
	return ok;
}

/*
 * A combining sum over a partial column of the given type, for the combine
 * query of the segments: the column and the aggregate are appended, with a
 * cast back to the column type when the sum answers in another one
 */
static bool
gp_two_phase_sum_combine(StringInfo cols, StringInfo aggs,
						 const char *colname, Oid coltype)
{
	Oid			sumoid = gp_partial_func("sum", coltype);
	Oid			combinetype;
	const char *cast = "";

	if (!OidIsValid(sumoid))
		return false;
	combinetype = get_func_rettype(sumoid);
	if (combinetype != coltype)
	{
		if (!gp_partial_castable(combinetype, coltype))
			return false;
		cast = psprintf("::%s", format_type_be(coltype));
	}
	appendStringInfo(cols, "%s%s %s", cols->len > 0 ? ", " : "",
					 quote_identifier(colname), format_type_be(coltype));
	appendStringInfo(aggs, "%ssum(%s)%s", aggs->len > 0 ? ", " : "",
					 quote_identifier(colname), cast);
	return true;
}

/*
 * Answer an aggregate whose grouping does not cover the distribution key in
 * two phases.  Every segment runs a partial aggregate over its own rows, and
 * the partials of all the segments answer one combine query: each segment
 * combines the groups the hash of the grouping columns assigns to it, so
 * every group is combined exactly once, and the coordinator finishes the
 * aggregate over the per-segment answers.  No row of the table crosses the
 * the peers: the motion carries the partials only.
 *
 * The fragment is built as text.  The partial aggregate moves as a
 * serialized plan, like the motion of a join, and the combine query reads it
 * through gp.peer_query(), keeping to the columns of the answer for its own
 * grouping and aggregation.
 */
static bool
gp_slice_agg_two_phase(Query *parse, Agg *agg, Plan *below)
{
	RangeTblRef *ref;
	RangeTblEntry *rte;
	Relation	rel;
	TupleDesc	tupdesc;
	GpPolicy	policy;
	GpPartialState state;
	StringInfoData sql;
	StringInfoData cols;
	StringInfoData keys;
	StringInfoData map;
	StringInfoData aggs;
	ListCell   *lc;
	int			nkeys;
	int			pos;
	StringInfoData marker;
	Query	   *remote;
	AttrNumber *keyatts;
	char	   *planned;
	int			only = 0;

	if (agg->numCols == 0 || agg->numCols != list_length(parse->groupClause) ||
		gp_dispatch_in_xact())
		return false;
	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef))
		return false;
	ref = linitial_node(RangeTblRef, parse->jointree->fromlist);
	rte = rt_fetch(ref->rtindex, parse->rtable);
	if (rte->rtekind != RTE_RELATION || !gp_policy_get(rte->relid, &policy) ||
		policy.replicated || policy.nbuckets <= 0 ||
		gp_policy_has_coordinator(&policy))
		return false;

	rel = table_open(rte->relid, AccessShareLock);
	tupdesc = RelationGetDescr(rel);
	for (int i = 0; i < tupdesc->natts; i++)
	{
		if (TupleDescAttr(tupdesc, i)->attisdropped)
		{
			table_close(rel, AccessShareLock);
			return false;
		}
	}

	memset(&state, 0, sizeof(state));
	state.aggs = NIL;
	state.avgs = NIL;
	state.keys = NIL;
	state.allow_avg = true;
	state.npos = 0;
	state.nextaggno = 0;
	state.below = NULL;
	state.ok = true;

	nkeys = 0;
	keyatts = palloc_array(AttrNumber, list_length(parse->groupClause));
	foreach(lc, parse->groupClause)
	{
		SortGroupClause *sc = lfirst_node(SortGroupClause, lc);
		TargetEntry *tle = get_sortgroupclause_tle(sc, parse->targetList);
		GpPartialKey *key;
		Var		   *var;

		if (tle == NULL || !IsA(tle->expr, Var))
		{
			table_close(rel, AccessShareLock);
			return false;
		}
		var = (Var *) tle->expr;
		if (var->varno != ref->rtindex || var->varattno <= 0 ||
			!gp_slice_hashable(var->vartype))
		{
			table_close(rel, AccessShareLock);
			return false;
		}
		key = palloc0(sizeof(GpPartialKey));
		key->expr = tle->expr;
		state.npos++;
		key->pos = state.npos;
		key->ressortgroupref = tle->ressortgroupref;
		state.keys = lappend(state.keys, key);
		keyatts[nkeys++] = var->varattno;
	}

	gp_partial_walker((Node *) parse->targetList, &state);
	if (state.ok)
		gp_partial_walker((Node *) parse->havingQual, &state);
	if (state.ok && gp_partial_mutable_parts(parse, &state))
		state.ok = false;
	if (state.ok && parse->jointree->quals != NULL &&
		gp_slice_extern_param_walker(parse->jointree->quals, NULL))
		state.ok = false;
	if (!state.ok || (state.aggs == NIL && state.avgs == NIL))
	{
		table_close(rel, AccessShareLock);
		return false;
	}

	/*
	 * The partial aggregate over the rows of one segment: the grouping
	 * columns and the aggregates are its whole answer, named for the combine
	 * query
	 */
	initStringInfo(&keys);
	initStringInfo(&map);
	appendStringInfoString(&map, "ARRAY[");
	for (int i = 0; i < policy.nbuckets; i++)
		appendStringInfo(&map, "%s%d", i > 0 ? "," : "", policy.map[i]);
	appendStringInfoString(&map, "]");

	/*
	 * The marker is the query of the partial aggregate, deparsed as before
	 * and wrapped in the ownership filter: every segment computes the
	 * partials
	 * of the groups of the asking segment only.  The filter reads the
	 * output columns of the aggregate, and the planner puts it below the
	 * grouping
	 */
	remote = copyObject(parse);
	if (remote->jointree->quals != NULL &&
		IsA(remote->jointree->quals, List))
		remote->jointree->quals =
			(Node *) makeBoolExpr(AND_EXPR, (List *) remote->jointree->quals, -1);
	remote->targetList = NIL;
	pos = 0;
	foreach(lc, state.keys)
	{
		GpPartialKey *key = lfirst(lc);
		TargetEntry *tle = makeTargetEntry(copyObject(key->expr),
										   key->pos,
										   pstrdup(NameStr(TupleDescAttr(tupdesc,
																	 keyatts[pos++] - 1)->attname)),
										   false);

		tle->ressortgroupref = key->ressortgroupref;
		remote->targetList = lappend(remote->targetList, tle);
	}
	for (Index p = (Index) list_length(state.keys) + 1; p <= state.npos;)
	{
		GpPartialAgg *part = NULL;
		GpPartialAvg *pa = NULL;
		TargetEntry *tle;

		foreach(lc, state.aggs)
		{
			part = lfirst(lc);

			if (part->pos == p)
				break;
			part = NULL;
		}
		if (part != NULL)
		{
			tle = makeTargetEntry((Expr *) copyObject(part->aggref),
								  part->pos,
								  psprintf("gp_p%u", part->pos),
								  false);
			remote->targetList = lappend(remote->targetList, tle);
			p++;
			continue;
		}
		foreach(lc, state.avgs)
		{
			pa = lfirst(lc);

			if (pa->pos_sum == p)
				break;
			pa = NULL;
		}
		if (pa == NULL)
			elog(ERROR, "a partial column has no aggregate");
		tle = makeTargetEntry((Expr *) copyObject(pa->sum),
							  pa->pos_sum,
							  psprintf("gp_p%d", pa->pos_sum),
							  false);
		remote->targetList = lappend(remote->targetList, tle);
		tle = makeTargetEntry((Expr *) copyObject(pa->count),
							  pa->pos_count,
							  psprintf("gp_p%d", pa->pos_count),
							  false);
		remote->targetList = lappend(remote->targetList, tle);
		p += 2;
	}
	remote->havingQual = NULL;
	remote->sortClause = NIL;
	remote->limitCount = NULL;
	remote->limitOffset = NULL;

	pos = 0;
	foreach(lc, state.keys)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, keyatts[pos++] - 1);

		appendStringInfo(&keys, "%s%s%s", keys.len > 0 ? ", " : "",
						 quote_identifier(NameStr(att->attname)),
						 att->attcollation != InvalidOid ?
						 " COLLATE pg_catalog.default" : "");
	}
	initStringInfo(&marker);
	appendStringInfo(&marker,
					 "SELECT * FROM (%s) AS gp_partial WHERE (%s)[gp.bucket(%d, %s) + 1] "
					 "OPERATOR(pg_catalog.=) (SELECT current_setting('gp.requester_segment')::int4)",
					 pg_get_querydef(gp_slice_time_copy(remote), false), map.data,
					 policy.nbuckets, keys.data);
	planned = gp_fragment_plan(marker.data);

	/* A table pinned to one segment answers there alone */
	if (policy.nbuckets > 0)
	{
		bool		uniform = true;

		for (int i = 1; i < policy.nbuckets; i++)
			if (policy.map[i] != policy.map[0])
			{
				uniform = false;
				break;
		}
		if (uniform)
			only = policy.map[0];
	}

	/*
	 * The combine query of every segment over the partials of all of them:
	 * the groups whose hash lands on the segment, as the segment reads its
	 * own number from gp.segment_id
	 */
	initStringInfo(&sql);
	initStringInfo(&cols);
	initStringInfo(&aggs);

	pos = 0;
	foreach(lc, state.keys)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, keyatts[pos++] - 1);

		appendStringInfo(&cols, "%s%s %s", cols.len > 0 ? ", " : "",
						 quote_identifier(NameStr(att->attname)),
						 format_type_with_typemod(att->atttypid,
												  att->atttypmod));
	}
	table_close(rel, AccessShareLock);
	for (Index p = (Index) list_length(state.keys) + 1; p <= state.npos;)
	{
		GpPartialAgg *partial = NULL;
		GpPartialAvg *pa = NULL;
		char	   *colname;

		foreach(lc, state.aggs)
		{
			partial = lfirst(lc);

			if (partial->pos == p)
				break;
			partial = NULL;
		}
		if (partial != NULL)
		{
			Aggref	   *aggref = partial->aggref;
			const char *proname = get_func_name(aggref->aggfnoid);

			colname = psprintf("gp_p%u", partial->pos);
			if (partial->iscount || strcmp(proname, "sum") == 0)
			{
				if (!gp_two_phase_sum_combine(&cols, &aggs, colname,
											  aggref->aggtype))
					return false;
			}
			else
			{
				appendStringInfo(&cols, "%s%s %s",
								 cols.len > 0 ? ", " : "",
								 quote_identifier(colname),
								 format_type_be(aggref->aggtype));
				appendStringInfo(&aggs, "%s%s(%s)",
								 aggs.len > 0 ? ", " : "",
								 proname, quote_identifier(colname));
			}
			p++;
			continue;
		}
		foreach(lc, state.avgs)
		{
			pa = lfirst(lc);

			if (pa->pos_sum == p)
				break;
			pa = NULL;
		}
		if (pa == NULL)
			elog(ERROR, "a partial column has no aggregate");

		/*
		 * The average divides only on the coordinator, which finishes it
		 * over the sums of the partial sums and counts; the combine
		 * query keeps both columns in the types of the partials
		 */
		colname = psprintf("gp_p%d", pa->pos_sum);
		if (!gp_two_phase_sum_combine(&cols, &aggs, colname,
									  exprType((Node *) pa->sum)))
			return false;
		colname = psprintf("gp_p%d", pa->pos_count);
		if (!gp_two_phase_sum_combine(&cols, &aggs, colname, INT8OID))
			return false;
		p += 2;
	}

	appendStringInfo(&sql,
					 "SELECT %s, %s FROM gp.peer_query(%s) AS gp_two_phase(%s) "
					 "GROUP BY %s HAVING (%s)[gp.bucket(%d, %s) + 1] "
					 "OPERATOR(pg_catalog.=) current_setting('gp.segment_id')::int4",
					 keys.data, aggs.data, quote_literal_cstr(planned),
					 cols.data, keys.data, map.data, policy.nbuckets, keys.data);

	{
		CustomScan *cscan = gp_slice_partial_cscan(agg, &state, sql.data,
												   remote->targetList, true,
												   gp_slice_autonomous(parse),
												   only);

		return gp_slice_partial_combine(agg, &state, below, cscan,
										parse->targetList,
										(List *) parse->havingQual);
	}
}

/*
 * Whether a grouping key of the query is, or reads, the segment itself:
 * gp.segment_id() is the value of one server, so a group keyed by it keeps
 * whole on that server, whatever the rest of the key is
 */
static bool
gp_slice_segment_fn_checker(Oid func_id, void *context)
{
	return func_id == *(Oid *) context;
}

static bool
gp_slice_segment_key(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (check_functions_in_node(node, gp_slice_segment_fn_checker, context))
		return true;
	return expression_tree_walker(node, gp_slice_segment_key, context);
}

static bool
gp_slice_segment_keys(Query *parse)
{
	Oid			fn;
	ListCell   *lc;

	if (parse->groupClause == NIL)
		return false;
	fn = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
											  CStringGetDatum("gp.segment_id()")));
	foreach(lc, parse->groupClause)
	{
		TargetEntry *tle = get_sortgroupclause_tle(lfirst_node(SortGroupClause, lc),
												   parse->targetList);

		if (tle != NULL && gp_slice_segment_key((Node *) tle->expr, &fn))
			return true;
	}
	return false;
}

/*
 * The time functions of the query (current_date, current_timestamp and the
 * rest of their family) are the constants of the transaction by the SQL
 * standard: fold them to their values on the coordinator, so the SQL of
 * the segments carries a literal, and every server of the cluster answers
 * the same instant of the transaction.  A statement of a PREPARE takes the
 * value of the transaction its plan was built in
 */
static Node *
gp_time_function_fold(Node *node, void *context)
{
	if (node == NULL)
		return NULL;
	if (IsA(node, SQLValueFunction))
	{
		SQLValueFunction *svf = (SQLValueFunction *) node;
		Oid			type;
		int16		len;
		bool		byval;
		Datum		value;

		switch (svf->op)
		{
			case SVFOP_CURRENT_DATE:
				type = DATEOID;
				value = DateADTGetDatum(GetSQLCurrentDate());
				break;
			case SVFOP_CURRENT_TIME:
			case SVFOP_CURRENT_TIME_N:
				type = TIMETZOID;
				value = PointerGetDatum(GetSQLCurrentTime(svf->typmod));
				break;
			case SVFOP_CURRENT_TIMESTAMP:
			case SVFOP_CURRENT_TIMESTAMP_N:
				type = TIMESTAMPTZOID;
				value = TimestampTzGetDatum(GetSQLCurrentTimestamp(svf->typmod));
				break;
			case SVFOP_LOCALTIME:
			case SVFOP_LOCALTIME_N:
				type = TIMEOID;
				value = Int64GetDatum(GetSQLLocalTime(svf->typmod));
				break;
			case SVFOP_LOCALTIMESTAMP:
			case SVFOP_LOCALTIMESTAMP_N:
				type = TIMESTAMPOID;
				value = TimestampGetDatum(GetSQLLocalTimestamp(svf->typmod));
				break;
			default:
				return node;
		}
		get_typlenbyval(type, &len, &byval);
		return (Node *) makeConst(type, svf->typmod, InvalidOid, len, value,
								  false, byval);
	}

	/*
	 * expression_tree_mutator does not descend into the queries of sublinks
	 * and subqueries: fold them here, on the spot
	 */
	if (IsA(node, SubLink))
		((SubLink *) node)->subselect =
			gp_time_function_fold(((SubLink *) node)->subselect, context);
	if (IsA(node, Query))
	{
		gp_fold_time_functions((Query *) node);
		return node;
	}
	return expression_tree_mutator(node, gp_time_function_fold, context);
}

/*
 * Fold the time functions of the query on the coordinator, before the plan
 * and the SQL of the segments are built
 */
void
gp_fold_time_functions(Query *parse)
{
	ListCell   *lc;

	if (!IsUnderPostmaster || gp_role != GP_ROLE_COORDINATOR)
		return;
	parse->targetList = (List *) gp_time_function_fold((Node *) parse->targetList,
													   NULL);
	parse->havingQual = gp_time_function_fold(parse->havingQual, NULL);
	parse->limitCount = gp_time_function_fold(parse->limitCount, NULL);
	parse->limitOffset = gp_time_function_fold(parse->limitOffset, NULL);
	if (parse->jointree != NULL)
		parse->jointree->quals = gp_time_function_fold(parse->jointree->quals,
													   NULL);
	foreach(lc, parse->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL)
			gp_fold_time_functions(rte->subquery);
	}
	foreach(lc, parse->cteList)
	{
		CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);

		if (!cte->cterecursive && IsA(cte->ctequery, Query))
			gp_fold_time_functions((Query *) cte->ctequery);
	}
}

/*
 * A copy of the query for the SQL of the segments: its time functions are
 * the constants of the transaction of the coordinator, for every server
 * answers the same instant.  The query of the coordinator keeps its
 * functions as they are: the plan prints them the way the query wrote
 * them, and the planner prunes with them the way it prunes without us
 */
Query *
gp_slice_time_copy(Query *parse)
{
	Query	   *copy = copyObject(parse);

	gp_fold_time_functions(copy);
	return copy;
}

/*
 * Answer an aggregate query in two steps, when the whole of it cannot run
 * on the segments: the segments aggregate their own rows — grouped by the
 * grouping of the query, or all rows together when there is none — and the
 * coordinator finishes the aggregate over the columns of every segment.
 * The final aggregate is the same aggregate again, which only min, max and
 * sum of a closing type answer truly; the grouping columns go to the
 * segments as columns of their own, and HAVING stays on the coordinator,
 * for a group may pass it only as a whole.
 *
 * The plan is the aggregate with its gather replaced by the slice: the
 * target list and the qual of the aggregate are rebuilt over the columns
 * of the answer, and the grouping columns are renumbered to them.
 */
void
gp_slice_partial_plan(Query *parse, PlannedStmt *stmt)
{
	Plan	   *plan = stmt->planTree;
	RangeTblEntry *rte_base;
	GpPolicy	policy;
	GpPartialState state;
	RangeTblRef *ref;
	ListCell   *lc;
	Plan	   *parent = NULL;
	bool		sort_above = false;
	bool		hashable = true;
	Agg		   *agg;
	Plan	   *below;
	Query	   *remote;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		!parse->hasAggs)
		return;
	if (parse->hasWindowFuncs || parse->hasSubLinks ||
		parse->setOperations != NULL || parse->cteList != NIL ||
		parse->groupingSets != NIL || parse->rowMarks != NIL ||
		parse->distinctClause != NIL)
		return;

	/* One hashed table, whose rows are spread over the segments */
	if (!IsA(parse->jointree, FromExpr) ||
		list_length(parse->jointree->fromlist) != 1 ||
		!IsA(linitial(parse->jointree->fromlist), RangeTblRef))
		return;
	ref = linitial_node(RangeTblRef, parse->jointree->fromlist);
	rte_base = rt_fetch(ref->rtindex, parse->rtable);
	if (rte_base->rtekind != RTE_RELATION ||
		!gp_policy_get(rte_base->relid, &policy) || policy.replicated ||
		policy.nbuckets <= 0 ||
		gp_policy_has_coordinator(&policy))
		return;

	/*
	 * The grouping columns lead the answer of the segments.  The whole
	 * state zeroes first: a field the list below forgets would read the
	 * stack, and below_seen and allow_distinct are not on the list
	 */
	memset(&state, 0, sizeof(state));
	state.allow_avg = true;
	state.ok = true;
	foreach(lc, parse->groupClause)
	{
		SortGroupClause *sc = lfirst_node(SortGroupClause, lc);
		TargetEntry *tle = get_sortgroupclause_tle(sc, parse->targetList);
		GpPartialKey *key = palloc0(sizeof(GpPartialKey));

		key->expr = tle->expr;
		state.npos++;
		key->pos = state.npos;
		key->ressortgroupref = tle->ressortgroupref;
		state.keys = lappend(state.keys, key);
	}

	/* The aggregates must be answerable by the segments */
	gp_partial_walker((Node *) parse->targetList, &state);
	if (state.ok)
		gp_partial_walker((Node *) parse->havingQual, &state);
	if (state.ok && gp_partial_mutable_parts(parse, &state))
		state.ok = false;
	if (state.ok && parse->jointree->quals != NULL &&
		gp_slice_extern_param_walker(parse->jointree->quals, NULL))
		state.ok = false;
	if (!state.ok || (state.aggs == NIL && state.avgs == NIL))
	return;

	/* Find the aggregate of the plan, below the sort and the limit of it */
	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit) ||
							IsA(plan, Result)))
	{
		if (IsA(plan, Sort))
			sort_above = true;
		parent = plan;
		plan = plan->lefttree;
	}
	if (plan == NULL || !IsA(plan, Agg))
		return;
	agg = (Agg *) plan;

	/*
	 * A sorted aggregate (answering the ORDER BY of the query by its own
	 * grouping) sorts its input before the gather.  A group of it may live
	 * on several segments, whose partials arrive apart, and the combine
	 * merge of such an aggregate joins neighbors, not the whole group.
	 * Only a grouping that keeps every group on one segment can take the
	 * shape: the grouping by the segment itself does, for the partials of
	 * its groups arrive together
	 */
	below = agg->plan.lefttree;
	if (gp_slice_segment_keys(parse))
	{
		while (below != NULL && (IsA(below, Sort) ||
								 IsA(below, IncrementalSort)))
			below = below->lefttree;
	}
	if (below == NULL || !gp_is_gather(below))
		return;
	if (agg->numCols != list_length(parse->groupClause))
		return;

	/*
	 * The query of the segments: the grouping columns and the aggregates
	 * as its target list, with HAVING left out, for it sees whole groups
	 * only on the coordinator
	 */
	remote = copyObject(parse);
	/* The planner leaves a list of implicit-AND conditions in the jointree */
	if (remote->jointree->quals != NULL &&
		IsA(remote->jointree->quals, List))
		remote->jointree->quals =
			(Node *) makeBoolExpr(AND_EXPR, (List *) remote->jointree->quals, -1);
	remote->targetList = NIL;
	foreach(lc, state.keys)
	{
		GpPartialKey *key = lfirst(lc);
		TargetEntry *tle = makeTargetEntry(copyObject(key->expr),
										   key->pos, NULL, false);

		tle->ressortgroupref = key->ressortgroupref;
		remote->targetList = lappend(remote->targetList, tle);
	}
	foreach(lc, state.aggs)
	{
		GpPartialAgg *partial = lfirst(lc);
		TargetEntry *tle = makeTargetEntry((Expr *) copyObject(partial->aggref),
										   partial->pos, NULL, false);

		remote->targetList = lappend(remote->targetList, tle);
	}
	foreach(lc, state.avgs)
	{
		GpPartialAvg *pa = lfirst(lc);

		remote->targetList = lappend(remote->targetList,
									 makeTargetEntry((Expr *) copyObject(pa->sum),
													 pa->pos_sum, NULL, false));
		remote->targetList = lappend(remote->targetList,
									 makeTargetEntry((Expr *) copyObject(pa->count),
													 pa->pos_count, NULL, false));
	}
	remote->havingQual = NULL;
	remote->sortClause = NIL;
	remote->limitCount = NULL;
	remote->limitOffset = NULL;

	/* The columns of the answer stand in the order of their numbers */
	list_sort(remote->targetList, gp_slice_targetentry_resno_cmp);

	{
		ListCell   *l1;
		int			i = 0;
		bool		unresolved = false;

		foreach(l1, remote->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, l1);
			ListCell   *l2;
			int			j = 0;

			i++;
			if (rte->rtekind != RTE_SUBQUERY || rte->subquery != NULL)
				continue;
			foreach(l2, remote->rtable)
			{
				RangeTblEntry *rte2 = lfirst_node(RangeTblEntry, l2);
				bool		same = true;
				ListCell   *n1;
				ListCell   *n2;
				j++;
				if (j == i || rte2->rtekind != RTE_RELATION ||
					list_length(rte2->eref->colnames) !=
					list_length(rte->eref->colnames))
					continue;
				forboth(n1, rte2->eref->colnames, n2, rte->eref->colnames)
				{
					if (strcmp(strVal(lfirst(n1)), strVal(lfirst(n2))) != 0)
					{
						same = false;
						break;
					}
				}
				if (!same)
					continue;
				rte->rtekind = RTE_RELATION;
				rte->relid = rte2->relid;
				rte->relkind = rte2->relkind;
				rte->rellockmode = rte2->rellockmode;
				break;
			}
			if (rte->rtekind == RTE_SUBQUERY)
				unresolved = true;
		}
		if (unresolved)
			return;
	}

	{
		int			only = 0;

		/* A table pinned to one segment answers there alone */
		if (policy.nbuckets > 0)
		{
			bool		uniform = true;

			for (int i = 1; i < policy.nbuckets; i++)
				if (policy.map[i] != policy.map[0])
				{
					uniform = false;
					break;
			}
			if (uniform)
				only = policy.map[0];
		}
		if (!gp_slice_partial_finish(agg, &state, remote, false,
									 parse->targetList,
									 (List *) parse->havingQual, only))
			return;

		/*
		 * Partial groups of one key arrive from different segments in the
		 * order of their answers: a hash aggregate takes them in any
		 * order, a sorted one joins neighbors only.  The grouping by the
		 * segment keeps every group on one segment, whose partials arrive
		 * together.  The keys of a hashed type take the hash aggregate;
		 * the rest keep the sorted one of the planner
		 */
		foreach(lc, state.keys)
		{
			GpPartialKey *key = lfirst(lc);

			if (!gp_slice_hashable(exprType((Node *) key->expr)))
			{
				hashable = false;
				break;
			}
		}
		if (hashable)
			agg->aggstrategy = AGG_HASHED;
		if (parse->sortClause != NIL && !sort_above)
		{
			Sort	   *sort = make_sort_from_sortclauses(parse->sortClause,
														  &agg->plan);

			gp_slice_sort_target(parse, sort);

			if (parent == NULL)
				stmt->planTree = &sort->plan;
			else
				parent->lefttree = &sort->plan;
		}
	}
}

/*
 * A sublink of the query is an aggregate over one hashed table that the
 * segments answer with partial columns: a copy of its query is collected
 * for the SQL of the segments, keyed by the relid of that table.  Sublinks
 * of other kinds are skipped: the planner answers them itself
 */
typedef struct GpInitplanCand
{
	Oid			relid;			/* the hashed table the sublink aggregates over */
	int			mark;			/* the number its gp.initplan_mark carries */
	Aggref	   *aggref;			/* its aggregate, for pairing with the plan */
	Query	   *query;			/* copy of the subselect for the segments */
	bool		taken;			/* an init plan already pairs with it */
	Var		   *gkey;			/* its grouping column, when the subselect groups */
} GpInitplanCand;

/*
 * The marker of a candidate in the plan of its subquery: the rewrite
 * finds the candidate of an init plan by the number of the marker in
 * the scan of the subplan.  A marker the rewrite left behind answers
 * true, and the row keeps its place
 */
PG_FUNCTION_INFO_V1(gp_initplan_mark);

Datum
gp_initplan_mark(PG_FUNCTION_ARGS)
{
	PG_RETURN_BOOL(true);
}

/* The number of the candidate whose marker the tree of the plan carries */
static int
gp_slice_initplan_mark_of(Node *node, Oid mark_oid)
{
	if (node == NULL)
		return -1;
	if (IsA(node, FuncExpr))
	{
		FuncExpr   *func = (FuncExpr *) node;

		if (func->funcid == mark_oid && list_length(func->args) == 2 &&
			IsA(lsecond(func->args), Const) &&
			!((Const *) lsecond(func->args))->constisnull)
			return DatumGetInt32(((Const *) lsecond(func->args))->constvalue);
	}
	if (IsA(node, List))
	{
		ListCell   *lc;

		foreach(lc, (List *) node)
		{
			int			mark = gp_slice_initplan_mark_of(lfirst(lc), mark_oid);

			if (mark >= 0)
				return mark;
		}
		return -1;
	}
	if (IsA(node, BoolExpr))
		return gp_slice_initplan_mark_of((Node *) ((BoolExpr *) node)->args,
										 mark_oid);
	return -1;
}

/* The number of the candidate whose marker the plan of a subquery carries */
static int
gp_slice_initplan_mark_plan(Plan *plan, Oid mark_oid)
{
	int			mark;

	if (plan == NULL)
		return -1;
	mark = gp_slice_initplan_mark_of((Node *) plan->targetlist, mark_oid);
	if (mark < 0)
		mark = gp_slice_initplan_mark_of((Node *) plan->qual, mark_oid);
	if (mark < 0)
		mark = gp_slice_initplan_mark_plan(plan->lefttree, mark_oid);
	if (mark < 0)
		mark = gp_slice_initplan_mark_plan(plan->righttree, mark_oid);
	if (mark < 0 && IsA(plan, SubqueryScan))
		mark = gp_slice_initplan_mark_plan(((SubqueryScan *) plan)->subplan,
										   mark_oid);
	return mark;
}

/*
 * The one gather of the tree of a planned subquery, when every other
 * scan of the tree reads a replicated table: the join of the fact of a
 * candidate with the copies every segment holds answers on the segment
 * the way the fact alone does
 */
static Plan *
gp_slice_initplan_gather(Plan *node, PlannedStmt *stmt)
{
	Plan	   *left;
	Plan	   *right;

	if (node == NULL)
		return NULL;
	if (gp_is_gather(node))
		return node;
	if (IsA(node, SeqScan) || IsA(node, IndexScan) || IsA(node, IndexOnlyScan) ||
		IsA(node, BitmapHeapScan) || IsA(node, SampleScan) ||
		IsA(node, TidScan) || IsA(node, TidRangeScan))
	{
		Scan	   *scan = (Scan *) node;
		RangeTblEntry *rte;
		GpPolicy	policy;

		if (scan->scanrelid <= 0 ||
			scan->scanrelid > list_length(stmt->rtable))
			return (Plan *) node;	/* a scan of no table answers for none */
		rte = rt_fetch(scan->scanrelid, stmt->rtable);
		if (rte->rtekind == RTE_RELATION && rte->relid != 0 &&
			gp_policy_get(rte->relid, &policy) && policy.replicated)
			return NULL;			/* a copy every segment holds */
		return (Plan *) node;		/* a foreign leaf answers for none */
	}
	if (node->lefttree == NULL && node->righttree == NULL)
		return NULL;
	left = gp_slice_initplan_gather(node->lefttree, stmt);
	if (left != NULL && !gp_is_gather(left))
		return left;
	right = gp_slice_initplan_gather(node->righttree, stmt);
	if (right != NULL && !gp_is_gather(right))
		return right;
	if (left != NULL && right != NULL)
		return (Plan *) node;		/* two gathers answer for none */
	return left != NULL ? left : right;
}

/*
 * The context of the walk: the tree walkers hand it over by pointer, so
 * the candidates collected in the depth of the tree are not lost
 */
typedef struct GpInitplanContext
{
	List	   *cands;			/* the candidates collected so far */
} GpInitplanContext;

/* Whether the subselect reads a column of a query above it */
static bool
gp_slice_initplan_outer_vars(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Var))
		return ((Var *) node)->varlevelsup != 0;
	if (IsA(node, Query))
		return query_tree_walker((Query *) node, gp_slice_initplan_outer_vars,
								 context, 0);
	return expression_tree_walker(node, gp_slice_initplan_outer_vars, context);
}

static bool
gp_slice_initplan_query_walker(Node *node, void *context)
{
	GpInitplanContext *ctx = (GpInitplanContext *) context;
	ListCell   *lc;

	if (node == NULL)
		return false;
	if (IsA(node, SubLink))
	{
		SubLink   *sub = (SubLink *) node;
		RangeTblRef *ref;
		RangeTblEntry *rte;
		TargetEntry *tle;
		GpInitplanCand *cand;
		GpPolicy	policy;
		Query	   *sq;

		if (sub->subLinkType != EXPR_SUBLINK || !IsA(sub->subselect, Query))
			return false;
		sq = (Query *) sub->subselect;

		/*
		 * The candidate is one aggregate over one hashed table, joined
		 * with tables of which every segment holds a copy: the segments
		 * answer a partial column pair of it.  The subselect may group by
		 * one column of the hashed table: the partial columns of a group
		 * combine into the group of the whole, and the scalar of the
		 * sublink reads the same rows it read before
		 */
		if (sq->commandType != CMD_SELECT || sq->hasWindowFuncs ||
			sq->hasSubLinks || sq->setOperations != NULL ||
			sq->cteList != NIL || sq->groupingSets != NIL ||
			sq->havingQual != NULL ||
			sq->rowMarks != NIL || sq->distinctClause != NIL ||
			sq->limitCount != NULL || sq->limitOffset != NULL)
			return false;
		if (!IsA(sq->jointree, FromExpr) ||
			((FromExpr *) sq->jointree)->fromlist == NIL)
			return false;
		rte = NULL;
		ref = NULL;
		foreach(lc, ((FromExpr *) sq->jointree)->fromlist)
		{
			RangeTblEntry *other;

			if (!IsA(lfirst(lc), RangeTblRef))
				return false;
			other = rt_fetch(((RangeTblRef *) lfirst(lc))->rtindex,
							 sq->rtable);

			/*
			 * A replicated table is answered whole by one segment
			 * already: the join of the hashed table with such copies
			 * runs on the segment as it stands.  Of the hashed tables
			 * the candidate keeps the one
			 */
			if (other->rtekind != RTE_RELATION || other->relid == 0 ||
				!gp_policy_get(other->relid, &policy))
				return false;
			if (policy.replicated)
				continue;
			if (rte != NULL)
				return false;
			rte = other;
			ref = (RangeTblRef *) lfirst(lc);
		}
		if (rte == NULL)
			return false;
		tle = NULL;
		foreach(lc, sq->targetList)
		{
			TargetEntry *other = lfirst_node(TargetEntry, lc);

			if (other->resjunk)
				continue;
			if (tle != NULL)
				return false;
			tle = other;
		}
		if (tle == NULL || !IsA(tle->expr, Aggref) ||
			!gp_partial_splittable((Aggref *) tle->expr))
			return false;
		if (gp_slice_initplan_outer_vars((Node *) sq, NULL))
			return false;
		cand = palloc0(sizeof(GpInitplanCand));
		cand->relid = rte->relid;
		cand->aggref = (Aggref *) tle->expr;
		cand->query = copyObject(sq);
		cand->mark = list_length(ctx->cands);

		/*
		 * The grouping rides one column of the hashed table, and the
		 * column stands alone: the groups of the segments combine into
		 * the groups of the whole.  The column the query hides from its
		 * answer rides a junk entry of its own
		 */
		if (sq->groupClause != NIL)
		{
			SortGroupClause *gsc = linitial_node(SortGroupClause,
												 sq->groupClause);
			TargetEntry *gtle = get_sortgroupclause_tle(gsc,
														sq->targetList);
			Var		   *gvar;

			if (list_length(sq->groupClause) != 1 || gtle == NULL ||
				!IsA(gtle->expr, Var) || !gtle->resjunk)
				return false;

			/*
			 * The grouping of the query moves into a grouping rangetable
			 * entry: the column of the grouping reads the entry's own
			 * expressions, and the column of the table stands in them
			 */
			gvar = (Var *) gtle->expr;
			if (gvar->varno > 0 && gvar->varno <= list_length(sq->rtable) &&
				rt_fetch(gvar->varno, sq->rtable)->rtekind == RTE_GROUP)
			{
				RangeTblEntry *group = rt_fetch(gvar->varno, sq->rtable);

				if (gvar->varattno < 1 ||
					gvar->varattno > list_length(group->groupexprs))
					return false;
				gvar = (Var *) list_nth(group->groupexprs,
										gvar->varattno - 1);
			}
			if (!IsA(gvar, Var) || gvar->varno != ref->rtindex)
				return false;
			cand->gkey = (Var *) copyObject(gvar);
		}
		ctx->cands = lappend(ctx->cands, cand);

		/*
		 * The marker of the candidate rides a condition of the subquery:
		 * the planned subquery keeps it in a scan, and the rewrite pairs
		 * the init plan with the candidate by the number of the marker.
		 * The copy for the segments is taken before, and a marker the
		 * rewrite leaves behind answers true
		 */
		{
			GpPolicy	fact;
			Relation	rel;
			TupleDesc	tupdesc;
			AttrNumber	attno;
			Form_pg_attribute att;
			Var		   *var;
			FuncExpr   *mark;
			Const	   *num;
			Node	   *quals;

			if (!gp_policy_get(rte->relid, &fact) || fact.nkeys < 1)
				return false;
			attno = fact.keys[0];
			rel = table_open(rte->relid, AccessShareLock);
			tupdesc = RelationGetDescr(rel);
			if (attno < 1 || attno > tupdesc->natts)
			{
				table_close(rel, AccessShareLock);
				return false;
			}
			att = TupleDescAttr(tupdesc, attno - 1);
			var = makeVar(ref->rtindex, attno, att->atttypid,
						  att->atttypmod, att->attcollation, 0);
			table_close(rel, AccessShareLock);

			num = makeConst(INT4OID, -1, InvalidOid, 4,
							Int32GetDatum(cand->mark), false, true);
			mark = makeNode(FuncExpr);
			mark->funcid = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
										CStringGetDatum("gp.initplan_mark(anyelement,integer)")));
			mark->funcresulttype = BOOLOID;
			mark->funcretset = false;
			mark->funcvariadic = false;
			mark->funcformat = COERCE_EXPLICIT_CALL;
			mark->funccollid = InvalidOid;
			mark->inputcollid = DEFAULT_COLLATION_OID;
			mark->args = list_make2(var, num);

			quals = sq->jointree->quals;
			if (quals != NULL && IsA(quals, List))
				quals = (Node *) make_ands_explicit((List *) quals);
			if (quals == NULL)
				sq->jointree->quals = (Node *) mark;
			else
			{
				BoolExpr   *and = makeNode(BoolExpr);

				and->boolop = AND_EXPR;
				and->args = list_make2(quals, mark);
				and->location = -1;
				sq->jointree->quals = (Node *) and;
			}
		}

		/* The walk goes on: a query holds a candidate of every sublink */
		return false;
	}
	if (IsA(node, Query))
	{
		Query	   *q = (Query *) node;
		ListCell   *rt;

		/*
		 * The sublinks live in the derived subqueries of the range table:
		 * query_tree_walker does not descend there by itself.  The return
		 * of the descent says nothing: a sublink that does not become a
		 * candidate only stays with the planner
		 */
		foreach(rt, q->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, rt);

			if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL)
				gp_slice_initplan_query_walker((Node *) rte->subquery,
											   context);
		}
		return query_tree_walker((Query *) node,
								 gp_slice_initplan_query_walker, context, 0);
	}
	return expression_tree_walker(node, gp_slice_initplan_query_walker,
								  context);
}

/* Collect the pushable aggregate sublinks of the query */
List *
gp_slice_initplan_query(Query *parse)
{
	GpInitplanContext ctx;

	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		parse->hasWindowFuncs || parse->setOperations != NULL ||
		parse->groupingSets != NIL || parse->rowMarks != NIL)
	{
		return NIL;
	}

	ctx.cands = NIL;
	gp_slice_initplan_query_walker((Node *) parse, &ctx);
	return ctx.cands;
}

/*
 * An init plan paired with its candidate: the subplan aggregate of the
 * init plan is rewritten over the slice of the candidate
 */
typedef struct GpInitplanPair
{
	Agg		   *agg;			/* the subplan aggregate of the init plan */
	GpInitplanCand *cand;		/* the candidate over the same table */
	int			global;			/* the number of the table in the statement's rtable */
	Index		gref;			/* the mark of the grouping column in the old input, or 0 */
} GpInitplanPair;

/* Every plan node with init plans: the tree, both branches, the subqueries */
static void
gp_slice_initplan_plans(Plan *plan, List **plans)
{
	if (plan == NULL)
		return;
	if (plan->initPlan != NIL)
		*plans = lappend(*plans, plan);
	gp_slice_initplan_plans(plan->lefttree, plans);
	gp_slice_initplan_plans(plan->righttree, plans);
	if (IsA(plan, SubqueryScan))
		gp_slice_initplan_plans(((SubqueryScan *) plan)->subplan, plans);
}

/*
 * The aggregate of the init plan pairs with the candidate: the same
 * aggregate over the same column of the table.  The aggregate of the plan
 * reads the gather alone: its argument is a column of the table the gather
 * scans.  A grouping or a HAVING leaves the init plan with the planner
 */
static bool
gp_slice_initplan_pairs(GpInitplanCand *cand, Agg *agg, Plan *below,
						Index *gref_p)
{
	TargetEntry *tle;
	TargetEntry *parg;
	TargetEntry *carg;
	Aggref	   *aggref;
	Var		   *arg;
	Var		   *cexpr;

	if ((agg->numCols != 0 && agg->numCols != 1) ||
		agg->plan.qual != NIL)
		return false;

	/*
	 * The aggregate of the answer stands alone: the other entries of a
	 * grouped init plan read the grouping column of the input, whose
	 * place the plan named in grpColIdx
	 */
	{
		int			nagg = 0;
		ListCell   *lcx;

		foreach(lcx, agg->plan.targetlist)
		{
			TargetEntry *tx = lfirst_node(TargetEntry, lcx);

			if (tx->resjunk)
				continue;
			if (IsA(tx->expr, Aggref))
			{
				if (++nagg > 1)
					return false;
				continue;
			}
			if (!(IsA(tx->expr, Var) &&
				  ((Var *) tx->expr)->varno == OUTER_VAR &&
				  agg->numCols == 1 &&
				  ((Var *) tx->expr)->varattno == agg->grpColIdx[0]))
				return false;
		}
		if (nagg != 1)
			return false;
	}
	if (agg->numCols == 1 && cand->gkey == NULL)
	{
		return false;
	}
	tle = linitial_node(TargetEntry, agg->plan.targetlist);
	if (!IsA(tle->expr, Aggref))
	{
		return false;
	}
	aggref = (Aggref *) tle->expr;
	if (aggref->aggfnoid != cand->aggref->aggfnoid ||
		list_length(aggref->args) != list_length(cand->aggref->args) ||
		list_length(aggref->args) > 1)
		return false;
	if (aggref->args == NIL)
		return true;			/* a count of the rows names no column */
	parg = linitial_node(TargetEntry, aggref->args);
	carg = linitial_node(TargetEntry, cand->aggref->args);
	if (!IsA(parg->expr, Var) || !IsA(carg->expr, Var))
		return false;
	arg = (Var *) parg->expr;

	/*
	 * The aggregate reads the output of the gather, and its variable names
	 * a column of that output: resolve it down to a column of the scan
	 */
	while (arg->varno == OUTER_VAR || arg->varno == INNER_VAR)
	{
		TargetEntry *itl;

		if (arg->varattno <= 0 || arg->varattno > list_length(below->targetlist))
			return false;
		itl = list_nth(below->targetlist, arg->varattno - 1);
		if (!IsA(itl->expr, Var))
			return false;
		arg = (Var *) itl->expr;
	}

	/*
	 * The variable of the plan names the scanned table by the number in
	 * the rtable of the whole statement, and the variable of the query
	 * names it by the number in the rtable of the subselect, so only the
	 * column and the type are compared
	 */
	cexpr = (Var *) carg->expr;
	if (arg->varno != ((Scan *) below)->scanrelid ||
		arg->varattno != cexpr->varattno ||
		arg->vartype != cexpr->vartype)
	{
		return false;
	}

	/*
	 * The grouping column of the plan names the column of the gather the
	 * candidate groups by, and the mark of the grouping rides the entry
	 * of the gather for the group match of the combine
	 */
	if (agg->numCols == 1)
	{
		Var		   *garg = (Var *) ((TargetEntry *) list_nth(below->targetlist,
											agg->grpColIdx[0] - 1))->expr;

		while (IsA(garg, Var) && (garg->varno == OUTER_VAR ||
								  garg->varno == INNER_VAR))
		{
			TargetEntry *itl;

			if (garg->varattno <= 0 ||
				garg->varattno > list_length(below->targetlist))
				return false;
			itl = list_nth(below->targetlist, garg->varattno - 1);
			if (!IsA(itl->expr, Var))
				return false;
			garg = (Var *) itl->expr;
		}
		if (!IsA(garg, Var) || cand->gkey == NULL ||
			garg->varattno != cand->gkey->varattno ||
			garg->vartype != cand->gkey->vartype)
		{
			return false;
		}
		*gref_p = ((TargetEntry *) list_nth(below->targetlist,
											agg->grpColIdx[0] - 1))->ressortgroupref;
	}
	else
		*gref_p = 0;
	return true;
}

/*
 * Rewrite the init plans of the query: an init plan that aggregates over
 * the gather of the table named by a collected candidate is answered by
 * the segments with partial columns, and the final aggregate of the init
 * plan reads the columns of their answer.  Every init plan must find its
 * own candidate: one left without a candidate, or paired with an aggregate
 * of another shape, leaves the whole query with the coordinator
 */
/*
 * The vars of the slice rename themselves to the numbers of the statement
 * the init plan hangs on
 */
typedef struct GpInitplanRename
{
	Oid			relid;			/* the table the vars of the slice name */
	int			global;			/* its number in the statement's rtable */
	List	   *rtable;			/* the rtable of the candidate */
} GpInitplanRename;

static bool
gp_slice_initplan_rename_walker(Node *node, GpInitplanRename *ctx)
{
	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;
		RangeTblEntry *rte;

		if (var->varlevelsup != 0 || var->varattno <= 0 ||
			var->varno > list_length(ctx->rtable))
			return true;
		rte = rt_fetch(var->varno, ctx->rtable);
		if (rte->rtekind != RTE_RELATION || rte->relid != ctx->relid)
			return true;
		var->varno = ctx->global;
		return false;
	}
	return expression_tree_walker(node, gp_slice_initplan_rename_walker, ctx);
}

bool
gp_slice_initplan_plan(List *candidates, PlannedStmt *stmt)
{
	List	   *plans = NIL;
	List	   *pairs = NIL;
	ListCell   *lc;
	ListCell   *lc2;
	Oid			mark_oid;

	if (stmt->planTree == NULL)
		return false;
	mark_oid = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
									CStringGetDatum("gp.initplan_mark(anyelement,integer)")));
	gp_slice_initplan_plans(stmt->planTree, &plans);

	/*
	 * The first pass pairs every init plan with an unused candidate: two
	 * init plans over one table would both take the one candidate, and the
	 * second has no answer of its own
	 */
	foreach(lc, plans)
	{
		Plan	   *node = lfirst(lc);

		foreach(lc2, node->initPlan)
		{
			SubPlan    *ip = castNode(SubPlan, lfirst(lc2));
			Plan	   *sub;
			Agg		   *agg;
			Plan	   *below;
			RangeTblEntry *rte;
			GpInitplanCand *cand;
			GpInitplanPair *pair;
			int			mark;
			Index		gref = 0;

			if (!ip->isInitPlan || ip->plan_id <= 0 ||
				ip->plan_id > list_length(stmt->subplans))
				return false;
			sub = list_nth(stmt->subplans, ip->plan_id - 1);
			if (!IsA(sub, Agg))
				return false;
			agg = (Agg *) sub;

			/*
			 * The marker of the candidate rides a scan of the subplan,
			 * and the number of the marker names the candidate: the
			 * sublinks over the one table pair each with its own
			 */
			mark = gp_slice_initplan_mark_plan(sub, mark_oid);
			if (mark < 0 || mark >= list_length(candidates))
				return false;
			cand = (GpInitplanCand *) list_nth(candidates, mark);
			if (cand->taken)
				return false;

			/*
			 * The aggregate of the plan reads the gather of the one
			 * hashed table of the candidate, joined with the copies of
			 * the replicated tables the segments hold
			 */
			below = gp_slice_initplan_gather(agg->plan.lefttree, stmt);
			if (below == NULL || !gp_is_gather(below))
				return false;
			if (((Scan *) below)->scanrelid <= 0 ||
				((Scan *) below)->scanrelid > list_length(stmt->rtable))
				return false;
			rte = rt_fetch(((Scan *) below)->scanrelid, stmt->rtable);
			if (rte->rtekind != RTE_RELATION || rte->relid != cand->relid)
				return false;
			if (!gp_slice_initplan_pairs(cand, agg, below, &gref))
				return false;
			cand->taken = true;
			pair = palloc(sizeof(GpInitplanPair));
			pair->agg = agg;
			pair->cand = cand;
			pair->global = ((Scan *) below)->scanrelid;
			pair->gref = gref;
			pairs = lappend(pairs, pair);
		}
	}

	/*
	 * The second pass rewrites every paired init plan in place: the subplan
	 * aggregate stays in the subplans list, its input becomes the slice of
	 * the partial columns, and its target list reads them
	 */
	foreach(lc, pairs)
	{
		GpInitplanPair *pair = lfirst(lc);
		Agg		   *agg = pair->agg;
		GpInitplanCand *cand = pair->cand;
		GpPartialState state;
		Query	   *remote;
		Expr	   *final;
		TargetEntry *ptle;
		TargetEntry *out;
		ListCell   *lc4;

		memset(&state, 0, sizeof(state));
		state.allow_avg = true;
		state.ok = true;

		remote = copyObject(cand->query);

		/*
		 * The grouping column of the candidate rides the first place of
		 * the answer: the combine of the init plan groups the partial
		 * columns by it, and the groups of the segments combine into the
		 * groups of the whole
		 */
		if (agg->numCols == 1)
			state.npos = 1;
		gp_partial_walker((Node *) remote->targetList, &state);
		if (!state.ok || (state.avgs == NIL && state.aggs == NIL))
			return false;

		/*
		 * The final target of the aggregate is the aggregate of the copy:
		 * the finish matches the target entries against the aggregates of
		 * the copy, and the planner has rewritten the original in place
		 * since the collection
		 */
		if (state.avgs != NIL)
			final = (Expr *) ((GpPartialAvg *) lfirst(list_head(state.avgs)))->aggref;
		else
			final = (Expr *) ((GpPartialAgg *) lfirst(list_head(state.aggs)))->aggref;
		remote->targetList = NIL;
		foreach(lc4, state.aggs)
		{
			GpPartialAgg *partial = lfirst(lc4);

			remote->targetList = lappend(remote->targetList,
										 makeTargetEntry((Expr *) copyObject(partial->aggref),
														 partial->pos, NULL,
														 false));
		}
		foreach(lc4, state.avgs)
		{
			GpPartialAvg *pa = lfirst(lc4);

			remote->targetList = lappend(remote->targetList,
										 makeTargetEntry((Expr *) copyObject(pa->sum),
														 pa->pos_sum, NULL, false));
			remote->targetList = lappend(remote->targetList,
										 makeTargetEntry((Expr *) copyObject(pa->count),
														 pa->pos_count, NULL, false));
		}

		if (agg->numCols == 1)
		{
			GpPartialKey *key = palloc0(sizeof(GpPartialKey));
			TargetEntry *gout;
			SortGroupClause *gsc = linitial_node(SortGroupClause,
												 remote->groupClause);

			key->expr = (Expr *) copyObject(cand->gkey);
			key->pos = 1;
			key->ressortgroupref = pair->gref;
			state.keys = lappend(state.keys, key);
			gout = makeTargetEntry((Expr *) copyObject(cand->gkey),
								   1, NULL, false);

			/*
			 * The column of the grouping carries the mark of the grouping
			 * of the query, whose entry the columns of the answer left
			 * behind: the condition of the grouping of the segments
			 * deparses against it
			 */
			gout->ressortgroupref = gsc->tleSortGroupRef;
			remote->targetList = lappend(remote->targetList, gout);
		}
		else
		{
			/*
			 * The planner dropped the grouping whose column the condition
			 * of the query holds at a constant: the groups of the answer
			 * stand whole on the segments anyway, and the grouping of the
			 * segments goes with it
			 */
			remote->groupClause = NIL;
			remote->hasGroupRTE = false;
		}

		/* The columns of the answer stand in the order of their numbers */
		list_sort(remote->targetList, gp_slice_targetentry_resno_cmp);

		/*
		 * The final target of the aggregate is the aggregate of the
		 * candidate itself: the finish matches it against its copy and
		 * answers with the columns of the segments
		 */
		ptle = linitial_node(TargetEntry, agg->plan.targetlist);
		out = makeTargetEntry(final, ptle->resno,
							  ptle->resname, ptle->resjunk);
		if (!gp_slice_partial_finish(agg, &state, remote, false,
									 list_make1(out), NIL, 0))
			return false;
		if (agg->numCols == 1)
		{
			/*
			 * The groups of the segments arrive in no order, and the
			 * grouped aggregate is hashed now: the one group of the
			 * condition answers from the table of the hash
			 */
			agg->groupingSets = NIL;
			agg->aggstrategy = AGG_HASHED;
			if (agg->numGroups < 1)
				agg->numGroups = 1;
		}

		/*
		 * The columns of the slice keep the vars of the remote query,
		 * whose numbers name the rtable of the candidate, not the rtable
		 * of the statement the init plan hangs on: the number one of the
		 * outer rtable is a table of its own, and the deparse of the
		 * statement named a column of store_sales a column of reason
		 * (the explain of TPC-DS q09 failed on it).  The executor reads
		 * the columns by their place alone, so the rewrite survives the
		 * vars until now; the deparse walks them, and they name the
		 * table by its number in the statement here.  A var of a table
		 * the candidate does not answer declines the rewrite
		 */
		{
			CustomScan *cscan = castNode(CustomScan, agg->plan.lefttree);
			GpInitplanRename rename;
			int			local = 0;
			int			i = 0;
			ListCell   *lv;

			foreach(lv, cand->query->rtable)
			{
				RangeTblEntry *r = lfirst_node(RangeTblEntry, lv);

				i++;
				if (r->rtekind == RTE_RELATION && r->relid == cand->relid)
				{
					local = i;
					break;
				}
			}
			if (local == 0)
				return false;
			rename.relid = cand->relid;
			rename.global = pair->global;
			rename.rtable = cand->query->rtable;
			if (gp_slice_initplan_rename_walker(
					(Node *) cscan->custom_scan_tlist, &rename))
				return false;
		}
	}
	return true;
}

/*
 * The slice of the body of a CTE that answers one splittable aggregate
 * over the append: the segments replay the body over their shares and
 * answer the partial pair of the aggregate, and the aggregate of the
 * CTE finishes the pair into the answer of the whole
 */
static bool
gp_slice_cte_subagg_apply(Query *original, PlannedStmt *stmt,
						  int cteplanid, const char *ctename)
{
	Plan	   *plan;
	Agg		   *agg;
	GpPartialState state;
	Query	   *remote;
	Index		varno = 0;
	bool		found = false;
	ListCell   *lc;
	ListCell   *lr;

	if (original->sortClause != NIL)
		return false;
	plan = list_nth(stmt->subplans, cteplanid - 1);
	while (plan != NULL && !IsA(plan, Agg))
	{
		if (plan->righttree != NULL)
			return false;
		plan = plan->lefttree;
	}
	if (plan == NULL || !IsA(plan, Agg))
		return false;
	agg = (Agg *) plan;
	if (agg->numCols != 0 || agg->plan.qual != NIL ||
		agg->plan.lefttree == NULL)
		return false;

	memset(&state, 0, sizeof(state));
	state.allow_avg = true;
	state.ok = true;
	gp_partial_walker((Node *) original->targetList, &state);
	if (!state.ok || (state.avgs == NIL && state.aggs == NIL))
		return false;

	remote = copyObject(original);
	remote->targetList = NIL;
	foreach(lc, state.aggs)
	{
		GpPartialAgg *partial = lfirst(lc);

		remote->targetList = lappend(remote->targetList,
									 makeTargetEntry((Expr *) copyObject(partial->aggref),
													 partial->pos, NULL,
													 false));
	}
	foreach(lc, state.avgs)
	{
		GpPartialAvg *pa = lfirst(lc);

		remote->targetList = lappend(remote->targetList,
									 makeTargetEntry((Expr *) copyObject(pa->sum),
													 pa->pos_sum, NULL, false));
		remote->targetList = lappend(remote->targetList,
									 makeTargetEntry((Expr *) copyObject(pa->count),
													 pa->pos_count, NULL, false));
	}

	/*
	 * The final target of the aggregate is the aggregate of the copy: the
	 * finish matches it against the aggregates of the copy, and the
	 * planner has rewritten the original in place since the collection.
	 * A sum or a count names its own partial, an average names the sum of
	 * its pair
	 */
	{
		TargetEntry *ptle = linitial_node(TargetEntry, agg->plan.targetlist);
		Expr	   *final;
		TargetEntry *out;

		if (state.avgs != NIL)
			final = (Expr *) ((GpPartialAvg *) linitial(state.avgs))->aggref;
		else
			final = (Expr *) ((GpPartialAgg *) linitial(state.aggs))->aggref;

		out = makeTargetEntry(final, ptle->resno,
							  ptle->resname, ptle->resjunk);

		if (!gp_slice_partial_finish(agg, &state, remote, false,
									 list_make1(out), NIL, 0))
			return false;
	}

	/*
	 * The columns of the slice name themselves by the entry of the CTE
	 * the body belongs to, and the places past the columns of the CTE
	 * carry names of their own, after their numbers
	 */
	foreach(lr, stmt->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lr);

		varno++;
		if (rte->rtekind == RTE_CTE && rte->ctename != NULL &&
			strcmp(rte->ctename, ctename) == 0)
		{
			found = true;
			break;
		}
	}
	if (!found)
		return false;
	gp_slice_arm_slice_rename((Plan *) agg, varno, stmt);
	return true;
}

/* The numbers of the partial columns of one entry of the target list */
typedef struct GpResnoCols
{
	AttrNumber	resno;			/* the entry of the query's target list */
	List	   *poss;			/* the columns of its answer, in order */
} GpResnoCols;

/*
 * The numbers the query gave the partial columns of one aggregate: the
 * walker of the query numbered them in the order of its walk, and the
 * planner names the entries of the plan by the same resnos, so the map
 * binds the columns of the plan to the columns of the answer by the
 * entry they live in, not by the order of the walk
 */
static GpResnoCols *
gp_slice_join_resno_cols(List *map, AttrNumber resno)
{
	ListCell   *lc;

	foreach(lc, map)
	{
		GpResnoCols *cols = lfirst(lc);

		if (cols->resno == resno)
			return cols;
	}
	return NULL;
}

/* The columns an aggregate of the expression took, in the walk order */
typedef struct GpResnoWalk
{
	GpPartialState *state;		/* the partial columns of the query */
	GpResnoCols *cols;			/* the columns of the entry */
} GpResnoWalk;

/*
 * The planned twin of a named expression walks its own aggregates in the
 * same order: the walk gives every aggregate it created the number the
 * query gave its twin
 */
typedef struct GpRebindWalk
{
	GpPartialState *state;		/* the partial columns of the plan */
	GpResnoCols *cols;			/* the numbers of the query */
	int			naggs;			/* the aggregates the entries before created */
	int			navgs;			/* the averages the entries before created */
	int			nstddevs;		/* the stddevs the entries before created */
	int			a_done;			/* the aggregates of this entry named so far */
	int			v_done;			/* the averages of this entry named so far */
	int			sd_done;		/* the stddevs of this entry named so far */
	int			c;				/* the numbers given so far */
	bool		oob;			/* an aggregate the query did not name */
} GpRebindWalk;

static bool
gp_slice_join_rebind_walk(Node *node, GpRebindWalk *ctx)
{
	if (node == NULL)
		return false;
	if (IsA(node, Aggref))
	{
		int			i;
		int			na = list_length(ctx->state->aggs);
		int			nv = list_length(ctx->state->avgs);

		for (i = ctx->naggs + ctx->a_done; i < na; i++)
		{
			GpPartialAgg *partial = list_nth(ctx->state->aggs, i);

			if (equal(partial->aggref, node))
			{
				if (ctx->c >= list_length(ctx->cols->poss))
				{
					ctx->oob = true;
					return true;
				}
				partial->pos = list_nth_int(ctx->cols->poss, ctx->c++);
				ctx->a_done++;
				return true;
			}
		}
		for (i = ctx->navgs + ctx->v_done; i < nv; i++)
		{
			GpPartialAvg *pa = list_nth(ctx->state->avgs, i);

			if (equal(pa->aggref, node))
			{
				if (ctx->c + 1 >= list_length(ctx->cols->poss))
				{
					ctx->oob = true;
					return true;
				}
				pa->pos_sum = list_nth_int(ctx->cols->poss, ctx->c++);
				pa->pos_count = list_nth_int(ctx->cols->poss, ctx->c++);
				ctx->v_done++;
				return true;
			}
		}
		for (i = ctx->nstddevs + ctx->sd_done; i < list_length(ctx->state->stddevs); i++)
		{
			GpPartialStdDev *sd = list_nth(ctx->state->stddevs, i);

			if (equal(sd->aggref, node))
			{
				if (ctx->c + 2 >= list_length(ctx->cols->poss))
				{
					ctx->oob = true;
					return true;
				}
				sd->pos_sum = list_nth_int(ctx->cols->poss, ctx->c++);
				sd->pos_count = list_nth_int(ctx->cols->poss, ctx->c++);
				sd->pos_sumsq = list_nth_int(ctx->cols->poss, ctx->c++);
				ctx->sd_done++;
				return true;
			}
		}
		return true;
	}
	return expression_tree_walker(node, gp_slice_join_rebind_walk, ctx);
}

static bool
gp_slice_join_resno_walk(Node *node, GpResnoWalk *walk)
{
	ListCell   *la;

	if (node == NULL)
		return false;
	if (IsA(node, Aggref))
	{
		foreach(la, walk->state->aggs)
		{
			GpPartialAgg *partial = lfirst(la);

			if (equal(partial->aggref, node))
			{
				walk->cols->poss = lappend_int(walk->cols->poss,
											   partial->pos);
				return true;
			}
		}
		foreach(la, walk->state->avgs)
		{
			GpPartialAvg *pa = lfirst(la);

			if (equal(pa->aggref, node))
			{
				walk->cols->poss = lappend_int(walk->cols->poss, pa->pos_sum);
				walk->cols->poss = lappend_int(walk->cols->poss,
											   pa->pos_count);
				return true;
			}
		}
		foreach(la, walk->state->stddevs)
		{
			GpPartialStdDev *sd = lfirst(la);

			if (equal(sd->aggref, node))
			{
				walk->cols->poss = lappend_int(walk->cols->poss, sd->pos_sum);
				walk->cols->poss = lappend_int(walk->cols->poss,
											   sd->pos_count);
				walk->cols->poss = lappend_int(walk->cols->poss,
											   sd->pos_sumsq);
				return true;
			}
		}
		return true;
	}
	return expression_tree_walker(node, gp_slice_join_resno_walk, walk);
}

/* The walk of the aggregates of a body for the nested ones */
typedef struct GpNestedAggWalk
{
	List	   *rtable;
	bool		nested;
	List	   *rtis;			/* the range tables of the derived tables found */
} GpNestedAggWalk;

static bool
gp_slice_nested_agg_walker(Node *node, void *context)
{
	GpNestedAggWalk *walk = context;

	if (node == NULL)
		return false;
	if (IsA(node, Query))
		return false;
	if (IsA(node, Aggref))
	{
		ListCell   *la;

		/* count(*) carries no argument at all */
		foreach(la, ((Aggref *) node)->args)
		{
			List	   *vars = pull_var_clause(lfirst(la),
											   PVC_INCLUDE_PLACEHOLDERS);
			ListCell   *lv;

			foreach(lv, vars)
			{
				Var		   *var = lfirst(lv);
				RangeTblEntry *rte;

				if (!IsA(var, Var) || var->varno <= 0 ||
					var->varno > list_length(walk->rtable))
					continue;
				rte = rt_fetch(var->varno, walk->rtable);
				if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
					rte->subquery->hasAggs)
				{
					walk->nested = true;
					if (!list_member_int(walk->rtis, var->varno))
						walk->rtis = lappend_int(walk->rtis, var->varno);
					return true;
				}
			}
		}
		return false;
	}
	return expression_tree_walker(node, gp_slice_nested_agg_walker, context);
}

/*
 * Whether an aggregate of the body rides the aggregates of a derived
 * table (the max of query23 rides the sums of the customers)
 */
static bool
gp_slice_join_nested_aggs(Query *original)
{
	GpNestedAggWalk walk;

	walk.rtable = original->rtable;
	walk.nested = false;
	walk.rtis = NIL;
	(void) gp_slice_nested_agg_walker((Node *) original->targetList, &walk);
	if (!walk.nested)
		(void) gp_slice_nested_agg_walker(original->havingQual, &walk);
	return walk.nested;
}

/* A partitioned join feeds the same partial aggregate as a single table */
static bool
gp_slice_join_partial(Query *original, PlannedStmt *stmt, Plan *plan,
					  Plan *parent, bool sort_above, bool motion)
{
	GpPartialState state;
	GpPartialState finalstate;
	List	   *resnomap = NIL;
	ListCell   *lc;
	Agg		   *agg;
	Query	   *remote;

	if (!IsA(plan, Agg) || gp_slice_join_derived_cuts(original))
		return false;
	agg = (Agg *) plan;
	if (agg->numCols != list_length(original->groupClause))
		return false;

	/*
	 * An aggregate riding the aggregates of a derived table keeps no
	 * combine of the inner grouping in this path: the coordinator would
	 * answer the outer aggregate over the partials of the segments.  The
	 * split of the nested shapes waits for its gate, so the machine
	 * refuses and the coordinator answers the body whole
	 */
	if (gp_slice_join_nested_aggs(original))
		return false;

	/* The whole state zeroes: below_seen and allow_distinct carry no
	 * entry of their own, and the stack must not answer for them */
	memset(&state, 0, sizeof(state));
	state.ok = true;
	state.allow_avg = true;
	state.allow_stddev = true;
	foreach(lc, original->groupClause)
	{
		SortGroupClause *sc = lfirst_node(SortGroupClause, lc);
		TargetEntry *tle = get_sortgroupclause_tle(sc, original->targetList);
		GpPartialKey *key = palloc0(sizeof(GpPartialKey));
		int			j;

		key->expr = tle->expr;
		if (IsA(key->expr, Var))
		{
			Var		   *var = (Var *) key->expr;
			RangeTblEntry *group = rt_fetch(var->varno, original->rtable);

			if (group->rtekind == RTE_GROUP && var->varattno > 0)
				key->expr = list_nth(group->groupexprs, var->varattno - 1);
		}

		/*
		 * The expression of the key rides into the SQL of the segments: a
		 * volatile one would answer differently there.  The mutator of
		 * the final aggregate matches the nodes of the plan, whose form
		 * of the key the planned input of the aggregate carries; the
		 * grouping of the plan may order its columns otherwise than the
		 * query, so the mark of the grouping finds the column, and a
		 * form of another type would mistype the column of the answer
		 */
		if (contain_volatile_functions((Node *) key->expr))
			return false;
		if (agg->plan.lefttree != NULL)
		{
			for (j = 0; j < agg->numCols; j++)
			{
				TargetEntry *ptle;

				if (agg->grpColIdx[j] <= 0 ||
					agg->grpColIdx[j] > list_length(agg->plan.lefttree->targetlist))
					continue;
				ptle = list_nth(agg->plan.lefttree->targetlist,
								agg->grpColIdx[j] - 1);
				if (ptle->ressortgroupref != sc->tleSortGroupRef)
					continue;
				if (exprType((Node *) ptle->expr) != exprType((Node *) key->expr))
					return false;
				key->planned = (Node *) ptle->expr;
				break;
			}
		}
		state.npos++;
		key->pos = state.npos;
		key->ressortgroupref = tle->ressortgroupref;
		state.keys = lappend(state.keys, key);
	}
	if (original->groupingSets != NIL)
	{
		/*
		 * The grouping column of the sets rides a place of its own in the
		 * answer: the number of the set names the groups the partials of
		 * the segments belong to, and the combine of the coordinator sums
		 * the partials of one set alone.  Without the number the partials
		 * of the deeper sets would reach the groups of the shallower ones,
		 * whose keys the NULL patterns of the grouping columns carry
		 */
		state.npos++;
	}
	gp_partial_walker((Node *) original->targetList, &state);
	if (state.ok)
		gp_partial_walker((Node *) original->havingQual, &state);
	if (!state.ok || (state.aggs == NIL && state.avgs == NIL))
		return false;

	/*
	 * An average whose join must move its tables ships the sums and the
	 * counts of the average through a motion of its own, and the HAVING
	 * of such a query reads them through a sublink whose plan the motion
	 * names by another place again: the types came back another (the
	 * tpch q11 lost the types of its HAVING sum on the Windows run).
	 * Averages of such a join stay on the coordinator; the averages of a
	 * broadcast-key redistribution name their columns themselves
	 */
	if (motion && state.avgs != NIL && original->hasSubLinks)
		return false;

	/*
	 * A having whose threshold is a constant (count over a group, named
	 * in the query itself) above a join the segments answer by a motion
	 * of their own has been seen to lose the threshold in the plans of
	 * some runs: the combine went missing and the partial rows of the
	 * segments answered whole (a CTE with count over groups read through
	 * a MATERIALIZED wrapper answered a million rows where it answered
	 * forty-three).  A having whose threshold is a sublink keeps its
	 * threshold above the combine through the init plan of it, and those
	 * answers have been green for ages (query11), so only the constant
	 * threshold stays on the coordinator until the loss is found
	 */
	if (motion && original->havingQual != NULL &&
		!gp_slice_has_sublink(original->havingQual))
		return false;

	{
		ListCell   *lt;

		foreach(lt, original->targetList)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lt);
			GpResnoCols *cols = palloc(sizeof(GpResnoCols));
			GpResnoWalk walk;

			cols->resno = tle->resno;
			cols->poss = NIL;
			walk.state = &state;
			walk.cols = cols;
			gp_slice_join_resno_walk((Node *) tle->expr, &walk);
			if (cols->poss != NIL)
				resnomap = lappend(resnomap, cols);
		}

		/*
		 * The aggregates of HAVING answer by the columns of the segments
		 * too: their entry of the map carries no resno, for no entry of
		 * the target list holds them
		 */
		{
			GpResnoCols *cols = palloc(sizeof(GpResnoCols));
			GpResnoWalk walk;

			cols->resno = 0;
			cols->poss = NIL;
			walk.state = &state;
			walk.cols = cols;
			gp_slice_join_resno_walk((Node *) original->havingQual, &walk);
			if (cols->poss != NIL)
				resnomap = lappend(resnomap, cols);
		}
	}

	/*
	 * An average over a join that must move its tables ships the sum and
	 * the count of the average through a motion of its own, and the
	 * motion names the columns of the rows it carries by their place
	 * alone: the counts came back as numerics where the plan waited for
	 * whole numbers (TPC-DS q13).  The averages of such a join stay on
	 * the coordinator until the motion names the types.
	 */


	remote = copyObject(original);
	remote->targetList = NIL;
	{
		/*
		 * The grouping column of the sets names the set of the query every
		 * group of the segments belongs to: the combine of the coordinator
		 * groups by the number and the keys, so the partials of the deeper
		 * sets never reach the groups of the shallower ones
		 */
		bool		have_sets = original->groupingSets != NIL;

		foreach(lc, state.keys)
		{
			GpPartialKey *key = lfirst(lc);
			TargetEntry *tle = makeTargetEntry(copyObject(key->expr),
										   key->pos, NULL, false);

			tle->ressortgroupref = key->ressortgroupref;
			remote->targetList = lappend(remote->targetList, tle);
		}
		if (have_sets)
		{
			GroupingFunc *gid = makeNode(GroupingFunc);
			ListCell   *lk;

			gid->args = NIL;
			gid->refs = NIL;
			foreach(lk, state.keys)
			{
				GpPartialKey *key = lfirst(lk);

				gid->args = lappend(gid->args, copyObject(key->expr));
				gid->refs = lappend_int(gid->refs, key->ressortgroupref);
			}
			gid->agglevelsup = 0;
			gid->location = -1;
			remote->targetList = lappend(remote->targetList,
										 makeTargetEntry((Expr *) gid,
														 list_length(state.keys) + 1,
														 NULL, false));
		}
	}
	foreach(lc, state.aggs)
	{
		GpPartialAgg *partial = lfirst(lc);
		TargetEntry *tle = makeTargetEntry((Expr *) copyObject(partial->aggref),
									   partial->pos, NULL, false);

		remote->targetList = lappend(remote->targetList, tle);
	}
	foreach(lc, state.avgs)
	{
		GpPartialAvg *pa = lfirst(lc);

		remote->targetList = lappend(remote->targetList,
									 makeTargetEntry((Expr *) copyObject(pa->sum),
													 pa->pos_sum, NULL, false));
		remote->targetList = lappend(remote->targetList,
									 makeTargetEntry((Expr *) copyObject(pa->count),
													 pa->pos_count, NULL, false));
	}
	foreach(lc, state.stddevs)
	{
		GpPartialStdDev *pa = lfirst(lc);

		remote->targetList = lappend(remote->targetList,
									 makeTargetEntry((Expr *) copyObject(pa->sum),
													 pa->pos_sum, NULL, false));
		remote->targetList = lappend(remote->targetList,
									 makeTargetEntry((Expr *) copyObject(pa->count),
													 pa->pos_count, NULL, false));
		remote->targetList = lappend(remote->targetList,
									 makeTargetEntry((Expr *) copyObject(pa->sumsq),
													 pa->pos_sumsq, NULL, false));
	}
	remote->havingQual = NULL;
	remote->sortClause = NIL;
	remote->limitCount = NULL;
	remote->limitOffset = NULL;

	/*
	 * The list of the CTEs of the query rides no fragment: the having of
	 * the query reads the answers of the CTEs above the combine, and no
	 * segment holds a CTE, so the SQL of the fragment names none
	 */
	remote->cteList = NIL;

	/*
	 * The columns of the answer stand in the order of their numbers: the
	 * numbers the walk gave them run in the order of the target list, and
	 * the loops above gather the plain aggregates before the averages and
	 * the stddevs of the same list
	 */
	list_sort(remote->targetList, gp_slice_targetentry_resno_cmp);

	/* Remote SQL needs original Vars; the final Agg needs planned Aggrefs */
	finalstate = state;
	finalstate.aggs = NIL;
	state.avgs = NIL;
	finalstate.npos = list_length(state.keys);
	finalstate.nextaggno = 0;
	finalstate.ok = true;
	{
		ListCell   *lt;

		/*
		 * The walk of the plan goes entry by entry, and the columns each
		 * entry creates take the numbers the query gave that entry: the
		 * plan orders the aggregates of its entries otherwise than the
		 * query does, and a number of the walk would name a column of
		 * another average (the explain of q07 failed on it)
		 */
		foreach(lt, agg->plan.targetlist)
		{
			TargetEntry *ptle = lfirst_node(TargetEntry, lt);
			int			navgs = list_length(finalstate.avgs);
			int			naggs = list_length(finalstate.aggs);
			GpResnoCols *cols = gp_slice_join_resno_cols(resnomap,
														 ptle->resno);

			gp_partial_walker((Node *) ptle->expr, &finalstate);
			if (!finalstate.ok)
				return false;
			if (list_length(finalstate.avgs) == navgs &&
				list_length(finalstate.aggs) == naggs)
				continue;
			if (cols == NULL)
				return false;
			{
				GpRebindWalk rebind;

				rebind.state = &finalstate;
				rebind.cols = cols;
				rebind.naggs = naggs;
				rebind.navgs = navgs;
				rebind.nstddevs = list_length(finalstate.stddevs);
				rebind.a_done = 0;
				rebind.v_done = 0;
				rebind.sd_done = 0;
				rebind.c = 0;
				rebind.oob = false;
				gp_slice_join_rebind_walk((Node *) ptle->expr, &rebind);
				if (rebind.oob)
					return false;
			}
		}

		/*
		 * The aggregates of HAVING take the numbers the query gave them
		 * after the aggregates of the target list
		 */
		{
			GpResnoCols *cols = gp_slice_join_resno_cols(resnomap, 0);

			if (cols != NULL && agg->plan.qual != NULL)
			{
				GpRebindWalk rebind;

				gp_partial_walker((Node *) agg->plan.qual, &finalstate);
				if (!finalstate.ok)
					return false;
				rebind.state = &finalstate;
				rebind.cols = cols;
				rebind.naggs = list_length(finalstate.aggs);
				rebind.navgs = list_length(finalstate.avgs);
				rebind.nstddevs = list_length(finalstate.stddevs);
				rebind.a_done = 0;
				rebind.v_done = 0;
				rebind.sd_done = 0;
				rebind.c = 0;
				rebind.oob = false;
				gp_slice_join_rebind_walk((Node *) agg->plan.qual, &rebind);
				if (rebind.oob)
					return false;
			}
		}
	}
	if (!finalstate.ok ||
		(finalstate.aggs == NIL && finalstate.avgs == NIL))
		return false;

	if (original->groupingSets != NIL)
	{
		/*
		 * A grouping column of the query stands in the answer of its own:
		 * the combine of the sets groups by the number of the set and the
		 * keys, and the column reads that number from the answer of the
		 * segments, whose grouping column names the set of every group
		 */
		ListCell   *lg;
		int			gpos = agg->numCols + 1;

		foreach(lg, agg->plan.targetlist)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lg);

			if (IsA(tle->expr, GroupingFunc) ||
				contain_grouping_funcs_checker((Node *) tle->expr))
				tle->expr = (Expr *) makeVar(OUTER_VAR, gpos, INT4OID, -1,
											 InvalidOid, 0);
		}
	}
	if (!gp_slice_partial_finish(agg, &finalstate, remote, motion,
								 agg->plan.targetlist, agg->plan.qual, 0))
		return false;
	if (original->groupingSets != NIL)
	{
		/*
		 * The combine of the sets groups by the number of the set and the
		 * keys: the partials of the deeper sets never reach the groups of
		 * the shallower ones, and a set that is no grouping of its own is
		 * no grouping of the combine either.  The groups of the segments
		 * arrive in no order, and the hashed aggregate needs no order at
		 * all
		 */
		int			numCols = agg->numCols;
		int			gpos = numCols + 1;
		AttrNumber *cols;
		Oid		   *ops;
		Oid		   *colls;
		Oid			opno;

		agg->groupingSets = NIL;
		agg->chain = NIL;
		agg->numCols = gpos;
		cols = palloc_array(AttrNumber, gpos);
		ops = palloc_array(Oid, gpos);
		colls = palloc_array(Oid, gpos);
		memcpy(cols, agg->grpColIdx, sizeof(AttrNumber) * numCols);
		memcpy(ops, agg->grpOperators, sizeof(Oid) * numCols);
		memcpy(colls, agg->grpCollations, sizeof(Oid) * numCols);
		opno = LookupOperName(NULL, list_make1(makeString((char *) "=")),
							  INT4OID, INT4OID, true, -1);
		if (!OidIsValid(opno))
			return false;
		cols[gpos - 1] = gpos;
		ops[gpos - 1] = opno;
		colls[gpos - 1] = 0;
		agg->grpColIdx = cols;
		agg->grpOperators = ops;
		agg->grpCollations = colls;
	}
	/* Partial groups from different segments are not sorted by group key */
	agg->aggstrategy = AGG_HASHED;
	if (sort_above)
	{
		/*
		 * The entries above the aggregate keep the aggregates the planner
		 * planned, whose arguments name the columns of the join the
		 * aggregate read before the rewrite: the aggregate answers the
		 * columns of its segments now, and the explain of the statement
		 * named a column of the answer a column of another average.  Every
		 * node above the aggregate names its columns by the place of the
		 * column of the answer
		 */
		Plan	   *above = stmt->planTree;

		while (above != NULL && above != (Plan *) agg &&
			   (IsA(above, Sort) || IsA(above, Limit)))
		{
			List	   *tlist = NIL;
			ListCell   *lo;

			foreach(lo, above->targetlist)
			{
				TargetEntry *otle = lfirst_node(TargetEntry, lo);
				TargetEntry *atle = get_tle_by_resno(agg->plan.targetlist,
													 otle->resno);
				TargetEntry *ntle;

				if (atle == NULL)
				{
					/*
					 * A junk column of the planner's list answers nothing:
					 * the segments keep no column for it
					 */
					if (!otle->resjunk)
						return false;
					ntle = makeTargetEntry((Expr *) makeConst(INT4OID, -1,
										   InvalidOid, 4,
										   Int32GetDatum(0), true, true),
										   otle->resno, otle->resname, true);
				}
				else
				{
					ntle = makeTargetEntry((Expr *) makeVar(OUTER_VAR,
											otle->resno,
											exprType((Node *) atle->expr),
											exprTypmod((Node *) atle->expr),
											exprCollation((Node *) atle->expr), 0),
											otle->resno, otle->resname,
											otle->resjunk);
				}
				ntle->ressortgroupref = otle->ressortgroupref;
				tlist = lappend(tlist, ntle);
			}
			above->targetlist = tlist;
			above = above->lefttree;
		}
	}
	if (original->sortClause != NIL && !sort_above)
	{
		Sort	   *sort = make_sort_from_sortclauses(original->sortClause,
												  &agg->plan);
		List	   *tlist = NIL;
		ListCell   *lo;

		/*
		 * The entries of the sort name the columns of the answer by their
		 * place: the entries the sort takes over name the columns by the
		 * arguments of the combine, and the explain of the statement read
		 * a column of the combine a column of the aggregate (q07 failed
		 * its explain on the sums and the counts of its averages)
		 */
		foreach(lo, agg->plan.targetlist)
		{
			TargetEntry *atle = lfirst_node(TargetEntry, lo);
			TargetEntry *ntle = makeTargetEntry((Expr *) makeVar(OUTER_VAR,
									atle->resno, exprType((Node *) atle->expr),
									exprTypmod((Node *) atle->expr),
									exprCollation((Node *) atle->expr), 0),
									atle->resno, atle->resname, false);

			ntle->ressortgroupref = atle->ressortgroupref;
			tlist = lappend(tlist, ntle);
		}
		sort->plan.targetlist = tlist;

		gp_slice_sort_target(original, sort);

		if (parent == NULL)
			stmt->planTree = &sort->plan;
		else
			parent->lefttree = &sort->plan;
	}
	return true;
}

/* Resolve a grouping key through the parser's GROUP and join RTEs
 *
 * Disabled together with gp_slice_join_redistributed_agg below, its only
 * caller.
 */
#if 0
static Node *
gp_slice_join_agg_key(Query *original, SortGroupClause *sc)
{
	TargetEntry *tle = get_sortgroupclause_tle(sc, original->targetList);
	Node	   *expr = (Node *) tle->expr;

	if (IsA(expr, Var))
	{
		Var		   *var = (Var *) expr;
		RangeTblEntry *rte = rt_fetch(var->varno, original->rtable);

		if (rte->rtekind == RTE_GROUP && var->varattno > 0)
			expr = list_nth(rte->groupexprs, var->varattno - 1);
	}
	return flatten_join_alias_for_parser(original, expr, 0);
}
#endif

#if 0
static bool
gp_slice_join_agg_equal(Node *a, Node *b)
{
	return equal(a, b) ||
		(IsA(a, Var) && IsA(b, Var) &&
		 ((Var *) a)->varno == ((Var *) b)->varno &&
		 ((Var *) a)->varattno == ((Var *) b)->varattno);
}
#endif

/* Mapping of Vars of the original join to columns of its serialized answer
 *
 * Disabled together with gp_slice_join_redistributed_agg below, the only
 * user of the map and its helpers.
 */
#if 0
typedef struct GpJoinAggMap
{
	Query	   *original;
	Query	   *inner;
	bool		ok;
} GpJoinAggMap;

static Node *
gp_slice_join_agg_var(Node *node, GpJoinAggMap *map)
{
	Node	   *expr = node;
	Var		   *var;
	RangeTblEntry *rte;
	ListCell   *lc;

	if (node == NULL)
		return NULL;
	if (!IsA(node, Var))
		return expression_tree_mutator(node, gp_slice_join_agg_var, map);
	var = (Var *) node;
	if (var->varlevelsup != 0 || var->varattno <= 0)
	{
		map->ok = false;
		return node;
	}
	rte = rt_fetch(var->varno, map->original->rtable);
	if (rte->rtekind == RTE_GROUP)
		expr = list_nth(rte->groupexprs, var->varattno - 1);
	else if (rte->rtekind == RTE_JOIN)
		expr = flatten_join_alias_for_parser(map->original, expr, 0);

	foreach(lc, map->inner->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		if (gp_slice_join_agg_equal((Node *) tle->expr, expr))
			return (Node *) makeVar(1, tle->resno, exprType((Node *) tle->expr),
								  exprTypmod((Node *) tle->expr),
								  exprCollation((Node *) tle->expr), 0);
	}
	map->ok = false;
	return node;
}

/* A function RTE that reads a serialized join with all of its output columns */
static RangeTblEntry *
gp_slice_join_agg_rte(Query *inner, const char *serialized)
{
	RangeTblEntry *rte = makeNode(RangeTblEntry);
	RangeTblFunction *rtf = makeNode(RangeTblFunction);
	FuncExpr   *func = makeNode(FuncExpr);
	Const	   *arg;
	List	   *types = NIL;
	List	   *typmods = NIL;
	List	   *names = NIL;
	List	   *collations = NIL;
	ListCell   *lc;
	Oid			peer_query_oid = DatumGetObjectId(DirectFunctionCall1(
		regprocedurein, CStringGetDatum("gp.peer_query(text)")));

	foreach(lc, inner->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		types = lappend_oid(types, exprType((Node *) tle->expr));
		typmods = lappend_int(typmods, exprTypmod((Node *) tle->expr));
		names = lappend(names, makeString(pstrdup(tle->resname)));
		collations = lappend_oid(collations, exprCollation((Node *) tle->expr));
	}
	arg = makeConst(TEXTOID, -1, DEFAULT_COLLATION_OID, -1,
					PointerGetDatum(cstring_to_text(serialized)), false, false);
	func->funcid = peer_query_oid;
	func->funcresulttype = RECORDOID;
	func->funcretset = true;
	func->funcformat = COERCE_EXPLICIT_CALL;
	func->inputcollid = DEFAULT_COLLATION_OID;
	func->args = list_make1(arg);
	rtf->funccolcount = list_length(types);
	rtf->funccoltypes = types;
	rtf->funccoltypmods = typmods;
	rtf->funccolnames = names;
	rtf->funccolcollations = collations;
	rtf->funcexpr = (Node *) func;

	rte->rtekind = RTE_FUNCTION;
	rte->functions = list_make1(rtf);
	rte->eref = makeAlias("moved", names);
	rte->inFromCl = true;
	return rte;
}
#endif

/*
 * Compute a full aggregate after redistributing the join itself by all of its
 * grouping columns.  This is the general fallback when a partial aggregate is
 * not available: every group lands on one segment, whatever its aggregate does.
 */
static bool
gp_slice_join_redistributed_agg(Query *original, PlannedStmt *stmt, Plan *plan,
								Plan *parent, bool sort_above, List *tables)
{
	/*
	 * Disabled: the plan this builds leaves the aggregate above the slice
	 * of the redistributed join, but the slice answers with the columns of
	 * the aggregate itself, so the grouping columns of the aggregate read
	 * past the answer and the executor aborts.  Until the rewrite carries
	 * the aggregate into the fragment, the coordinator answers.
	 */
#if 0
	Agg		   *agg;
	Query	   *inner;
	Query	   *remote;
	GpJoinAggMap map;
	GpJoinTable *maptable = NULL;
	StringInfoData sql;
	AttrNumber *keypos;
	ListCell   *lc;
	CustomScan *cscan;
	RangeTblEntry *rte;
	FromExpr   *from;
	int			pos = 0;
	int			keyidx = 0;
	int			nkeys = list_length(original->groupClause);
	char	   *serialized;

	if (nkeys == 0 || !IsA(plan, Agg))
		return false;
	agg = (Agg *) plan;
	if (agg->numCols != nkeys)
		return false;

	/* The inner query computes the join, before any aggregation */
	inner = copyObject(original);
	inner->targetList = NIL;
	inner->hasAggs = false;
	inner->hasGroupRTE = false;
	inner->groupClause = NIL;
	inner->groupingSets = NIL;
	inner->havingQual = NULL;
	inner->distinctClause = NIL;
	inner->sortClause = NIL;
	inner->limitCount = NULL;
	inner->limitOffset = NULL;
	foreach(lc, original->rtable)
	{
		RangeTblEntry *input = lfirst_node(RangeTblEntry, lc);
		Relation	rel;
		TupleDesc	tupdesc;
		int			rti = foreach_current_index(lc) + 1;

		if (input->rtekind == RTE_SUBQUERY)
		{
			if (input->subquery == NULL)
				return false;
			foreach_node(TargetEntry, subtle, input->subquery->targetList)
			{
				Var		   *var;
				TargetEntry *tle;

				if (subtle->resjunk)
					continue;
				var = makeVar(rti, subtle->resno, exprType((Node *) subtle->expr),
							  exprTypmod((Node *) subtle->expr),
							  exprCollation((Node *) subtle->expr), 0);
				pos++;
				tle = makeTargetEntry((Expr *) var, pos, psprintf("c%d", pos), false);
				inner->targetList = lappend(inner->targetList, tle);
			}
			continue;
		}
		if (input->rtekind != RTE_RELATION &&
			(input->rtekind != RTE_FUNCTION || !OidIsValid(input->relid)))
			continue;
		rel = table_open(input->relid, NoLock);
		tupdesc = RelationGetDescr(rel);
		for (int i = 0; i < tupdesc->natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, i);
			Var		   *var;
			TargetEntry *tle;

			if (att->attisdropped)
				continue;
			var = makeVar(rti, att->attnum, att->atttypid,
						  att->atttypmod, att->attcollation, 0);
			pos++;
			tle = makeTargetEntry((Expr *) var, pos, psprintf("c%d", pos), false);
			inner->targetList = lappend(inner->targetList, tle);
		}
		table_close(rel, NoLock);
	}
	if (inner->targetList == NIL)
		return false;

	/* Grouping expressions can be computed columns of the join answer */
	keypos = palloc_array(AttrNumber, nkeys);
	foreach(lc, original->groupClause)
	{
		SortGroupClause *sc = lfirst_node(SortGroupClause, lc);
		Node	   *expr = gp_slice_join_agg_key(original, sc);
		TargetEntry *found = NULL;
		ListCell   *it;

		if (!gp_slice_hashable(exprType(expr)))
			return false;
		foreach(it, inner->targetList)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, it);

			if (gp_slice_join_agg_equal((Node *) tle->expr, expr))
			{
				found = tle;
				break;
			}
		}
		if (found == NULL)
		{
			pos++;
			found = makeTargetEntry((Expr *) copyObject(expr), pos,
									psprintf("c%d", pos), false);
			inner->targetList = lappend(inner->targetList, found);
		}
		keypos[keyidx++] = found->resno;
	}

	foreach(lc, tables)
	{
		GpJoinTable *table = lfirst(lc);

		if (!table->policy.replicated)
		{
			maptable = table;
			break;
		}
	}
	if (maptable == NULL)
		return false;

	/*
	 * A derived outer join cannot leave its Motion to the hooks of the
	 * fragment planning: the inner query is serialized as it is, and each
	 * segment would join its local rows only.  When the join equates a
	 * column of one table with a column of the other, redistribute the
	 * second table by that column under the map of the first: every join
	 * pair then meets on one segment, so the derived answer is complete
	 * there.  Tables of one colocation group need no Motion at all.
	 */
	if (gp_slice_join_derived(original) &&
		!gp_slice_join_all_inner_levels(tables))
	{
		GpJoinTable *stay = NULL;
		GpJoinTable *move = NULL;
		AttrNumber	move_attno = 0;
		AttrNumber	keyatts[1];
		List	   *inner_tables = NIL;
		List	   *inner_conds = NIL;
		ListCell   *lc2;
		bool		found = false;

		if (list_length(tables) != 2)
			return false;
		inner_tables = NIL;
		inner_conds = NIL;
		if (!gp_slice_join_from(inner, &inner_tables, &inner_conds) ||
			!gp_slice_join_load_policies(inner, inner_tables))
			return false;
		stay = linitial(inner_tables);
		move = lsecond(inner_tables);
		if (stay->policy.replicated || stay->policy.colocation_id == 0 ||
			move->policy.replicated || move->policy.colocation_id == 0)
			return false;
		if (stay->policy.colocation_id != move->policy.colocation_id)
		{
			foreach(lc2, inner_conds)
			{
				GpJoinCond *cond = lfirst(lc2);
				AttrNumber	attno = 0;

				if (gp_slice_join_move_key(cond->qual, cond->query, stay,
										   move, &attno))
				{
					move_attno = attno;
					found = true;
					break;
				}
			}
			if (!found)
				return false;
			keyatts[0] = move_attno;
			if (!gp_slice_redistribute_rte_keys(inner, stay, move, false, 1,
												keyatts, NULL, false, 0, 0))
				return false;
		}
	}

	/* Keep on the asking segment only rows whose grouping key belongs to it */
	initStringInfo(&sql);
	appendStringInfo(&sql, "SELECT * FROM (%s) AS joined WHERE (ARRAY[",
					 pg_get_querydef(gp_slice_time_copy(inner), false));
	for (int i = 0; i < maptable->policy.nbuckets; i++)
		appendStringInfo(&sql, "%s%d", i > 0 ? "," : "",
						 maptable->policy.map[i]);
	appendStringInfo(&sql, "])[gp.bucket(%d", maptable->policy.nbuckets);
	for (int i = 0; i < nkeys; i++)
	{
		TargetEntry *tle = list_nth(inner->targetList, keypos[i] - 1);

		appendStringInfo(&sql, ", %s%s", quote_identifier(tle->resname),
						 exprCollation((Node *) tle->expr) != InvalidOid ?
						 " COLLATE pg_catalog.default" : "");
	}
	appendStringInfoString(&sql,
		") + 1] OPERATOR(pg_catalog.=) current_setting('gp.requester_segment')::int4");
	serialized = gp_fragment_plan(sql.data);

	/* The original aggregate now reads the moved columns from one function */
	remote = copyObject(original);
	rte = gp_slice_join_agg_rte(inner, serialized);
	remote->rtable = list_make1(rte);
	remote->rteperminfos = NIL;
	remote->hasGroupRTE = false;
	from = makeNode(FromExpr);
	{
		RangeTblRef *ref = makeNode(RangeTblRef);

		ref->rtindex = 1;
		from->fromlist = list_make1(ref);
	}
	remote->jointree = from;
	map.original = original;
	map.inner = inner;
	map.ok = true;
	remote = query_tree_mutator(remote, gp_slice_join_agg_var, &map, 0);
	if (!map.ok)
		return false;

	cscan = gp_slice_make(plan, remote, false, true, original->sortClause);
	/* All Vars above the replacement refer to the function's output */
	stmt->rtable = copyObject(remote->rtable);
	stmt->permInfos = NIL;
	stmt->unprunableRelids = NULL;
	if (parent == NULL)
		stmt->planTree = &cscan->scan.plan;
	else
		parent->lefttree = &cscan->scan.plan;
	if (original->sortClause != NIL && !sort_above)
	{
		Sort	   *sort = make_sort_from_sortclauses(original->sortClause,
												  &cscan->scan.plan);

		gp_slice_sort_target(original, sort);

		if (parent == NULL)
			stmt->planTree = &sort->plan;
		else
			parent->lefttree = &sort->plan;
	}
	return true;
#endif
	return false;
}

/*
 * A self-join of one CTE answered by one fragment: every segment computes
 * the whole CTE for the buckets the column the join pairs by assigns to it
 * -- the partial aggregates of the branches of the body travel through
 * gp.peer_query(), and each segment combines the groups that hash to its
 * own buckets -- and joins the shares there, for a pair of the join has
 * equal values of the pairing column and so lives by one hash on one
 * segment.  The coordinator reads the answers and keeps the sort and the
 * limit.
 */

/* One equality of the conditions: two references of the CTE pair by it */
typedef struct GpSelfjoinAtom
{
	Index		rti1;
	AttrNumber	attno1;
	Index		rti2;
	AttrNumber	attno2;
} GpSelfjoinAtom;

/*
 * The leaves of the tree of the FROM and the conditions of its joins: the
 * reads of the CTE and every condition the join pairs by
 */
static void
gp_slice_selfjoin_leaves(Node *node, List **rtis, List **quals)
{
	if (node == NULL)
		return;
	if (IsA(node, RangeTblRef))
	{
		*rtis = lappend_int(*rtis, ((RangeTblRef *) node)->rtindex);
		return;
	}
	if (IsA(node, JoinExpr))
	{
		JoinExpr   *join = (JoinExpr *) node;

		gp_slice_selfjoin_leaves(join->larg, rtis, quals);
		gp_slice_selfjoin_leaves(join->rarg, rtis, quals);
		if (join->quals != NULL)
			*quals = lappend(*quals, join->quals);
	}
}

/*
 * The FROM the join of the answers lives in, and the range table its
 * references index.  The join can sit behind wrappers, derived tables that
 * carry no clause of their own: no condition, no order and no limit, no
 * grouping and no aggregate.  The planner pulls such a wrapper up, the
 * expressions of its list included, and the analysis and the fragment read
 * the join through it the same way.  A wrapper of any other kind stops
 * the walk: the join stays behind it, and nothing below is read.  The
 * condition of the query itself rides above the first wrapper, and the
 * fragment carries it as it is, so the walk opens the first wrapper under
 * it as well; a condition of any level between the wrappers stops the
 * walk, for a wrapper that filters is not plain.  The range table comes
 * back through the second argument, that of the query when no wrapper
 * opens, and the number of the wrappers opened through the third: a CTE
 * of the list is that many levels above the references of the join, for a
 * wrapper of the walk carries no list of its own
 */
static FromExpr *
gp_slice_selfjoin_from(Query *parse, List **rtable_p, int *depth_p)
{
	FromExpr  *from = parse->jointree;
	List	   *rtable = parse->rtable;
	int			depth = 0;
	bool		first = true;

	*rtable_p = rtable;
	*depth_p = depth;
	while ((first || from->quals == NULL) &&
		   list_length(from->fromlist) == 1 &&
		   IsA(linitial(from->fromlist), RangeTblRef))
	{
		RangeTblRef *ref = linitial_node(RangeTblRef, from->fromlist);
		RangeTblEntry *rte = rt_fetch(ref->rtindex, rtable);
		Query	   *inner;

		if (rte->rtekind != RTE_SUBQUERY || rte->lateral ||
			rte->subquery == NULL)
			break;
		inner = rte->subquery;
		if (inner->commandType != CMD_SELECT || inner->hasAggs ||
			inner->hasSubLinks || inner->hasWindowFuncs ||
			inner->hasTargetSRFs || inner->hasRowSecurity ||
			inner->setOperations != NULL || inner->cteList != NIL ||
			inner->groupClause != NIL || inner->groupingSets != NIL ||
			inner->distinctClause != NIL || inner->sortClause != NIL ||
			inner->limitCount != NULL || inner->limitOffset != NULL ||
			inner->rowMarks != NIL || inner->jointree == NULL ||
			!IsA(inner->jointree, FromExpr))
			break;
		from = inner->jointree;
		rtable = inner->rtable;
		depth++;
		first = false;
		*rtable_p = rtable;
		*depth_p = depth;
	}
	return from;
}

/* The walk of the conditions that collects the equalities of the references */
typedef struct GpSelfjoinAtoms
{
	List	   *refs;			/* the rt indexes of the references */
	List	   *atoms;			/* of GpSelfjoinAtom */
} GpSelfjoinAtoms;

static bool
gp_slice_selfjoin_atoms(Node *node, GpSelfjoinAtoms *ctx)
{
	if (node == NULL)
		return false;
	if (IsA(node, OpExpr))
	{
		OpExpr	   *op = (OpExpr *) node;
		Node	   *larg = linitial(op->args);
		Node	   *rarg = lsecond(op->args);

		if (list_length(op->args) == 2 && IsA(larg, Var) && IsA(rarg, Var) &&
			op_hashjoinable(op->opno, ((Var *) larg)->vartype))
		{
			Var		   *a = (Var *) larg;
			Var		   *b = (Var *) rarg;

			if (a->varlevelsup == 0 && b->varlevelsup == 0 &&
				a->varattno > 0 && b->varattno > 0 && a->varno != b->varno &&
				list_member_int(ctx->refs, a->varno) &&
				list_member_int(ctx->refs, b->varno))
			{
				GpSelfjoinAtom *atom = palloc0(sizeof(GpSelfjoinAtom));

				atom->rti1 = a->varno;
				atom->attno1 = a->varattno;
				atom->rti2 = b->varno;
				atom->attno2 = b->varattno;
				ctx->atoms = lappend(ctx->atoms, atom);
			}
			return false;
		}
	}
	return expression_tree_walker(node, gp_slice_selfjoin_atoms, ctx);
}

/*
 * The one column of the answer of the CTE the references pair by, or 0:
 * every equality of two references pairs the same column, and every
 * reference takes part in one
 */
static int
gp_slice_selfjoin_pairpos(List *refs, List *atoms)
{
	int			pos;
	ListCell   *lc;

	if (atoms == NIL)
		return 0;
	foreach_int(rti, refs)
	{
		bool		found = false;
		ListCell   *la;

		foreach(la, atoms)
		{
			GpSelfjoinAtom *atom = lfirst(la);

			if (atom->rti1 == rti || atom->rti2 == rti)
			{
				found = true;
				break;
			}
		}
		if (!found)
			return 0;
	}
	pos = ((GpSelfjoinAtom *) linitial(atoms))->attno1;
	foreach(lc, atoms)
	{
		GpSelfjoinAtom *atom = lfirst(lc);

		if (atom->attno1 != pos || atom->attno2 != pos)
			return 0;
	}
	return pos;
}

/* Whether one column of the answer is a key of the grouping */
static bool
gp_slice_selfjoin_grouped(Query *raw, TargetEntry *tle)
{
	ListCell   *lc;

	foreach(lc, raw->groupClause)
	{
		if (get_sortgroupclause_tle(lfirst_node(SortGroupClause, lc),
									raw->targetList) == tle)
			return true;
	}
	return false;
}

/* The constant of the answer that owns the partial column of the position */
static TargetEntry *
gp_slice_selfjoin_const_at(List *consts, int npos, int p)
{
	ListCell   *lc;

	foreach(lc, consts)
	{
		if (npos + foreach_current_index(lc) + 1 == p)
			return lfirst_node(TargetEntry, lc);
	}
	return NULL;
}

/*
 * Whether one branch of the body answers the fragment: its columns are the
 * keys of the grouping, the aggregates the partial machinery splits, and
 * constants; the column the join pairs by is a key of its grouping; it has
 * no sort, limit or having of its own, and nothing in it answers differently
 * on a segment
 */
static bool
gp_slice_selfjoin_branch_ok(Query *raw, int pairpos,
							bool allow_noaggs)
{
	GpPartialState state;
	TargetEntry *pairtle;
	ListCell   *lc;

	if (raw == NULL || raw->sortClause != NIL || raw->havingQual != NULL ||
		raw->limitCount != NULL || raw->limitOffset != NULL ||
		raw->groupClause == NIL)
		return false;

	/* The column the join pairs by is a key of the grouping here */
	if (pairpos > list_length(raw->targetList))
		return false;
	pairtle = list_nth(raw->targetList, pairpos - 1);
	if (pairtle == NULL || pairtle->resjunk || pairtle->ressortgroupref == 0 ||
		!gp_slice_selfjoin_grouped(raw, pairtle) ||
		!gp_slice_hashable(exprType((Node *) pairtle->expr)))
		return false;

	/* A volatile key answers differently on the segments */
	foreach(lc, raw->groupClause)
	{
		TargetEntry *tle = get_sortgroupclause_tle(lfirst_node(SortGroupClause,
															   lc),
												   raw->targetList);

		if (tle == NULL || tle->resjunk ||
			contain_volatile_functions((Node *) tle->expr))
			return false;
	}

	memset(&state, 0, sizeof(state));
	state.aggs = NIL;
	state.avgs = NIL;
	state.keys = NIL;
	state.allow_avg = true;
	state.npos = 0;
	state.nextaggno = 0;
	state.below = NULL;
	state.ok = true;
	gp_partial_walker((Node *) raw->targetList, &state);
	if (!state.ok || (!allow_noaggs &&
			state.aggs == NIL && state.avgs == NIL))
		return false;
	if (gp_partial_mutable_parts(raw, &state))
		return false;
	if (raw->jointree->quals != NULL &&
		gp_slice_extern_param_walker(raw->jointree->quals, NULL))
		return false;

	/* Every column of the answer is a key, a splittable aggregate or a constant */
	foreach(lc, raw->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Node	   *expr = (Node *) tle->expr;
		bool		collected = false;
		ListCell   *la;

		if (tle->resjunk)
			return false;
		if (tle->ressortgroupref != 0)
		{
			if (!gp_slice_selfjoin_grouped(raw, tle))
				return false;
			continue;
		}
		if (IsA(expr, Const))
			continue;
		if (IsA(expr, Aggref))
		{
			foreach(la, state.aggs)
			{
				if (equal(((GpPartialAgg *) lfirst(la))->aggref, expr))
				{
					collected = true;
					break;
				}
			}
			if (!collected)
			{
				foreach(la, state.avgs)
				{
					if (equal(((GpPartialAvg *) lfirst(la))->aggref, expr))
					{
						collected = true;
						break;
					}
				}
			}
			if (!collected)
				return false;
			continue;
		}
		return false;
	}
	return true;
}

/*
 * The text of the final answer of an average over its partial columns: the
 * sum of the partial sums divided by the sum of the partial counts, NULL
 * when the count is zero
 */
static bool
gp_slice_selfjoin_avg_sql(StringInfo sql, GpPartialAvg *pa)
{
	Oid			sumcoltype = exprType((Node *) pa->sum);
	Oid			sumoid = gp_partial_func("sum", sumcoltype);
	Oid			cntsumoid = gp_partial_func("sum", exprType((Node *) pa->count));
	Oid			combtype;
	Oid			casetype;
	Oid			opno;
	const char *sums;
	const char *cnts;
	const char *divisor;
	const char *zero;

	if (!OidIsValid(sumoid) || !OidIsValid(cntsumoid))
		return false;
	combtype = get_func_rettype(sumoid);
	if (combtype != pa->aggref->aggtype)
		return false;
	sums = psprintf("sum(%s)", quote_identifier(psprintf("gp_p%u", pa->pos_sum)));
	cnts = psprintf("sum(%s)", quote_identifier(psprintf("gp_p%u", pa->pos_count)));
	casetype = get_func_rettype(cntsumoid);
	opno = LookupOperName(NULL, list_make1(makeString((char *) "/")),
						  combtype, casetype, true, -1);
	if (OidIsValid(opno))
	{
		divisor = cnts;
	}
	else
	{
		casetype = combtype;
		divisor = psprintf("(%s)::%s", cnts, format_type_be(combtype));
		opno = LookupOperName(NULL, list_make1(makeString((char *) "/")),
							  combtype, combtype, true, -1);
		if (!OidIsValid(opno))
		{
			casetype = INT8OID;
			divisor = psprintf("(%s)::int8", cnts);
			opno = LookupOperName(NULL, list_make1(makeString((char *) "/")),
								  combtype, INT8OID, true, -1);
			if (!OidIsValid(opno))
				return false;
		}
	}
	if (!OidIsValid(LookupOperName(NULL, list_make1(makeString((char *) "=")),
								   casetype, casetype, true, -1)))
		return false;
	zero = psprintf("0::%s", format_type_be(casetype));
	appendStringInfo(sql, "%s OPERATOR(pg_catalog./) "
					 "(CASE WHEN %s OPERATOR(pg_catalog.=) %s "
					 "THEN NULL::%s ELSE %s END)",
					 sums, cnts, zero, format_type_be(casetype), divisor);
	return true;
}

/*
 * The policy of the first hash table of the branch, the tables of the
 * subqueries of the branch among them: a body the FROM of which keeps its
 * tables behind a derived table of its own (a union of the arms of a
 * set operation, q75) names no relation of its own at the top level
 */
static bool
gp_slice_branch_hash_policy(Query *query, GpPolicy *policy)
{
	ListCell   *lc;

	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_RELATION &&
			gp_policy_get(rte->relid, policy) &&
			!policy->replicated && policy->nbuckets > 0 &&
			!gp_policy_has_coordinator(policy))
			return true;
	}
	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_SUBQUERY && rte->subquery != NULL &&
			gp_slice_branch_hash_policy(rte->subquery, policy))
			return true;
	}
	return false;
}

/*
 * The SQL of one branch of the body in the fragment: the partial aggregate
 * of the branch travels as a plan through gp.peer_query(), every segment
 * combines the groups the hash of the column the join pairs by assigns to
 * it, and the answer of the branch is whole there
 */

static bool

gp_slice_selfjoin_branch_sql(Query *raw, List *pairposs, List *colnames,
							 double est, bool allow_noaggs,
							 StringInfo sql)
{
	GpPartialState state;
	GpPolicy	policy;
	bool		policy_ok = false;
	StringInfoData marker;
	StringInfoData keys;
	StringInfoData items;
	StringInfoData defs;
	StringInfoData map;
	StringInfoData bucketkeys;
	char	   *planned;
	char	   *partsql;
	char	   *own;
	List	   *consts = NIL;
	List	   *pairkeys = NIL;
	int			nkeys = list_length(raw->groupClause);
	int			k = 0;
	int			p;
	int			ntotal;
	ListCell   *lc;
	ListCell   *la;

	/*
	 * The numbers of the keys of the grouping the join pairs by, one per
	 * column of the pairing
	 */
	foreach_int(pairpos, pairposs)
	{
		foreach(lc, raw->groupClause)
		{
			TargetEntry *gtle = get_sortgroupclause_tle(lfirst_node(SortGroupClause,
																   lc),
												   raw->targetList);

			k++;
			if (gtle == list_nth(raw->targetList, pairpos - 1))
			{
				pairkeys = lappend_int(pairkeys, k);
				break;
			}
		}
		k = 0;
	}
	if (list_length(pairkeys) != list_length(pairposs))
	{
		return false;
	}

	/* The policy of the first hash table of the branch moves the groups */
	policy_ok = gp_slice_branch_hash_policy(raw, &policy);
	if (!policy_ok)
	{
		return false;
	}
	initStringInfo(&map);
	appendStringInfoString(&map, "ARRAY[");
	for (p = 0; p < policy.nbuckets; p++)
		appendStringInfo(&map, "%s%d", p > 0 ? "," : "", policy.map[p]);
	appendStringInfoString(&map, "]");

	/* The partial columns: the keys first, then the aggregates, the constants */
	memset(&state, 0, sizeof(state));
	state.aggs = NIL;
	state.avgs = NIL;
	state.keys = NIL;
	state.allow_avg = true;
	state.allow_distinct = true;
	state.npos = nkeys;
	state.nextaggno = 0;
	state.below = NULL;
	state.ok = true;
	gp_partial_walker((Node *) raw->targetList, &state);
	if (!state.ok || (!allow_noaggs &&
			state.aggs == NIL && state.avgs == NIL))
	{
		return false;
	}
	foreach(lc, raw->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);

		if (!tle->resjunk && tle->ressortgroupref == 0 && IsA(tle->expr, Const))
			consts = lappend(consts, tle);
	}
	ntotal = state.npos + list_length(consts);

	/*
	 * The query of the partial aggregate: its whole answer is the grouping
	 * columns, the partial aggregates and the constants, named for the
	 * combine query
	 */
	{
		Query	   *remote = copyObject(raw);

		/*
		 * The walks of the rewriter read every entry of the range table,
		 * and the planner dropped the query of an entry it pulled up in
		 * place: an empty query stands in for one of those
		 */
		foreach_node(RangeTblEntry, rrte, remote->rtable)
		{
			Query	   *empty;

			if (rrte->rtekind != RTE_SUBQUERY || rrte->subquery != NULL)
				continue;
			empty = makeNode(Query);
			empty->commandType = CMD_SELECT;
			empty->jointree = makeFromExpr(NIL, NULL);
			rrte->subquery = empty;
		}
		if (remote->jointree->quals != NULL &&
			IsA(remote->jointree->quals, List))
			remote->jointree->quals =
				(Node *) make_ands_explicit(castNode(List,
													 remote->jointree->quals));
		remote->targetList = NIL;
		for (p = 1; p <= ntotal;)
		{
			GpPartialAgg *partial = NULL;
			GpPartialAvg *pa = NULL;
			TargetEntry *tle;

			if (p <= nkeys)
			{
				TargetEntry *gtle = get_sortgroupclause_tle(list_nth_node(SortGroupClause,
																		 raw->groupClause,
																		 p - 1),
															raw->targetList);

				tle = makeTargetEntry((Expr *) copyObject(gtle->expr), p,
									  psprintf("gp_k%u", p), false);
				tle->ressortgroupref = gtle->ressortgroupref;
				remote->targetList = lappend(remote->targetList, tle);
				p++;
				continue;
			}
			foreach(la, state.aggs)
			{
				partial = lfirst(la);

				if (partial->pos == p)
					break;
				partial = NULL;
			}
			if (partial != NULL)
			{
				if (partial->isdistinct)
				{
					/*
					 * The segments answer a distinct aggregate with the
					 * distinct values of their share: the combine reads
					 * them from one array per segment
					 */
					TargetEntry *arg = linitial_node(TargetEntry,
														 partial->aggref->args);
					Oid			argtype = linitial_oid(partial->aggref->aggargtypes);
					Oid			arrayoid = gp_partial_func("array_agg",
															ANYARRAYOID);
					Aggref	   *arrayagg;

					if (!OidIsValid(arrayoid))
					{
						return false;
					}
					arrayagg = makeNode(Aggref);
					arrayagg->aggkind = AGGKIND_NORMAL;
					arrayagg->aggfnoid = arrayoid;
					arrayagg->aggtype = get_func_rettype(arrayoid);
					arrayagg->args = list_make1(copyObject(arg));
					arrayagg->aggargtypes = list_make1_oid(argtype);
					arrayagg->aggdistinct = copyObject(partial->aggref->aggdistinct);
					arrayagg->aggorder = copyObject(partial->aggref->aggdistinct);
					arrayagg->aggcollid = exprCollation((Node *) arg->expr);
					tle = makeTargetEntry((Expr *) arrayagg, partial->pos,
										  psprintf("gp_p%u", partial->pos), false);
					remote->targetList = lappend(remote->targetList, tle);
					p++;
					continue;
				}
				tle = makeTargetEntry((Expr *) copyObject(partial->aggref),
									  partial->pos,
									  psprintf("gp_p%u", partial->pos), false);
				remote->targetList = lappend(remote->targetList, tle);
				p++;
				continue;
			}
			foreach(la, state.avgs)
			{
				pa = lfirst(la);

				if (pa->pos_sum == p)
					break;
				pa = NULL;
			}
			if (pa != NULL)
			{
				tle = makeTargetEntry((Expr *) copyObject(pa->sum), pa->pos_sum,
									  psprintf("gp_p%u", pa->pos_sum), false);
				remote->targetList = lappend(remote->targetList, tle);
				tle = makeTargetEntry((Expr *) copyObject(pa->count),
									  pa->pos_count,
									  psprintf("gp_p%u", pa->pos_count), false);
				remote->targetList = lappend(remote->targetList, tle);
				p += 2;
				continue;
			}
			tle = gp_slice_selfjoin_const_at(consts, state.npos, p);
			if (tle == NULL)
			{
				return false;
			}
			tle = makeTargetEntry((Expr *) copyObject(tle->expr), p,
								  psprintf("gp_c%u", p - state.npos), false);
			remote->targetList = lappend(remote->targetList, tle);
			p++;
		}
		remote->havingQual = NULL;
		remote->sortClause = NIL;
		remote->limitCount = NULL;
		remote->limitOffset = NULL;

		/* The rows of a broken move keep out of the partials */
		partsql = pg_get_querydef(gp_slice_time_copy(remote), false);
		own = gp_slice_own_sql(remote);
		if (own != NULL)
			partsql = psprintf("%s %s %s", partsql,
							   remote->jointree->quals != NULL ? "AND" : "WHERE",
							   own);
	}

	/*
	 * The marker: every segment computes the partials of the groups the
	 * hash of the column the join pairs by assigns to the asking segment.
	 * The query without pairing columns takes the partials whole: every
	 * segment answers the whole of it, and the pull reads the answer of
	 * one of them alone
	 */
	if (pairposs == NIL)
	{
		initStringInfo(&marker);
		appendStringInfo(&marker, "SELECT * FROM (%s) AS gp_partial",
						 partsql);
	}
	else
	{
		if (pairkeys == NIL || list_length(pairkeys) != list_length(pairposs))
		{
			return false;
		}
		initStringInfo(&bucketkeys);
		foreach_int(pairkey, pairkeys)
			appendStringInfo(&bucketkeys, "%sgp_k%u",
							 bucketkeys.len > 0 ? ", " : "", pairkey);
		initStringInfo(&marker);
		appendStringInfo(&marker,
						 "SELECT * FROM (%s) AS gp_partial WHERE (%s)"
						 "[gp.bucket(%d, %s) + 1] OPERATOR(pg_catalog.=) "
						 "(SELECT current_setting('gp.requester_segment')::int4)",
						 partsql, map.data, policy.nbuckets, bucketkeys.data);
	}
	planned = gp_fragment_plan_nosort(marker.data);

	/*
	 * A definition without the columns its rows move by answers the same
	 * rows to every reader: the peer spools the answer under the key of
	 * the canonical SQL, and the repeated executions of one definition of
	 * one statement read it
	 */
	if (pairposs == NIL)
		planned = gp_def_wrap(marker.data, planned);

	/*
	 * The combine query of every segment over the partials of all of them:
	 * the columns of the answer of the branch, the groups whose hash of the
	 * pairing column lands on the segment
	 */
	initStringInfo(&keys);
	initStringInfo(&items);
	initStringInfo(&defs);
	for (p = 1; p <= nkeys; p++)
	{
		TargetEntry *gtle = get_sortgroupclause_tle(list_nth_node(SortGroupClause,
																 raw->groupClause,
																 p - 1),
													raw->targetList);
		const char *name = quote_identifier(psprintf("gp_k%u", p));

		appendStringInfo(&keys, "%s%s", keys.len > 0 ? ", " : "", name);
		appendStringInfo(&defs, "%s%s %s", defs.len > 0 ? ", " : "", name,
						 format_type_with_typemod(exprType((Node *) gtle->expr),
												  exprTypmod((Node *) gtle->expr)));
	}
	for (p = nkeys + 1; p <= ntotal;)
	{
		GpPartialAgg *partial = NULL;
		GpPartialAvg *pa = NULL;
		TargetEntry *constle;
		const char *name;

		foreach(la, state.aggs)
		{
			partial = lfirst(la);

			if (partial->pos == p)
				break;
			partial = NULL;
		}
		if (partial != NULL)
		{
			Aggref	   *aggref = partial->aggref;

			name = quote_identifier(psprintf("gp_p%u", partial->pos));
			if (partial->isdistinct)
				appendStringInfo(&defs, "%s%s %s", defs.len > 0 ? ", " : "", name,
								 format_type_be(get_array_type(
									 linitial_oid(aggref->aggargtypes))));
			else
				appendStringInfo(&defs, "%s%s %s", defs.len > 0 ? ", " : "", name,
								 format_type_be(aggref->aggtype));
			p++;
			continue;
		}
		foreach(la, state.avgs)
		{
			pa = lfirst(la);

			if (pa->pos_sum == p)
				break;
			pa = NULL;
		}
		if (pa != NULL)
		{
			appendStringInfo(&defs, "%s%s %s", defs.len > 0 ? ", " : "",
							 quote_identifier(psprintf("gp_p%u", pa->pos_sum)),
							 format_type_be(exprType((Node *) pa->sum)));
			appendStringInfo(&defs, "%s%s %s", defs.len > 0 ? ", " : "",
							 quote_identifier(psprintf("gp_p%u", pa->pos_count)),
							 format_type_be(exprType((Node *) pa->count)));
			p += 2;
			continue;
		}
		constle = gp_slice_selfjoin_const_at(consts, state.npos, p);
		if (constle == NULL)
		{
			return false;
		}
		appendStringInfo(&defs, "%s%s %s", defs.len > 0 ? ", " : "",
						 quote_identifier(psprintf("gp_c%u", p - state.npos)),
						 format_type_with_typemod(((Const *) constle->expr)->consttype,
												  ((Const *) constle->expr)->consttypmod));
		/*
		 * The constant is a column of the answer of the partials here, and
		 * the grouping reads it as one: every row of a group carries the
		 * same value of it
		 */
		appendStringInfo(&keys, "%s%s", keys.len > 0 ? ", " : "",
						 quote_identifier(psprintf("gp_c%u", p - state.npos)));
		p++;
	}

	/* The answer of the branch, in the order of the columns of the CTE */
	foreach(lc, raw->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Node	   *expr = (Node *) tle->expr;
		const char *alias = quote_identifier(strVal(list_nth(colnames,
															 tle->resno - 1)));
		char	   *item = NULL;

		if (tle->ressortgroupref != 0)
		{
			k = 0;
			foreach(la, raw->groupClause)
			{
				k++;
				if (get_sortgroupclause_tle(lfirst_node(SortGroupClause, la),
											raw->targetList) == tle)
				{
					item = psprintf("gp_k%u", k);
					break;
				}
			}
		}
		else if (IsA(expr, Const))
		{
			foreach(la, consts)
			{
				if (lfirst(la) == tle)
				{
					item = psprintf("gp_c%u", foreach_current_index(la) + 1);
					break;
				}
			}
		}
		else if (IsA(expr, Aggref))
		{
			foreach(la, state.aggs)
			{
				GpPartialAgg *partial = lfirst(la);

				if (equal(partial->aggref, expr))
				{
					const char *proname = get_func_name(partial->aggref->aggfnoid);
					char	   *name = psprintf("gp_p%u", partial->pos);

					if (partial->isdistinct)
					{
						/*
						 * The answer finishes the distinct aggregate over the
						 * values of the arrays of every segment: the rows of
						 * the peers must not mix with the values, so the
						 * values ride in a subquery of their own, grouped by
						 * the keys of the group when the branches group
						 */
						Oid			argtype = linitial_oid(partial->aggref->aggargtypes);
						Oid			sigtype = strcmp(proname, "count") == 0 ?
							ANYOID : argtype;
						Oid			comboid = gp_partial_func(proname, sigtype);
						Oid			combtype;
						const char *combine;

						if (!OidIsValid(comboid))
						{
							return false;
						}
						combtype = get_func_rettype(comboid);
						combine = combtype != partial->aggref->aggtype ?
							psprintf("::%s",
										 format_type_be(partial->aggref->aggtype)) : "";
						if (nkeys == 0)
							item = psprintf("(SELECT %s(DISTINCT v)%s FROM "
											"(SELECT unnest(gp_two_phase.gp_p%u) "
											"AS v FROM gp.peer_query(%s, %d) AS "
											"gp_two_phase(%s)) AS gp_z)",
											proname, combine, partial->pos,
											quote_literal_cstr(planned), (int) est,
											defs.data);
						else
						{
							StringInfoData kq;
							int			ki;

							initStringInfo(&kq);
							for (ki = 1; ki <= nkeys; ki++)
								appendStringInfo(&kq, "%sp.gp_k%d OPERATOR(pg_catalog.=) "
												 "gp_two_phase.gp_k%d",
											 ki > 1 ? " AND " : "", ki, ki);
							item = psprintf("(SELECT %s(DISTINCT v)%s FROM "
											"(SELECT unnest(p.gp_p%u) AS v "
											"FROM gp_two_phase p WHERE %s) "
											"AS gp_z)",
											proname, combine, partial->pos, kq.data);
						}
					}
					else if (partial->iscount || strcmp(proname, "sum") == 0)
					{
						Oid			sumoid = gp_partial_func("sum",
															 partial->aggref->aggtype);
						Oid			combtype;
						const char *combine;

						if (!OidIsValid(sumoid))
						{
							return false;
						}
						combtype = get_func_rettype(sumoid);
						combine = combtype != partial->aggref->aggtype ?
							psprintf("::%s",
									 format_type_be(partial->aggref->aggtype)) : "";
						item = psprintf("sum(%s)%s", quote_identifier(name),
										combine);
					}
					else
						item = psprintf("%s(%s)", proname,
										quote_identifier(name));
					break;
				}
			}
			if (item == NULL)
			{
				foreach(la, state.avgs)
				{
					GpPartialAvg *pa = lfirst(la);

					if (equal(pa->aggref, expr))
					{
						StringInfoData avg;

						initStringInfo(&avg);
						if (!gp_slice_selfjoin_avg_sql(&avg, pa))
						{
							return false;
						}
						item = avg.data;
						break;
					}
				}
			}
			if (item == NULL)
			{
				return false;
			}
		}
		if (item == NULL)
		{
			return false;
		}
		appendStringInfo(&items, "%s%s AS %s", items.len > 0 ? ", " : "",
						 item, alias);
	}
	/*
	 * The answer pairs by the buckets of the pairing columns, and the
	 * groups of one segment alone stay.  The answer without pairing
	 * columns keeps the groups of the whole: the pull reads the answer of
	 * the one segment the fragment runs on.  The branches without keys of
	 * their grouping answer one group alone, and no grouping reads the
	 * partials of all of them
	 */
	if (pairposs == NIL && nkeys == 0)
		appendStringInfo(sql,
						 "SELECT %s FROM gp.peer_query(%s, %d) AS "
						 "gp_two_phase(%s)",
						 items.data, quote_literal_cstr(planned), (int) est,
						 defs.data);
	else if (pairposs == NIL)
		appendStringInfo(sql,
						 "SELECT %s FROM gp.peer_query(%s, %d) AS "
						 "gp_two_phase(%s) GROUP BY %s",
						 items.data, quote_literal_cstr(planned), (int) est,
						 defs.data, keys.data);
	else
		appendStringInfo(sql,
						 "SELECT %s FROM gp.peer_query(%s, %d) AS "
						 "gp_two_phase(%s) GROUP BY %s HAVING (%s)"
						 "[gp.bucket(%d, %s) + 1] OPERATOR(pg_catalog.=) "
						 "current_setting('gp.segment_id')::int4",
						 items.data, quote_literal_cstr(planned), (int) est,
						 defs.data, keys.data, map.data, policy.nbuckets,
						 bucketkeys.data);
	return true;
}

/*
 * Whether the query is a self-join of one CTE the segments answer whole,
 * and what it needs: the references of the FROM, the column they pair by,
 * the branches of the body, the names of the columns of the answer.  The
 * plan phase repeats this analysis on the copy the query phase returns
 */
static bool
gp_slice_selfjoin_analyze(Query *parse, List **branches_p, Query **body_p,
						  CommonTableExpr **cte_p, int *pairpos_p,
						  List **colnames_p, bool *union_p)
{
	GpSelfjoinAtoms atoms;
	CommonTableExpr *cte;
	Query	   *body;
	List	   *refs = NIL;
	List	   *branches = NIL;
	List	   *colnames;
	Oid			pairtype = InvalidOid;
	int			arity = 0;
	int			pairpos;
	bool		union_body;
	ListCell   *lc;

	*branches_p = NIL;
	*body_p = NULL;
	*cte_p = NULL;
	*pairpos_p = 0;
	*colnames_p = NIL;
	*union_p = false;
	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		list_length(parse->cteList) != 1 || parse->hasSubLinks ||
		parse->hasWindowFuncs || parse->hasAggs || parse->hasTargetSRFs ||
		parse->hasRowSecurity || parse->setOperations != NULL ||
		parse->groupingSets != NIL || parse->distinctClause != NIL ||
		parse->rowMarks != NIL || parse->groupClause != NIL ||
		parse->jointree == NULL || !IsA(parse->jointree, FromExpr))
		return false;

	/*
	 * The FROM reads one CTE, two references of it or more, and nothing
	 * else: the leaves of the tree of the FROM, inner or outer joins
	 * between them
	 */
	{
		List	   *quals = NIL;
		ListCell   *lq;

		foreach(lc, parse->jointree->fromlist)
			gp_slice_selfjoin_leaves(lfirst(lc), &refs, &quals);
		foreach(lc, refs)
		{
			RangeTblEntry *rte = rt_fetch(lfirst_int(lc), parse->rtable);

			if (rte->rtekind != RTE_CTE || rte->lateral ||
				rte->self_reference || rte->ctelevelsup != 0)
				return false;
		}
		if (parse->jointree->quals != NULL)
			quals = lappend(quals, parse->jointree->quals);

		/* The column the references pair by */
		atoms.refs = refs;
		atoms.atoms = NIL;
		foreach(lq, quals)
			gp_slice_selfjoin_atoms(lfirst(lq), &atoms);
	}
	if (list_length(refs) < 2)
		return false;
	cte = list_nth_node(CommonTableExpr, parse->cteList, 0);
	foreach_int(rti, refs)
	{
		RangeTblEntry *rte = rt_fetch(rti, parse->rtable);

		if (strcmp(rte->ctename, cte->ctename) != 0)
			return false;
	}
	if (cte->cterecursive)
		return false;
	body = castNode(Query, cte->ctequery);
	if (body->commandType != CMD_SELECT)
		return false;

	/* The branches of the body: a UNION ALL of them, or the one body */
	union_body = body->setOperations != NULL;
	if (union_body)
	{
		if (!gp_slice_setop_all_union(body->setOperations))
			return false;
		branches = gp_slice_union_branches_of(body, true, NIL, 0);
	}
	else
	{
		GpUnionBranch *branch = palloc0(sizeof(GpUnionBranch));

		branch->leaf_rti = 0;
		branch->nrtes = list_length(body->rtable);
		if (!body->hasSubLinks && (gp_slice_agg_query(body) != NULL ||
								   gp_slice_join_query(body) != NULL))
			branch->raw = gp_slice_query_copy(body);
		branches = lappend(branches, branch);
	}

	/* The names of the columns of the answer, one per column, all distinct */
	colnames = rt_fetch(linitial_int(refs), parse->rtable)->eref->colnames;
	foreach(lc, body->targetList)
		if (!lfirst_node(TargetEntry, lc)->resjunk)
			arity++;
	if (arity != list_length(colnames))
		return false;
	{
		int			gi;
		int			gj;

		for (gi = 0; gi < arity; gi++)
			for (gj = gi + 1; gj < arity; gj++)
				if (strcmp(strVal(list_nth(colnames, gi)),
						   strVal(list_nth(colnames, gj))) == 0)
				{
					return false;				}
	}

	pairpos = gp_slice_selfjoin_pairpos(refs, atoms.atoms);
	if (pairpos == 0 || pairpos > arity)
		return false;
	{
		TargetEntry *pairtle = list_nth(body->targetList, pairpos - 1);

		if (pairtle == NULL || pairtle->resjunk)
			return false;
		pairtype = exprType((Node *) pairtle->expr);
		if (!gp_slice_hashable(pairtype))
			return false;
	}

	/* Every branch answers, and pairs by a key of the very same type */
	foreach(lc, branches)
	{
		GpUnionBranch *branch = lfirst(lc);
		TargetEntry *pairtle;

		if (branch->raw == NULL ||
			!gp_slice_selfjoin_branch_ok(branch->raw, pairpos,
							false))
			return false;
		pairtle = list_nth(branch->raw->targetList, pairpos - 1);
		if (exprType((Node *) pairtle->expr) != pairtype)
			return false;
	}

	/*
	 * Nothing of the query that rides into the fragment verbatim answers
	 * differently on a segment
	 */
	{
		Oid			segment_fn;

		segment_fn = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
										  CStringGetDatum("gp.segment_id()")));
		if (parse->jointree->quals != NULL &&
			gp_partial_mutable_walker(parse->jointree->quals, &segment_fn))
			return false;
		foreach(lc, parse->targetList)
		{
			if (gp_partial_mutable_walker(
					(Node *) lfirst_node(TargetEntry, lc)->expr, &segment_fn))
				return false;
		}
	}
	if (gp_dispatch_in_xact())
		return false;
	*branches_p = branches;
	*body_p = body;
	*cte_p = cte;
	*pairpos_p = pairpos;
	*colnames_p = colnames;
	*union_p = union_body;
	return true;
}

/*
 * The query the segments answer whole: a self-join of one CTE, read two
 * times of the FROM or more and nothing else
 */
Query *
gp_slice_cte_selfjoin_query(Query *parse)
{
	List	   *branches;
	Query	   *body;
	CommonTableExpr *cte;
	List	   *colnames;
	int			pairpos;
	bool		union_body;


	if (!gp_slice_selfjoin_analyze(parse, &branches, &body, &cte, &pairpos,
								   &colnames, &union_body))
		return NULL;
	return gp_slice_query_copy(parse);
}

/*
 * The column of a branch the join pairs by, as a column of its table: the
 * broadcast of that table ships the rows of the asking segment's buckets
 * alone when the plan of the branch carries it.  A pair that is no plain
 * column of one table keeps no such condition
 */
static void
gp_slice_selfjoin_keep(Query *raw, int pairpos, Index *keep_rti,
					   AttrNumber *keep_attno)
{
	TargetEntry *pairtle;
	Node	   *pairexpr;
	int			pairkey = 0;
	int			k = 0;
	ListCell   *lc;

	*keep_rti = 0;
	*keep_attno = 0;
	foreach(lc, raw->groupClause)
	{
		TargetEntry *gtle = get_sortgroupclause_tle(lfirst_node(SortGroupClause,
																lc),
													raw->targetList);

		k++;
		if (gtle == list_nth(raw->targetList, pairpos - 1))
			pairkey = k;
	}
	if (pairkey == 0)
		return;
	pairtle = get_sortgroupclause_tle(list_nth_node(SortGroupClause,
													raw->groupClause,
													pairkey - 1),
									  raw->targetList);
	pairexpr = (Node *) pairtle->expr;
	if (IsA(pairexpr, Var) && ((Var *) pairexpr)->varattno > 0)
	{
		RangeTblEntry *group = rt_fetch(((Var *) pairexpr)->varno, raw->rtable);

		if (group->rtekind == RTE_GROUP &&
			((Var *) pairexpr)->varattno <= list_length(group->groupexprs))
			pairexpr = (Node *) list_nth(group->groupexprs,
										 ((Var *) pairexpr)->varattno - 1);
	}
	if (!IsA(pairexpr, Var) || ((Var *) pairexpr)->varattno <= 0 ||
		((Var *) pairexpr)->varlevelsup != 0)
		return;
	if (rt_fetch(((Var *) pairexpr)->varno, raw->rtable)->rtekind !=
		RTE_RELATION)
		return;
	*keep_rti = ((Var *) pairexpr)->varno;
	*keep_attno = ((Var *) pairexpr)->varattno;
}

/*
 * Replace the plan of a self-join of one CTE with one scan of the fragment:
 * every segment computes the CTE whole for the buckets the column the join
 * pairs by assigns to it and joins the shares there.  The sort and the
 * limit of the query stay on the coordinator
 */
bool
gp_slice_cte_selfjoin_plan(Query *original, PlannedStmt *stmt)
{
	List	   *branches;
	Query	   *body;
	CommonTableExpr *cte;
	List	   *colnames;
	List	   *sqls = NIL;
	int			pairpos;
	bool		union_body;
	bool		saw_sort = false;
	bool		saw_limit = false;
	Plan	   *plan;
	Plan	   *parent = NULL;
	Plan	   *top;
	Plan	   *subplan;
	CustomScan *cscan;
	StringInfoData frag;
	int			base;
	int			offset;
	int			i = 0;
	ListCell   *lc;

	if (!gp_slice_selfjoin_analyze(original, &branches, &body, &cte, &pairpos,
								   &colnames, &union_body))
		return false;

	/* The chain above the join: limits, then a sort, then the join */
	plan = stmt->planTree;
	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit)))
	{
		if (IsA(plan, Sort))
		{
			saw_sort = true;
		}
		else
		{
			if (saw_sort)
				return false;
			if (!saw_limit)
				parent = plan;
			saw_limit = true;
		}
		plan = plan->lefttree;
	}
	if (plan == NULL)
		return false;
	if (saw_limit != (original->limitCount != NULL ||
					  original->limitOffset != NULL))
		return false;
	if (saw_sort != (original->sortClause != NIL))
		return false;

	/* The plan of the body, the one subplan the scans of the CTE read */
	{
		List	   *ids = NIL;

		gp_slice_cte_scan_ids(stmt->planTree, &ids);
		if (list_length(ids) != 1 || linitial_int(ids) != 1 ||
			list_length(stmt->subplans) < 1)
			return false;
		subplan = linitial(stmt->subplans);
	}

	/*
	 * The plans of the branches: of a UNION ALL an append below the sort of
	 * the body, of one body the plan itself.  The entries of the level of
	 * the body stand in the range table of the statement behind the entries
	 * of the query; of a union the copy of the leftmost leaf belongs to the
	 * level as well
	 */
	while (subplan != NULL && (IsA(subplan, Sort) || IsA(subplan, Limit) ||
							   IsA(subplan, Result)))
		subplan = subplan->lefttree;
	if (subplan == NULL)
		return false;
	if (union_body && (!IsA(subplan, Append) ||
					   list_length(((Append *) subplan)->appendplans) !=
					   list_length(branches)))
		return false;
	base = list_length(original->rtable);

	/*
	 * The place of the branches in the range table of the statement: the
	 * appendrel of a flattened union names the base of the level, the way
	 * the machinery of the unions finds it, and the entries of the first
	 * branch prove it.  A union the planner plans as a set operation has
	 * no appendrel, and the fragments of its branches wait for the rewrite
	 * of their own place in the range table
	 */
	if (union_body)
	{
		GpUnionBranch *first = linitial(branches);
		ListCell   *lap;
		bool		found = false;

		offset = 0;
		foreach(lap, stmt->appendRelations)
		{
			AppendRelInfo *appinfo = lfirst_node(AppendRelInfo, lap);
			List	   *children = NIL;
			bool		ok = true;
			int			k = 0;
			RangeTblEntry *lvlrte;
			ListCell   *lch;

			if (appinfo->parent_relid - first->leaf_rti < base ||
				appinfo->parent_relid > list_length(stmt->rtable))
				continue;
			lvlrte = rt_fetch(appinfo->parent_relid, stmt->rtable);
			if (lvlrte->rtekind != RTE_SUBQUERY || !lvlrte->inh)
				continue;
			foreach(lch, stmt->appendRelations)
			{
				AppendRelInfo *child = lfirst_node(AppendRelInfo, lch);

				if (child->parent_relid == appinfo->parent_relid)
					children = lappend_int(children, child->child_relid);
			}
			if (list_length(children) != list_length(branches))
				continue;
			foreach(lch, children)
			{
				GpUnionBranch *branch = list_nth(branches, k);

				k++;
				if (k > 1 && lfirst_int(lch) != (appinfo->parent_relid -
												 first->leaf_rti) +
													   branch->leaf_rti)
				{
					ok = false;
					break;
				}
			}
			if (!ok)
				continue;
			if (first->raw != NULL &&
				!gp_slice_union_branch_block(first->raw, stmt,
											 appinfo->parent_relid -
											 first->leaf_rti +
											 list_length(body->rtable) + 1,
											 first->nrtes))
				continue;
			base = appinfo->parent_relid - first->leaf_rti;
			offset = base + list_length(body->rtable) + 1;
			found = true;
			break;
		}
		if (!found)
			return false;
	}
	else
		offset = base;

	/*
	 * Every branch moves to the entries of the statement, the planner of
	 * the coordinator answers it in the form of a partial aggregate, and
	 * the SQL of the branch assembles around that answer
	 */
	if (union_body)
	{
		foreach_ptr(Plan, child, ((Append *) subplan)->appendplans)
		{
			GpUnionBranch *branch = list_nth(branches, i);
			PlannedStmt sub;
			Query	   *cand;
			Query	   *sqlq;
			Plan	   *agg;
			bool		done = false;
			double		est;
			AttrNumber	keep_attno;
			Index		keep_rti;
			StringInfoData sql;

			if (!gp_slice_union_branch_block(branch->raw, stmt, offset,
											 branch->nrtes))
				return false;
			gp_slice_union_remap(branch->raw, stmt, offset);
				gp_slice_selfjoin_keep(branch->raw, pairpos, &keep_rti,
								   &keep_attno);
			offset += branch->nrtes;

			memcpy(&sub, stmt, sizeof(PlannedStmt));
			sub.planTree = copyObject(child);
			cand = gp_slice_agg_query(branch->raw);
			if (cand != NULL)
			{
				done = gp_slice_agg_plan(cand, branch->raw, &sub);
				sqlq = branch->raw;
			}
			if (!done)
			{
				cand = gp_slice_join_query(branch->raw);
				if (cand != NULL)
				{
					gp_slice_machinery_rides = true;
					done = gp_slice_join_plan(cand, &sub, keep_rti,
								 keep_attno);
					gp_slice_machinery_rides = false;

					/*
					 * The machinery of the join writes the marks of the
					 * motions into the copy of the detection, and the SQL of
					 * the branch reads them there
					 */
					sqlq = cand;
				}
			}
			if (!done)
				return false;
			agg = sub.planTree;
			if (!IsA(agg, Agg) || agg->lefttree == NULL ||
				!IsA(agg->lefttree, CustomScan) ||
				((CustomScan *) agg->lefttree)->methods != &gp_slice_plan_methods)
				return false;
			initStringInfo(&sql);

			/*
			 * The rows of the pull: the estimate of the branch itself,
			 * counted by default selectivities, runs to units where the
			 * answer counts in hundred-thousands, and a pull estimated at
			 * units makes the planner of the segment join the references in
			 * nested loops and the plans of the markers sort aggregates,
			 * whose sort swallows a cancel for its whole length.  The floor
			 * keeps the hash paths
			 */
			est = ((Agg *) agg)->plan.plan_rows;
			if (est < 100000)
				est = 100000;
			if (!gp_slice_selfjoin_branch_sql(sqlq, list_make1_int(pairpos),
											  colnames, est, false, &sql))
				return false;
			sqls = lappend(sqls, sql.data);
			i++;
		}
	}
	else
	{
		GpUnionBranch *branch = linitial(branches);
		PlannedStmt sub;
		Query	   *cand;
		Query	   *sqlq;
		Plan	   *agg;
		bool		done = false;
		double		est;
		AttrNumber	keep_attno;
		Index		keep_rti;
		StringInfoData sql;

		if (!gp_slice_union_branch_block(branch->raw, stmt, offset,
										 branch->nrtes))
			return false;
		gp_slice_union_remap(branch->raw, stmt, offset);
			gp_slice_selfjoin_keep(branch->raw, pairpos, &keep_rti,
							   &keep_attno);

		memcpy(&sub, stmt, sizeof(PlannedStmt));
		sub.planTree = copyObject(subplan);
		cand = gp_slice_agg_query(branch->raw);
		if (cand != NULL)
		{
			done = gp_slice_agg_plan(cand, branch->raw, &sub);
			sqlq = branch->raw;
		}
		if (!done)
		{
			cand = gp_slice_join_query(branch->raw);
			if (cand != NULL)
			{
				gp_slice_machinery_rides = true;
				done = gp_slice_join_plan(cand, &sub, keep_rti,
							 keep_attno);
				gp_slice_machinery_rides = false;

				/*
				 * The machinery of the join writes the marks of the motions
				 * into the copy of the detection, and the SQL of the branch
				 * reads them there
				 */
				sqlq = cand;
			}
		}
		if (!done)
			return false;
		agg = sub.planTree;
		if (!IsA(agg, Agg) || agg->lefttree == NULL ||
			!IsA(agg->lefttree, CustomScan) ||
			((CustomScan *) agg->lefttree)->methods != &gp_slice_plan_methods)
			return false;
		initStringInfo(&sql);
		est = ((Agg *) agg)->plan.plan_rows;
		if (est < 100000)
			est = 100000;
		if (!gp_slice_selfjoin_branch_sql(sqlq, list_make1_int(pairpos),
										  colnames, est, false, &sql))
			return false;
		sqls = lappend(sqls, sql.data);
	}

	/* The fragment: the CTE of the answers of the branches, then the query */
	/*
	 * The fragment opens by disabling the nested loops of the session: the
	 * estimates of the query run at the selectivities of the default, and
	 * a reference of the CTE estimated at a row makes the planner of the
	 * segment join the references in nested loops, whose inner scan reads
	 * the whole answer of the CTE per pair.  The setting lives in the
	 * transaction of the pull alone
	 */
	initStringInfo(&frag);
	appendStringInfo(&frag, "WITH %s AS (", quote_identifier(cte->ctename));
	i = 0;
	foreach(lc, sqls)
	{
		if (i++ > 0)
			appendStringInfoString(&frag, " UNION ALL ");
		appendStringInfoString(&frag, lfirst(lc));
	}
	appendStringInfoString(&frag, ") ");
	{
		Query	   *dep = copyObject(original);
		ListCell   *lt;

		dep->cteList = NIL;
		dep->sortClause = NIL;
		dep->limitCount = NULL;
		dep->limitOffset = NULL;

		{
			List	   *refs = NIL;
			List	   *refquals = NIL;

			foreach(lt, dep->jointree->fromlist)
				gp_slice_selfjoin_leaves(lfirst(lt), &refs, &refquals);
		/*
		 * The planner of the segment knows the size of a fragment function
		 * no better than a guess, and the conditions of the query settle on
		 * the scans of the CTE, whose selectivities run to nothing: a
		 * reference estimated at a row makes the join read the CTE in
		 * nested loops, and the rescan of the CTE reads its whole answer
		 * per pair.  Every reference reads the CTE behind a barrier, so
		 * the conditions stay with the join and the join pairs the shares
		 * in hashes
		 */
		foreach_int(rti, refs)
		{
			RangeTblEntry *ref = rt_fetch(rti, dep->rtable);
			RangeTblEntry *wrapper;
			RangeTblEntry *cter;
			RangeTblRef *refnode;
			Query	   *sub;
			List	   *tlist = NIL;
			int			ci = 0;

			if (ref->rtekind != RTE_CTE)
				continue;
			sub = makeNode(Query);
			sub->commandType = CMD_SELECT;
			cter = makeNode(RangeTblEntry);
			cter->rtekind = RTE_CTE;
			cter->ctename = ref->ctename;
			cter->eref = ref->eref;
			cter->inFromCl = true;
			sub->rtable = list_make1(cter);
			refnode = makeNode(RangeTblRef);
			refnode->rtindex = 1;
			sub->jointree = makeFromExpr(list_make1(refnode), NULL);
			for (ci = 0; ci < list_length(ref->eref->colnames); ci++)
			{
				Var		   *var = makeVar(1, ci + 1,
										  list_nth_oid(ref->coltypes, ci),
										  list_nth_int(ref->coltypmods, ci),
										  list_nth_oid(ref->colcollations, ci),
										  0);
				TargetEntry *tle = makeTargetEntry((Expr *) var, ci + 1,
												   strVal(list_nth(ref->eref->colnames,
																  ci)),
												   false);

				tlist = lappend(tlist, tle);
				}
			sub->targetList = tlist;
			sub->limitOffset = (Node *) makeConst(INT8OID, -1, InvalidOid, 8,
												  Int64GetDatum(0), false, true);

			/* The reference reads the barrier under its own name */
			wrapper = makeNode(RangeTblEntry);
			wrapper->rtekind = RTE_SUBQUERY;
			wrapper->subquery = sub;
			wrapper->alias = ref->alias;
			wrapper->eref = ref->eref;
			wrapper->lateral = ref->lateral;
			wrapper->inFromCl = true;
			lfirst(list_nth_cell(dep->rtable, rti - 1)) = wrapper;
			}
		}
		foreach(lt, dep->targetList)
			lfirst_node(TargetEntry, lt)->resjunk = false;
		appendStringInfoString(&frag,
							   pg_get_querydef(gp_slice_time_copy(dep), false));
	}

	/* The scan of the fragment, with the columns of the answer */
	cscan = makeNode(CustomScan);
	{
		List	   *tlist = NIL;
		int			pos = 0;

		foreach(lc, original->targetList)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);
			Var		   *var = makeVar(INDEX_VAR, ++pos,
									   exprType((Node *) tle->expr),
									   exprTypmod((Node *) tle->expr),
									   exprCollation((Node *) tle->expr), 0);

			tlist = lappend(tlist, makeTargetEntry((Expr *) var, tle->resno,
												   tle->resname, tle->resjunk));
		}
		cscan->scan.plan.targetlist = tlist;
	}
	cscan->custom_scan_tlist = copyObject(original->targetList);
	cscan->scan.plan.qual = NIL;
	cscan->scan.scanrelid = 0;
	cscan->scan.plan.startup_cost = plan->startup_cost;
	cscan->scan.plan.total_cost = plan->total_cost;
	cscan->scan.plan.plan_rows = plan->plan_rows;
	cscan->scan.plan.plan_width = plan->plan_width;
	cscan->custom_private = lappend(lappend(list_make4(makeString(frag.data),
													   makeBoolean(false),
													   makeBoolean(true),
													   makeBoolean(gp_slice_autonomous(original))),
											makeInteger(0)),
									makeString("SET LOCAL enable_nestloop = off"));
	cscan->methods = &gp_slice_plan_methods;
	top = &cscan->scan.plan;

	/* The order of the answers: the sort of the query, built over the scan */
	if (original->sortClause != NIL)
	{
		Sort	   *sort = makeNode(Sort);
		AttrNumber *colidx = palloc_array(AttrNumber,
										  list_length(original->sortClause));
		Oid		   *operators = palloc_array(Oid,
											  list_length(original->sortClause));
		Oid		   *collations = palloc_array(Oid,
											   list_length(original->sortClause));
		bool	   *nulls = palloc_array(bool,
										  list_length(original->sortClause));

		i = 0;
		foreach_node(SortGroupClause, sc, original->sortClause)
		{
			TargetEntry *tle = get_sortgroupclause_tle(sc, original->targetList);

			colidx[i] = tle->resno;
			operators[i] = sc->sortop;
			collations[i] = exprCollation((Node *) tle->expr);
			nulls[i] = sc->nulls_first;
			i++;
		}
		sort->numCols = i;
		sort->sortColIdx = colidx;
		sort->sortOperators = operators;
		sort->collations = collations;
		sort->nullsFirst = nulls;
		sort->plan.targetlist = copyObject(cscan->custom_scan_tlist);
		sort->plan.qual = NIL;
		sort->plan.lefttree = &cscan->scan.plan;
		sort->plan.startup_cost = cscan->scan.plan.startup_cost;
		sort->plan.total_cost = cscan->scan.plan.total_cost;
		sort->plan.plan_rows = cscan->scan.plan.plan_rows;
		sort->plan.plan_width = cscan->scan.plan.plan_width;
		top = &sort->plan;
	}

	if (parent != NULL)
		parent->lefttree = top;
	else
		stmt->planTree = top;
	stmt->parallelModeNeeded = false;
	return true;
}

/* One CTE of a join of the answers of aggregates, each the body of its own */
typedef struct GpCtemultiCte
{
	char	   *refname;		/* the name the answer carries in the fragment */
	Query	   *body;			/* the query of the body */
	List	   *branches;		/* the one body, as the machinery of unions reads it */
	List	   *pairposs;		/* the positions of the columns the join pairs by */
	List	   *pairtypes;		/* their types, in the same order */
	List	   *colnames;		/* the names of the columns of the answer */
	int			arity;			/* their count */
	char	   *sql;			/* the SQL of the two phases of the body */
} GpCtemultiCte;

/*

 * Whether the query pairs the answers of two aggregates or more, each the
 * body of its own CTE: the references of the FROM name those CTEs and
 * nothing else, the equalities pair one column of them all, the column is
 * a key of the grouping of every body, and nothing of the query answers
 * differently on a segment.  The CTEs come back, one entry each
 */

/*
 * Whether the query pairs the answers of two aggregates or more, each the
 * body of its own CTE: the references of the FROM name those CTEs and
 * nothing else, the equalities pair one column of them all, the column is
 * a key of the grouping of every body, and nothing of the query answers
 * differently on a segment.  The CTEs come back, one entry each
 */

/*
 * Whether the query reads a CTE of an outer level, at any depth: the
 * rtables of the query and of every query inside it (the sublinks of a
 * having, the derived tables of the from) name the levels they were
 * written at, and a reference of an outer level breaks the standalone
 * plan of the query
 */
static bool
gp_slice_ctemulti_outer_cte_walker(Node *node, void *context)
{
	ListCell   *lc;

	if (node == NULL)
		return false;
	if (IsA(node, Query))
	{
		foreach(lc, ((Query *) node)->rtable)
		{
			RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

			if (rte->rtekind == RTE_CTE && rte->ctelevelsup != 0)
				return true;
		}
		return query_tree_walker((Query *) node,
								 gp_slice_ctemulti_outer_cte_walker,
								 context, 0);
	}
	return expression_tree_walker(node, gp_slice_ctemulti_outer_cte_walker,
								  context);
}

static bool
gp_slice_ctemulti_analyze(Query *parse, List **ctes_p)
{
	List	   *ctes = NIL;
	List	   *refs = NIL;
	List	   *quals = NIL;
	GpSelfjoinAtoms atoms;
	List	   *pairposs = NIL;
	List	   *pairtypes = NIL;
	FromExpr  *from;
	List	   *rtable;
	int			depth;
	ListCell   *lc;
	ListCell   *lq;

	*ctes_p = NIL;
	if (!IsUnderPostmaster || parse->commandType != CMD_SELECT ||
		parse->hasSubLinks ||
		parse->hasWindowFuncs || parse->hasTargetSRFs ||
		parse->hasRowSecurity || parse->setOperations != NULL ||
		parse->groupingSets != NIL || parse->distinctClause != NIL ||
		parse->rowMarks != NIL || parse->groupClause != NIL ||
		(parse->hasAggs && parse->sortClause != NIL) ||
		parse->jointree == NULL || !IsA(parse->jointree, FromExpr))
		return false;

	/*
	 * The FROM reads the CTEs of the list, one reference each or more, and
	 * nothing else: the leaves of the tree of the FROM, inner or outer
	 * joins between them.  The join can live behind a plain wrapper, so
	 * the references read the range table of the level it lives on
	 */
	from = gp_slice_selfjoin_from(parse, &rtable, &depth);
	foreach(lc, from->fromlist)
		gp_slice_selfjoin_leaves(lfirst(lc), &refs, &quals);
	if (refs == NIL)
		{
			return false;		}

	foreach(lc, refs)
	{
		RangeTblEntry *rte = rt_fetch(lfirst_int(lc), rtable);

		if (rte->rtekind != RTE_CTE && rte->rtekind != RTE_SUBQUERY)
		{
			return false;
		}

		/*
		 * A CTE of the list sits the wrappers opened above the join: the
		 * reference reads the list of the query itself, and no list of a
		 * level between them
		 */
		if (rte->lateral || (rte->rtekind == RTE_CTE &&
			(rte->self_reference || rte->ctelevelsup != depth)))
		{
			return false;
		}
	}
	if (from->quals != NULL)
		quals = lappend(quals, from->quals);

	/*
	 * The aggregate of the query rides above the join of two answers and
	 * more: one reference with an aggregate of its own is the shape other
	 * machineries place, and the machinery of the pairs reads nothing of it
	 */
	if (parse->hasAggs && list_length(refs) < 2)
		return false;

	/*
	 * The columns the references pair by: every equality pairs the same
	 * column of the two answers, every reference pairs by all the columns
	 * and none else, and the equalities connect the references in one
	 * group, so the buckets of the hashes of the columns name the segment
	 * every pair meets on
	 */
	atoms.refs = refs;
	atoms.atoms = NIL;
	foreach(lq, quals)
		gp_slice_selfjoin_atoms(lfirst(lq), &atoms);
	if (atoms.atoms != NIL)
	{
		List	   *positions = NIL;
		List	   *visited = NIL;
		bool		grew = true;
		ListCell   *la;

		foreach(la, atoms.atoms)
		{
			GpSelfjoinAtom *atom = lfirst(la);

			if (atom->attno1 != atom->attno2)
			{
				return false;
			}
			if (!list_member_int(positions, atom->attno1))
				positions = lappend_int(positions, atom->attno1);
		}
		{
			int			total = list_length(positions);
			int		   *arr = palloc_array(int, total);
			int			a;
			int			b;

			for (a = 0; a < total; a++)
				arr[a] = list_nth_int(positions, a);
			for (a = 1; a < total; a++)
			{
				int			key = arr[a];

				for (b = a - 1; b >= 0 && arr[b] > key; b--)
					arr[b + 1] = arr[b];
				arr[b + 1] = key;
			}
			positions = NIL;
			for (a = 0; a < total; a++)
				positions = lappend_int(positions, arr[a]);
		}
		foreach_int(rti, refs)
		{
			List	   *mine = NIL;
			ListCell   *lb;

			foreach(lb, atoms.atoms)
			{
				GpSelfjoinAtom *atom = lfirst(lb);

				if (atom->rti1 == rti && !list_member_int(mine, atom->attno1))
					mine = lappend_int(mine, atom->attno1);
				if (atom->rti2 == rti && !list_member_int(mine, atom->attno2))
					mine = lappend_int(mine, atom->attno2);
			}
			if (list_length(mine) != list_length(positions))
				return false;
			foreach_int(pos, positions)
				if (!list_member_int(mine, pos))
				{
					return false;				}
		}
		visited = list_make1_int(linitial_int(refs));
		while (grew)
		{
			grew = false;
			foreach(la, atoms.atoms)
			{
				GpSelfjoinAtom *atom = lfirst(la);
				bool		a = list_member_int(visited, atom->rti1);
				bool		b = list_member_int(visited, atom->rti2);

				if (a != b)
				{
					visited = list_append_unique_int(visited,
													 a ? atom->rti2 : atom->rti1);
					grew = true;
				}
			}
		}
		if (list_length(visited) != list_length(refs))
			return false;
		pairposs = positions;
	}

	/*
	 * The bodies of the references: the query of a CTE, or the query of a
	 * derived table the rewriter has not inlined.  Each answers one
	 * branch: an aggregate above a join or a table, no unions, no
	 * recursion
	 */
	foreach_int(rti, refs)
	{
		RangeTblEntry *rte = rt_fetch(rti, rtable);
		GpCtemultiCte *m;
		GpUnionBranch *branch;
		Query	   *body;
		int			arity = 0;
		int			gi;
		int			gj;
		ListCell   *lt;

		m = palloc0(sizeof(GpCtemultiCte));
		if (rte->rtekind == RTE_CTE)
		{
			CommonTableExpr *cte = NULL;
			ListCell   *lc_cte;

			foreach(lc_cte, parse->cteList)
			{
				CommonTableExpr *candidate = lfirst_node(CommonTableExpr,
														 lc_cte);

				if (strcmp(candidate->ctename, rte->ctename) == 0)
				{
					cte = candidate;
					break;
				}
			}
			if (cte == NULL || cte->cterecursive)
			{
				{
				{
					return false;				}
				}
			}
			body = castNode(Query, cte->ctequery);
			m->refname = pstrdup(cte->ctename);
		}
		else if (rte->rtekind == RTE_SUBQUERY)
		{
			body = rte->subquery;
			/*
			 * A reference the rewriter has built carries no name of its
			 * own, as the inlined body of a CTE: the fragment names the
			 * answer by the place of the reference
			 */
			if (rte->eref != NULL && rte->eref->aliasname != NULL)
				m->refname = pstrdup(rte->eref->aliasname);
			else
				m->refname = psprintf("ref%d", rti);
		}
		else
			return false;
		if (body == NULL || body->commandType != CMD_SELECT ||
			body->setOperations != NULL)
			{
				return false;			}

		/*
		 * The body reads no CTE of the list its reference rides in: the plan
		 * of the body stands apart, and the levels of the CTEs of the query
		 * do not live there.  The walk takes the sublinks and the derived
		 * tables with it: the subselect of a having keeps the levels of the
		 * query it was written at, and the plan of the body apart breaks on
		 * it (the having of query23's best reads max of the same list)
		 *
		 * A body that reads other CTEs of the list is a chain.  The shapes
		 * the older machines answer stay theirs: the walk refuses only the
		 * chains they do not take, and those flatten — every reference of
		 * the body to a CTE of the list becomes a subquery that carries the
		 * body of that CTE, the chain folds into the body, and the segment
		 * materializes the inner answer once for its own share (a shared
		 * scan of its own)
		 */
		if (gp_slice_ctemulti_outer_cte_walker((Node *) body, NULL) &&
			(body->hasAggs || body->groupClause != NIL))
		{
			bool		flattened = false;

			foreach_node(RangeTblEntry, brte, body->rtable)
			{
				CommonTableExpr *ref = NULL;
				ListCell   *lc_cte;

				if (brte->rtekind != RTE_CTE || brte->ctelevelsup != 1 ||
					brte->ctename == NULL)
					continue;
				foreach(lc_cte, parse->cteList)
				{
					CommonTableExpr *candidate = lfirst_node(CommonTableExpr,
															 lc_cte);

					if (strcmp(candidate->ctename, brte->ctename) == 0)
					{
						ref = candidate;
						break;
					}
				}
				if (ref == NULL || ref->cterecursive ||
					!IsA(ref->ctequery, Query))
					continue;
				brte->rtekind = RTE_SUBQUERY;
				brte->subquery = (Query *) copyObject(ref->ctequery);
				flattened = true;
			}
			if (!flattened ||
				gp_slice_ctemulti_outer_cte_walker((Node *) body, NULL))
				return false;
		}
		m->body = body;
		branch = palloc0(sizeof(GpUnionBranch));
		branch->leaf_rti = 0;
		branch->nrtes = list_length(body->rtable);
		if (body->hasAggs || body->groupClause != NIL)
			branch->raw = gp_slice_query_copy(body);
		m->branches = list_make1(branch);

		/* The names of the columns of the answer, one per column, all distinct */
		m->colnames = rte->eref->colnames;
		foreach(lt, body->targetList)
			if (!lfirst_node(TargetEntry, lt)->resjunk)
				arity++;
		if (arity != list_length(m->colnames))
		{
			{
			{
				return false;			}
			}
		}
		for (gi = 0; gi < arity; gi++)
			for (gj = gi + 1; gj < arity; gj++)
				if (strcmp(strVal(list_nth(m->colnames, gi)),
						   strVal(list_nth(m->colnames, gj))) == 0)
					{
					{
						return false;					}
		}
		m->arity = arity;
		m->pairposs = pairposs;

		/*
		 * The body answers the fragment: when the query pairs the answers,
		 * every column the join pairs by is a key of the grouping of it,
		 * and the types of the columns all the bodies share
		 */
		if (branch->raw == NULL)
		{
			{
			{
				return false;			}
			}
		}
		if (pairposs != NIL)
		{
			foreach_int(pos, pairposs)
			{
				Oid			type;

				if (pos > arity)
				{
					{
					return false;					}
				}
				if (!gp_slice_selfjoin_branch_ok(branch->raw, pos,
							true))
					{
						return false;					}
				type = exprType((Node *) castNode(TargetEntry,
										 list_nth(branch->raw->targetList,
													  pos - 1))->expr);
				if (!gp_slice_hashable(type))
				{
					{
					return false;					}
				}
				m->pairtypes = lappend_oid(m->pairtypes, type);
			}
			if (pairtypes == NIL)
				pairtypes = m->pairtypes;
			else if (!equal(pairtypes, m->pairtypes))
				{
				{
					return false;
				}
			}
		}
		ctes = lappend(ctes, m);
	}

	/* Nothing of the query that rides into the fragment answers differently
	 * on a segment */
	{
		Oid			segment_fn;

		segment_fn = DatumGetObjectId(DirectFunctionCall1(regprocedurein,
										  CStringGetDatum("gp.segment_id()")));

		/*
		 * The condition of the query rides in the fragment too, and so do
		 * the conditions of no level of the walk: a function of the server
		 * in any of them answers differently on a segment
		 */
		if (parse->jointree->quals != NULL &&
			gp_partial_mutable_walker(parse->jointree->quals, &segment_fn))
			{
				return false;			}
		if (from->quals != NULL && from != parse->jointree &&
			gp_partial_mutable_walker(from->quals, &segment_fn))
			return false;
		foreach(lc, parse->targetList)
		{
			if (gp_partial_mutable_walker(
					(Node *) lfirst_node(TargetEntry, lc)->expr, &segment_fn))
			{
							return false;			}
		}
	}
	if (gp_dispatch_in_xact())
	{
		{
			return false;
		}
	}
	*ctes_p = ctes;
	return true;
}

/*
 * The query the segments answer whole: a join of the answers of two
 * aggregates or more, each the body of its own CTE
 */
Query *
gp_slice_ctemulti_query(Query *parse)
{
	List	   *ctes;

	if (!gp_slice_ctemulti_analyze(parse, &ctes))
	{
		return NULL;
	}
	return gp_slice_query_copy(parse);
}

/*
 * The same, for a branch of a union: only a join of the answers
 * pairs the rows on the segments, and a lone answer read by one
 * segment would aggregate its share alone
 */
Query *
gp_slice_ctemulti_join_query(Query *parse)
{
	List	   *ctes;
	ListCell   *lc;

	if (!gp_slice_ctemulti_analyze(parse, &ctes))
		return NULL;
	foreach(lc, ctes)
	{
		GpCtemultiCte *m = (GpCtemultiCte *) lfirst(lc);

		if (m->pairposs == NIL)
			return NULL;
	}
	return gp_slice_query_copy(parse);
}

/*
 * The aggregate of one table without grouping stands alone in the plan of
 * its branch: the segments answer it in the phases of the branch, and the
 * plan keeps the aggregate above the scan of the fragment for the estimate
 * of the branch to read
 */
static bool
gp_slice_ctemulti_solo_plan(PlannedStmt *sub)
{
	Plan       *plan = sub->planTree;
	Plan       *below;
	CustomScan *cscan;

	while (plan != NULL && !IsA(plan, Agg))
	{
		if (plan->righttree != NULL)
			return false;
		plan = plan->lefttree;
	}
	if (plan == NULL || plan->lefttree == NULL)
		return false;
	below = plan->lefttree;
	cscan = makeNode(CustomScan);
	cscan->scan.plan.targetlist = below->targetlist;
	cscan->scan.plan.qual = NIL;
	cscan->scan.scanrelid = 0;
	cscan->scan.plan.startup_cost = below->startup_cost;
	cscan->scan.plan.total_cost = below->total_cost;
	cscan->scan.plan.plan_rows = below->plan_rows;
	cscan->scan.plan.plan_width = below->plan_width;
	cscan->methods = &gp_slice_plan_methods;
	((Agg *) plan)->plan.lefttree = &cscan->scan.plan;
	return true;
}

/*
 * Whether the plan reads the place names of the scans of the machinery: a
 * var of the index place means the plan was built above the scans of the
 * slices, and no fragment of this machinery answers it
 */
static bool
gp_slice_has_index_var_walker(Node *node, void *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Var) && ((Var *) node)->varno == INDEX_VAR)
		return true;
	return expression_tree_walker(node, gp_slice_has_index_var_walker,
								  context);
}

/*
 * Replace the plan of a join of the answers of CTEs with one scan of the
 * fragment: every segment computes the answer of every CTE for the buckets
 * the column the join pairs by assigns to it and joins the shares there.
 * The sort and the limit of the query stay on the coordinator
 */
bool
gp_slice_ctemulti_plan(Query *original, PlannedStmt *stmt)
{
	List	   *ctes;
	bool		saw_sort = false;
	bool		saw_limit = false;
	Plan	   *plan;
	Plan	   *parent = NULL;
	Plan	   *top;
	CustomScan *cscan;
	StringInfoData frag;
	List	   *reftlist = NIL;
	int			entry = 0;
	int			i = 0;
	ListCell   *lc;

	if (!gp_slice_ctemulti_analyze(original, &ctes))
	{
		return false;
	}

	/* The chain above the join: limits, then a sort, then the join.  The
	 * aggregate of the query walks as well: the pairs the fragment answers
	 * are whole on the segments the buckets of the pairing name, and the
	 * aggregate of the coordinator rides above the scan of the fragment
	 */
	plan = stmt->planTree;
	while (plan != NULL && (IsA(plan, Sort) || IsA(plan, Limit) ||
							IsA(plan, IncrementalSort) ||
							(original->hasAggs && IsA(plan, Agg) &&
							 plan->righttree == NULL)))
	{
		if (IsA(plan, Sort) || IsA(plan, IncrementalSort))
			saw_sort = true;
		else if (!IsA(plan, Agg))
		{
			if (!saw_limit)
				parent = plan;
			saw_limit = true;
		}
		else
			parent = plan;
		plan = plan->lefttree;
	}
	if (plan == NULL)
		{
			return false;		}
	if (saw_limit != (original->limitCount != NULL ||
					  original->limitOffset != NULL))
		return false;

	/*
	 * The node of the sort rides above the join when the planner has not
	 * folded the sort of the query into its child: the machinery builds
	 * the sort over the scan itself, so a plan without the node of the
	 * sort answers too
	 */
	if (saw_sort && original->sortClause == NIL)
		return false;
	if (original->hasAggs &&
		gp_slice_has_index_var_walker((Node *) plan->targetlist, NULL))
	{

		/*
		 * The aggregate rides above the scan of the fragment, and the
		 * fragment answers the columns of the join by their own names: a
		 * join whose plan reads the scans the machinery placed below the
		 * CTEs of a rewrite by their place names the columns of another
		 * level, and the coordinator answers
		 */
		return false;
	}

	/*
	 * The SQL of every CTE: the body planned apart, the aggregate above the
	 * join in the two phases, the partials of the groups of one bucket
	 * alone
	 */
	foreach(lc, ctes)
	{
		GpCtemultiCte *m = lfirst(lc);
		GpUnionBranch *branch = linitial(m->branches);
		Query	   *cand;
		Query	   *sqlq;
		PlannedStmt *psub;
		PlannedStmt sub;
		Plan	   *agg;
		double		est;
		StringInfoData sql;

		psub = standard_planner(copyObject(branch->raw), NULL, 0, NULL, NULL);
		sub = *psub;
		cand = gp_slice_agg_query(branch->raw);
		if (cand == NULL && gp_slice_join_query(branch->raw) == NULL &&
			branch->raw->hasAggs)
			cand = branch->raw;	/* the aggregate of one table */
		if (cand != NULL)
		{
			if (!gp_slice_agg_plan(cand, branch->raw, &sub) &&
				!gp_slice_ctemulti_solo_plan(&sub))
			{
				return false;
			}
			sqlq = branch->raw;
		}
		else
		{
			cand = gp_slice_join_query(branch->raw);
			if (cand == NULL)
			{
				return false;
			}

			/*
			 * The whole of the arm answers the arm alone, and the join of
			 * the answers above reads the plan of every arm rooted in its
			 * own aggregate: the machinery of the join answers the arm the
			 * way the join machinery answers joins, and the whole of the
			 * arm keeps out while the pair machinery reads the arms
			 */
			gp_slice_machinery_rides = true;
			if (!gp_slice_join_plan(cand, &sub, 0, 0))
			{
				gp_slice_machinery_rides = false;
				return false;
			}
			gp_slice_machinery_rides = false;

			/*
			 * The machinery of the join writes the marks of the motions
			 * into the copy of the detection, and the SQL of the body reads
			 * them there
			 */
			sqlq = cand;
		}
		agg = sub.planTree;
		{
			Plan	   *walk = agg;

			/*
			 * The plan of the body roots in the grouping, and the scan of
			 * the slice rides under the chain of unary nodes the planner
			 * folds above it, sorts of a grouping among them.  The
			 * grouping node of a body without aggregates rides only under
			 * a join of two answers and more: a lone answer with a
			 * grouping of its own is the shape other machineries place
			 */
			if (!IsA(agg, Agg) &&
				(!IsA(agg, Group) || list_length(ctes) < 2))
			{
				return false;
			}
			while (walk != NULL && !IsA(walk, CustomScan) &&
				   walk->righttree == NULL)
				walk = walk->lefttree;
			if (walk == NULL || !IsA(walk, CustomScan) ||
				((CustomScan *) walk)->methods != &gp_slice_plan_methods)
			{
				return false;
			}
		}
		est = ((Agg *) agg)->plan.plan_rows;
		if (est < 100000)
			est = 100000;
		initStringInfo(&sql);
		if (!gp_slice_selfjoin_branch_sql(sqlq, m->pairposs, m->colnames, est,
										  true, &sql))
		{
			return false;
		}
		m->sql = sql.data;
	}

	/*
	 * The fragment: the answers of the CTEs, then the query.  It opens by
	 * disabling the nested loops of the session: the estimates run at the
	 * selectivities of the default, and a reference estimated at a row
	 * makes the planner of the segment join the references in nested loops,
	 * whose inner scan reads the whole answer of the CTE per pair.  The
	 * setting lives in the transaction of the pull alone
	 */
	initStringInfo(&frag);
	foreach(lc, ctes)
	{
		GpCtemultiCte *m = lfirst(lc);

		/*
		 * Every reference rides under a name of its own: the references of
		 * one answer could read the list once, and the names would collide
		 */
		appendStringInfo(&frag, "%s%s AS (%s)", i > 0 ? ", " : "WITH ",
						 quote_identifier(psprintf("%s%d", m->refname, i + 1)),
						 m->sql);
		i++;
	}
	appendStringInfoChar(&frag, ' ');
	{
		Query	   *dep = copyObject(original);
		List	   *refs = NIL;
		List	   *refquals = NIL;
		FromExpr  *from;
		List	   *rtable;
		int			depth;
		ListCell   *lt;

		dep->cteList = NIL;
		dep->sortClause = NIL;
		dep->limitCount = NULL;
		dep->limitOffset = NULL;

		/*
		 * The references read the level the join lives on, the way the
		 * analysis read it: behind the wrappers it is the range table of
		 * the last of them
		 */
		from = gp_slice_selfjoin_from(dep, &rtable, &depth);
		foreach(lt, from->fromlist)
			gp_slice_selfjoin_leaves(lfirst(lt), &refs, &refquals);

		/*
		 * The planner of the segment knows the size of a fragment function
		 * no better than a guess, and the conditions of the query settle on
		 * the scans of the CTEs, whose selectivities run to nothing: a
		 * reference estimated at a row makes the join read the CTE in
		 * nested loops, and the rescan of the CTE reads its whole answer
		 * per pair.  Every reference reads the CTE behind a barrier, so the
		 * conditions stay with the join and the join pairs the shares in
		 * hashes
		 */
		foreach_int(rti, refs)
		{
			RangeTblEntry *ref = rt_fetch(rti, rtable);
			RangeTblEntry *wrapper;
			RangeTblEntry *cter;
			RangeTblRef *refnode;
			Query	   *sub;
			List	   *tlist = NIL;
			int			ci = 0;
			GpCtemultiCte *m = list_nth(ctes, entry);

			if (ref->rtekind != RTE_CTE && ref->rtekind != RTE_SUBQUERY)
				continue;
			sub = makeNode(Query);
			sub->commandType = CMD_SELECT;
			cter = makeNode(RangeTblEntry);
			cter->rtekind = RTE_CTE;
			cter->ctename = psprintf("%s%d", m->refname, entry + 1);
			entry++;
			cter->eref = ref->eref;
			cter->inFromCl = true;
			sub->rtable = list_make1(cter);
			refnode = makeNode(RangeTblRef);
			refnode->rtindex = 1;
			sub->jointree = makeFromExpr(list_make1(refnode), NULL);
			for (ci = 0; ci < list_length(ref->eref->colnames); ci++)
			{
				TargetEntry *btle = list_nth_node(TargetEntry,
											  m->body->targetList, ci);
				Var		   *var = makeVar(1, ci + 1,
							  exprType((Node *) btle->expr),
							  exprTypmod((Node *) btle->expr),
							  exprCollation((Node *) btle->expr),
							  0);
				TargetEntry *tle = makeTargetEntry((Expr *) var, ci + 1,
												   strVal(list_nth(ref->eref->colnames,
																  ci)),
												   false);

				tlist = lappend(tlist, tle);
			}
			sub->targetList = tlist;
			sub->limitOffset = (Node *) makeConst(INT8OID, -1, InvalidOid, 8,
												  Int64GetDatum(0), false, true);

			/* The reference reads the barrier under its own name */
			wrapper = makeNode(RangeTblEntry);
			wrapper->rtekind = RTE_SUBQUERY;
			wrapper->subquery = sub;
			wrapper->alias = ref->alias;
			wrapper->eref = ref->eref;
			wrapper->lateral = ref->lateral;
			wrapper->inFromCl = true;
			lfirst(list_nth_cell(rtable, rti - 1)) = wrapper;
		}
			foreach(lt, dep->targetList)
			lfirst_node(TargetEntry, lt)->resjunk = false;

			/*
			 * The fragment answers the pairs the join of the references
			 * makes, and the aggregate of the query rides above the scan:
			 * the query the fragment names reads the columns of both
			 * references, and the aggregate above the scan reads them by
			 * the positions of the plan of the join
			 */
			if (original->hasAggs)
			{

				List	   *seen = NIL;
				int			pos = 0;
				ListCell   *lvv;

				/*
				 * The fragment answers the columns the aggregate reads, one
				 * per var of the target list of the query in the order the
				 * vars appear first: a column the aggregate does not read
				 * stays out, and every var rides once
				 */
				foreach(lt, original->targetList)
				{
					TargetEntry *tle = lfirst_node(TargetEntry, lt);
					List	   *vars;

					vars = pull_var_clause((Node *) tle->expr,
										   PVC_RECURSE_AGGREGATES |
										   PVC_RECURSE_PLACEHOLDERS);
					foreach(lvv, vars)
					{
						Var		   *v = lfirst_node(Var, lvv);
						ListCell   *ls;
						bool		found = false;
						RangeTblEntry *rte;
						char	   *name;

						if (!list_member_int(refs, v->varno) ||
							v->varattno <= 0 || v->varlevelsup != 0)
							continue;
						foreach(ls, seen)
						{
							Var		   *s = lfirst_node(Var, ls);

							if (s->varno == v->varno &&
								s->varattno == v->varattno)
							{
								found = true;
								break;
						}
					}
						if (found)
							continue;
						seen = lappend(seen, copyObject(v));
						rte = rt_fetch(v->varno, rtable);
						name = strVal(list_nth(rte->eref->colnames,
											   v->varattno - 1));
						pos++;
						reftlist = lappend(reftlist,
										   makeTargetEntry((Expr *) copyObject(v),
														   pos,
														   name,
														   false));
				}
			}
				dep->targetList = reftlist;
		}
		appendStringInfoString(&frag,
							   pg_get_querydef(gp_slice_time_copy(dep), false));
	}

	/* The scan of the fragment, with the columns of the answer */
	cscan = makeNode(CustomScan);
	{
		List	   *answer = original->hasAggs ? plan->targetlist :
			original->targetList;
		List	   *tlist = NIL;
		int			pos = 0;

		foreach(lc, answer)
		{
			TargetEntry *tle = lfirst_node(TargetEntry, lc);
			Var		   *var = makeVar(INDEX_VAR, ++pos,
									   exprType((Node *) tle->expr),
									   exprTypmod((Node *) tle->expr),
									   exprCollation((Node *) tle->expr), 0);

			tlist = lappend(tlist, makeTargetEntry((Expr *) var, tle->resno,
												   tle->resname,
												   original->hasAggs ? false :
												   tle->resjunk));
		}
		cscan->scan.plan.targetlist = tlist;
	}
	cscan->custom_scan_tlist = original->hasAggs ?
		copyObject(reftlist) : copyObject(original->targetList);
	cscan->scan.plan.qual = NIL;
	cscan->scan.scanrelid = 0;
	cscan->scan.plan.startup_cost = plan->startup_cost;
	cscan->scan.plan.total_cost = plan->total_cost;
	cscan->scan.plan.plan_rows = plan->plan_rows;
	cscan->scan.plan.plan_width = plan->plan_width;
	cscan->custom_private = lappend(lappend(list_make4(makeString(frag.data),
													   makeBoolean(false),
													   makeBoolean(true),
													   makeBoolean(gp_slice_autonomous(original))),
									makeInteger(((GpCtemultiCte *) linitial(ctes))->pairposs != NIL ? 0 : 1)),
									makeString("SET LOCAL enable_nestloop = off"));
	cscan->methods = &gp_slice_plan_methods;
	top = &cscan->scan.plan;

	/* The order of the answers: the sort of the query, built over the scan */
	if (original->sortClause != NIL)
	{
		Sort	   *sort = makeNode(Sort);
		AttrNumber *colidx = palloc_array(AttrNumber,
										  list_length(original->sortClause));
		Oid		   *operators = palloc_array(Oid,
											 list_length(original->sortClause));
		Oid		   *collations = palloc_array(Oid,
											  list_length(original->sortClause));
		bool	   *nulls = palloc_array(bool,
											 list_length(original->sortClause));

		i = 0;
		foreach_node(SortGroupClause, sc, original->sortClause)
		{
			TargetEntry *tle = get_sortgroupclause_tle(sc, original->targetList);

			colidx[i] = tle->resno;
			operators[i] = sc->sortop;
			collations[i] = exprCollation((Node *) tle->expr);
			nulls[i] = sc->nulls_first;
			i++;
		}
		sort->numCols = i;
		sort->sortColIdx = colidx;
		sort->sortOperators = operators;
		sort->collations = collations;
		sort->nullsFirst = nulls;
		sort->plan.targetlist = copyObject(original->targetList);
		sort->plan.qual = NIL;
		sort->plan.lefttree = &cscan->scan.plan;
		sort->plan.startup_cost = cscan->scan.plan.startup_cost;
		sort->plan.total_cost = cscan->scan.plan.total_cost;
		sort->plan.plan_rows = cscan->scan.plan.plan_rows;
		sort->plan.plan_width = cscan->scan.plan.plan_width;
		top = &sort->plan;
	}
	if (parent != NULL)
		parent->lefttree = top;
	else
		stmt->planTree = top;
	stmt->parallelModeNeeded = false;
	return true;
}

/*
 * Install the node on the coordinator; called from _PG_init()
 */
void
gp_slice_init(void)
{
	RegisterCustomScanMethods(&gp_slice_plan_methods);
}
