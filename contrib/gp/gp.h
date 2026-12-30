/* -------------------------------------------------------------------------
 *
 * gp.h
 *		Cluster of PostgreSQL servers: a coordinator and segments
 *
 * Copyright (c) 2026, Georgy Shelkovy
 * Licensed under the PostgreSQL License, see LICENSE
 *
 * IDENTIFICATION
 *		contrib/gp/gp.h
 *
 * -------------------------------------------------------------------------
 */
#ifndef GP_H
#define GP_H

/* The results of libpq are wrapped, as libpq-be-fe-helpers.h wants them */
#include "libpq/libpq-be-fe.h"
#include "access/attnum.h"
#include "nodes/plannodes.h"
#include "tcop/cmdtag.h"
#include "utils/guc.h"
#include "utils/relcache.h"
#include "utils/snapshot.h"
#include "utils/tuplestore.h"

typedef struct EState EState;

/* One exported snapshot per segment, shared by all readers of a statement */
typedef struct GpSnapshotEntry
{
	int			segment_id;
	char	   *name;
	PGconn	   *holder;			/* coordinator only: keeps the export alive */
} GpSnapshotEntry;

typedef struct GpSnapshots
{
	int			count;
	GpSnapshotEntry *entries;
} GpSnapshots;

/* Role of the server in the cluster */
enum
{
	GP_ROLE_NONE,				/* not in a cluster */
	GP_ROLE_COORDINATOR,
	GP_ROLE_SEGMENT,
};

/* Where a table made by CREATE TABLE goes, if it is not distributed by hand */
enum
{
	GP_DEFAULT_COORDINATOR,		/* it stays on the coordinator */
	GP_DEFAULT_FIRST_COLUMN,	/* it is distributed by its first column that can be a key */
};

/* Longest host of a segment, with the terminating zero */
#define GP_HOST_LEN 256

/* A segment as gp.segments has it */
typedef struct GpSegment
{
	int			segment_id;
	int			port;
	char		host[GP_HOST_LEN];
} GpSegment;

/* GUC variables */
extern const char *gp_coordinator_conninfo(void);
extern const char *gp_host_address(void);
extern int	gp_role;
extern int	gp_segment_id;
/* The segment whose rows a gather of the coordinator hands out now */
extern int	gp_row_segment;
/* Analyze the tables the cluster has changed past the threshold */
extern bool gp_autoanalyze;
extern bool gp_read_unowned;
/* The coordinator inserts the rows of its own share of a table itself */
extern bool gp_local_routing;
/* Spool the answers of the definition fragments on the segments */
extern bool gp_def_spool;
extern char *gp_database;
extern int	gp_max_segments;
extern int	gp_default_distribution;
/* Seconds a connection to another node takes to give up connecting */
extern int	gp_connect_timeout;
/* Seconds a connection to another node stays idle before it asks the node
 * to answer; 0 keeps the interval of the system */
extern int	gp_keepalive_idle;

/* segments.c */
extern void gp_segments_init(void);
extern int	gp_segments_get(GpSegment **segments);
extern void gp_segments_refresh(GpSegment *segment);

/* How the rows of a distributed table are placed */
typedef enum GpPolicyKind
{
	GP_POLICY_HASH,
	GP_POLICY_REPLICATED,
	GP_POLICY_RANGE,
	GP_POLICY_LIST,
} GpPolicyKind;

typedef struct GpPolicy
{
	bool		replicated;		/* kind is GP_POLICY_REPLICATED */
	GpPolicyKind kind;
	int			nkeys;
	AttrNumber *keys;			/* key columns */
	int			nbuckets;
	int		   *map;			/* segment of each bucket */
	int			colocation_id;	/* colocation group, for colocated joins */
	/* the rules of a range or a list distribution, as the texts of the key */
	int			nrules;
	int		   *rule_buckets;	/* the bucket of every rule */
	int		   *rule_segments;	/* the segment of every rule */
	char	  **rule_lower;		/* the bounds of a range, NULL where none */
	char	  **rule_upper;
	char	  **rule_values;	/* the values of a list */
} GpPolicy;

/* distribution.c */
extern bool gp_policy_get(Oid relid, GpPolicy *policy);
extern bool gp_policy_has_coordinator(const GpPolicy *policy);
extern void gp_distribute_by_default(Oid relid);
extern int	gp_key_bucket(int nbuckets, int nkeys, const Datum *values,
						  const bool *nulls, const Oid *types, Oid collation);
extern Oid	gp_cmp_proc_of(Oid typid);

/* copy.c */
extern bool gp_copy_from(PlannedStmt *pstmt, const char *queryString,
						 QueryCompletion *qc);

/* Seconds to wait for a segment to confirm a cancel */
#define GP_CANCEL_TIMEOUT 5

/* route.c */
typedef struct GpRoute GpRoute;
extern GpRoute *gp_route_begin(Relation rel, const GpPolicy *policy, int only);
extern void gp_route_row(GpRoute *route, const Datum *values,
						 const bool *nulls);
extern void gp_route_end(GpRoute *route);

/* insert.c */
extern void gp_insert_init(void);

/* gather.c */
extern void gp_gather_init(void);
extern bool gp_is_gather(Plan *plan);
extern bool gp_gather_fragment(bool enable);

/* slice.c */
extern void gp_slice_init(void);
extern void gp_fold_time_functions(Query *parse);
extern Query *gp_slice_time_copy(Query *parse);
extern Query *gp_slice_agg_query(Query *parse);
extern bool gp_slice_agg_plan(Query *original, Query *parse,
				PlannedStmt *stmt);
extern Query *gp_slice_join_query(Query *parse);
extern Query *gp_slice_join_statement_query(Query *parse);
extern bool gp_slice_join_plan(Query *original, PlannedStmt *stmt,
							   Index keep_rti, AttrNumber keep_attno);
extern void gp_slice_subquery_plans(Query *parse, PlannedStmt *stmt);
extern List *gp_slice_initplan_query(Query *parse);
extern bool gp_slice_initplan_plan(List *candidates, PlannedStmt *stmt);
extern void gp_slice_partial_plan(Query *parse, PlannedStmt *stmt);
extern bool gp_slice_grouping_plan(Query *parse, PlannedStmt *stmt);
extern Query *gp_slice_grouping_query(Query *parse);
extern bool gp_slice_distinct_plan(Query *parse, PlannedStmt *stmt);
extern Query *gp_slice_distinct_query(Query *parse);
extern bool gp_slice_cte_plan(Query *parse, PlannedStmt *stmt);
extern Query *gp_slice_cte_query(Query *parse);
extern List *gp_slice_cte_slices_query(Query *parse);
extern bool gp_slice_cte_slices_plan(Query *parse, List *slices,
				PlannedStmt *stmt);
extern bool gp_slice_cte_join_plan(Query *original, PlannedStmt *stmt);
extern Query *gp_slice_cte_join_query(Query *parse);
extern bool gp_slice_cte_selfjoin_plan(Query *original, PlannedStmt *stmt);
extern Query *gp_slice_cte_selfjoin_query(Query *parse);
extern Query *gp_slice_ctemulti_query(Query *parse);
extern Query *gp_slice_ctemulti_join_query(Query *parse);
extern bool gp_slice_ctemulti_plan(Query *original, PlannedStmt *stmt);
extern bool gp_slice_window_plan(Query *parse, PlannedStmt *stmt);
extern Query *gp_slice_window_query(Query *parse);
extern bool gp_slice_union_plan(Query *parse, PlannedStmt *stmt);
extern Query *gp_slice_union_query(Query *parse);
extern List *gp_slice_union_branches_query(Query *parse);
extern bool gp_slice_union_branches_plan(Query *parse, List *branches,
				PlannedStmt *stmt);
extern List *gp_slice_union_arms_query(Query *parse);
extern bool gp_slice_union_arms_plan(Query *parse, List *rtis,
				PlannedStmt *stmt);
extern Query *gp_slice_rollup_chain_query(Query *parse);
extern bool gp_slice_rollup_chain_plan(Query *cand, PlannedStmt *stmt);
extern List *gp_slice_sublink_query(Query *parse);
extern void gp_slice_cte_broadcast(Query *parse);
extern bool gp_bcast_busy;
extern void gp_bcast_any(Query *parse);
extern bool gp_slice_sublink_plan(Query *parse, List *cands,
				PlannedStmt *stmt);
extern bool gp_slice_insert_motion(Query *parse, bool *motion);

/* stats.c */
extern void gp_analyze(VacuumStmt *stmt);
extern void gp_autoanalyze_check(void);
extern void gp_stats_refresh(Node *parsetree);

/* slice.c */
extern void gp_slice_unnest(Query *parse);
extern void gp_slice_exists_any(Query *parse);
extern void gp_slice_scalarize(Query *parse);
extern void gp_slice_subquery_cteify(Query *parse);

/* move.c */
extern void gp_gate_bucket_shared(int colocation_id, int bucket);
extern void gp_gate_group_shared(int colocation_id);
extern void gp_gate_group_exclusive(int colocation_id);
extern void gp_gate_move(int colocation_id, int bucket);

/* motion.c */
extern void gp_motion_init(void);
extern bool gp_is_motion(Plan *plan);

/* fragment.c */
extern char *gp_fragment_plan(const char *sql);
extern char *gp_fragment_plan_nosort(const char *sql);
extern GpSnapshots *gp_fragment_snapshots(void);

/* The name of a column of the answer in the list of the columns of the
 * function that returns record: a name that repeats names itself by the
 * position of its column */
extern const char *gp_fragment_col_name(TupleDesc tupdesc, int col);

/* recovery.c */
extern void gp_recovery_init(void);

/* dispatch.c */
/* The options of the network that gp_net_options() adds to a connection:
 * the arrays of the connection hold so many entries past their own */
#define GP_NET_OPTIONS 4
extern int	gp_net_options(const char **keywords, const char **values,
						  int n);
extern void gp_dispatch_init(void);
extern bool gp_dispatch_in_xact(void);
extern void gp_dtx_exclusive_enter(void);
extern void gp_dtx_exclusive_exit(void);
extern void gp_dtx_read_enter(void);
extern void gp_dtx_read_exit(void);
extern void gp_dtx_statement_start(EState *estate);
extern void gp_dtx_read_start(EState *estate);
extern GpSnapshots *gp_dtx_statement_snapshots(EState *estate);
extern Snapshot gp_dtx_statement_coordinator(void);
extern void gp_dtx_holders_leave(void);
extern void gp_snapshots_free(GpSnapshots *snapshots);
extern char *gp_snapshots_serialize(GpSnapshots *snapshots);
extern void gp_dtx_xact_snapshot(void);
extern PGconn *gp_connection_get(const GpSegment *segment);
extern void gp_dispatch_xact(const char *sql);
extern void gp_dispatches_bump(void);
extern int64 gp_dispatches;
extern void gp_dispatch_xact_rows(const char *sql, uint64 *rows);
extern void gp_dispatch_xact_rows_snapshots(const char *sql, uint64 *rows,
											const char *snapshots);
extern int	gp_copy_open(const char *sql, int only, GpSegment **segments);
extern void gp_copy_send(int segment_id, const char *data, int len);
extern void gp_copy_close(void);
typedef struct GpQuery GpQuery;
extern void gp_stmt_ident_set(const char *query_string);
extern char *gp_def_wrap(const char *canonical_sql, const char *serialized);
extern GpQuery *gp_query_start(const char *sql, int only,
							   GpSnapshots *snapshots, const char *setup);
extern PGresult *gp_query_next(GpQuery *query);
extern int	gp_query_nsegments(GpQuery *query);
extern int	gp_query_row_segment(GpQuery *query);
extern void gp_query_end(GpQuery *query, bool cancel);
extern void gp_connections_wait(const GpSegment *segments, PGconn **conns,
								const bool *done, bool *fired, int nsegments,
								uint32 wait_event_info);

/* Segments may create objects of their own for a command out of a transaction */
#define GP_NONXACT_LOCAL_DDL 0x01
/* A failure on a segment is a WARNING: the coordinator cannot undo the command */
#define GP_NONXACT_WARN 0x02
extern void gp_dispatch_nonxact(const char *sql, const char *oids,
								const char *undo, int flags);

/* oids.c */
extern char *gp_dispatch_oids;
extern bool gp_dispatch_oids_session;
extern bool gp_allow_local_ddl;
extern void gp_oids_init(void);
extern bool gp_check_dispatch_oids(char **newval, void **extra,
								   GucSource source);
extern void gp_assign_dispatch_oids(const char *newval, void *extra);
extern int	gp_oids_mark(void);
extern void gp_oids_keep(bool keep);
extern char *gp_oids_since(int mark);
extern void gp_oids_save_extension(int mark);
extern bool gp_oids_depend_on_local(int mark);
extern Oid	gp_oids_extension_oid(const char *list, Oid extcatalog);

/* ddl.c */
extern bool gp_dispatch_ddl;
extern void gp_ddl_init(void);

#endif							/* GP_H */
