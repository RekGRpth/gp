/* -------------------------------------------------------------------------
 *
 * distribution.c
 *		Buckets of distribution keys
 *
 * A row of a table distributed by hash goes to a bucket by the hash of its
 * key, and the bucket to a segment by the map of the colocation group of
 * the table.  The hash of a column is the extended hash function of the
 * default hash operator class of its type; the hashes of the columns of a
 * key are combined as hash partitioning does, skipping NULLs.
 *
 * Copyright (c) 2026, Georgy Shelkovy
 * Licensed under the PostgreSQL License, see LICENSE
 *
 * IDENTIFICATION
 *		contrib/gp/distribution.c
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/hash.h"
#include "access/nbtree.h"
#include "access/relation.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/pg_am_d.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_class.h"
#include "catalog/pg_collation_d.h"
#include "catalog/pg_type_d.h"
#include "commands/defrem.h"
#include "commands/extension.h"
#include "common/hashfn.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

#include "gp.h"

/*
 * Seed of the hashes of keys.  It differs from the seed of hash
 * partitioning, so that a table partitioned by hash on its distribution key
 * has each partition on all segments, not on some of them.
 */
#define GP_HASH_SEED UINT64CONST(0x7A5B9C3D1E2F4A6B)

PG_FUNCTION_INFO_V1(gp_bucket);
PG_FUNCTION_INFO_V1(gp_self_segment);
PG_FUNCTION_INFO_V1(gp_row_owned);
PG_FUNCTION_INFO_V1(gp_check_distribution_key);

/*
 * The extended hash function of the default hash operator class of a type
 */
static Oid
gp_hash_proc(Oid typid)
{
	Oid			opclass = GetDefaultOpClass(typid, HASH_AM_OID);
	Oid			opcintype;
	Oid			proc;

	if (!OidIsValid(opclass))
		ereport(ERROR,
				errcode(ERRCODE_UNDEFINED_OBJECT),
				errmsg("type %s has no default hash operator class",
					   format_type_be(typid)),
				errhint("A distribution key needs types with hash functions."));

	opcintype = get_opclass_input_type(opclass);
	proc = get_opfamily_proc(get_opclass_family(opclass), opcintype, opcintype,
							 HASHEXTENDED_PROC);
	if (!OidIsValid(proc))
		ereport(ERROR,
				errcode(ERRCODE_UNDEFINED_FUNCTION),
				errmsg("type %s has no extended hash function",
					   format_type_be(typid)));
	return proc;
}

/*
 * The hash function of a type, remembered from call to call: the bucket of
 * a key is asked per row of a motion, and the catalog lookup of the
 * operator class would burn there
 */
static Oid
gp_hash_proc_of(Oid typid)
{
#define GP_HASH_PROC_CACHE 32
	static Oid	cache_type[GP_HASH_PROC_CACHE];
	static Oid	cache_proc[GP_HASH_PROC_CACHE];
	Oid			proc;
	int			slot = (int) typid % GP_HASH_PROC_CACHE;

	if (cache_type[slot] == typid)
		return cache_proc[slot];
	proc = gp_hash_proc(typid);
	cache_type[slot] = typid;
	cache_proc[slot] = proc;
	return proc;
}

/*
 * Whether the map of the policy names the coordinator itself: such a table
 * keeps a share of its rows in the copy of the coordinator, and the rules
 * that ride the hash of the keys refuse it
 */
bool
gp_policy_has_coordinator(const GpPolicy *policy)
{
	for (int b = 0; b < policy->nbuckets; b++)
		if (policy->map[b] == 0)
			return true;
	return false;
}

/*
 * The comparison function of the default btree operator class of a type,
 * remembered from call to call
 */
Oid
gp_cmp_proc_of(Oid typid)
{
#define GP_CMP_PROC_CACHE 32
	static Oid	cache_type[GP_CMP_PROC_CACHE];
	static Oid	cache_proc[GP_CMP_PROC_CACHE];
	Oid			opclass;
	Oid			opcintype;
	Oid			proc;
	int			slot = (int) typid % GP_CMP_PROC_CACHE;

	if (cache_type[slot] == typid)
		return cache_proc[slot];
	opclass = GetDefaultOpClass(typid, BTREE_AM_OID);
	if (!OidIsValid(opclass))
		ereport(ERROR,
				errcode(ERRCODE_UNDEFINED_OBJECT),
				errmsg("type %s has no default btree operator class",
					   format_type_be(typid)),
				errhint("A range or a list distribution key needs a type with comparisons."));
	opcintype = get_opclass_input_type(opclass);
	proc = get_opfamily_proc(get_opclass_family(opclass), opcintype, opcintype,
							 BTORDER_PROC);
	if (!OidIsValid(proc))
		ereport(ERROR,
				errcode(ERRCODE_UNDEFINED_FUNCTION),
				errmsg("type %s has no btree comparison function",
					   format_type_be(typid)));
	cache_type[slot] = typid;
	cache_proc[slot] = proc;
	return proc;
}

/*
 * The bucket of a key among nbuckets: the hashes of its columns combined,
 * skipping NULLs
 */
int
gp_key_bucket(int nbuckets, int nkeys, const Datum *values, const bool *nulls,
			  const Oid *types, Oid collation)
{
	uint64		hash = 0;

	if (!OidIsValid(collation))
		collation = DEFAULT_COLLATION_OID;

	for (int i = 0; i < nkeys; i++)
	{
		uint64		h;

		if (nulls[i])
			continue;
		h = DatumGetUInt64(OidFunctionCall2Coll(gp_hash_proc_of(types[i]),
												collation, values[i],
												UInt64GetDatum(GP_HASH_SEED)));
		hash = hash_combine64(hash, h);
	}

	return (int) (hash % (uint64) nbuckets);
}

/*
 * gp.bucket(nbuckets, VARIADIC key): the bucket of a key among nbuckets
 */
/* The segment this server runs as, read once and kept */
static int
gp_self_segment_value(void)
{
	static int	self_segment = -1;

	if (self_segment < 0)
	{
		const char *setting = GetConfigOption("gp.segment_id", true, false);

		self_segment = setting != NULL ? atoi(setting) : 0;
	}
	return self_segment;
}

Datum
gp_self_segment(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT32(gp_self_segment_value());
}

/*
 * The ownership of the buckets of one map on one segment, built once for
 * the rows of a query: the condition runs for every row of a gather, and
 * the map of a group names a thousand buckets
 */
typedef struct GpRowOwned
{
	const ArrayType *map;		/* the map the ownership comes from */
	int			nbuckets;		/* buckets in the map */
	int			capacity;		/* buckets that fit in the array below */
	int32		self;			/* the segment the ownership answers for */
	bool	   *owned;			/* per bucket: the segment owns it */
} GpRowOwned;

/*
 * Whether the segment that runs the query owns the row: the bucket of
 * the key, by the map of the group that rides in the query, names it.
 * The ownership conditions of the gathered rows run by it
 */
Datum
gp_row_owned(PG_FUNCTION_ARGS)
{
	int32		nbuckets;
	ArrayType  *map;
	Datum	   *args;
	Oid		   *types;
	bool	   *nulls;
	int			nargs;
	int			bucket;
	int32		self = gp_self_segment_value();
	GpRowOwned *state = fcinfo->flinfo->fn_extra;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1) || PG_NARGS() < 3)
		PG_RETURN_BOOL(false);
	nbuckets = PG_GETARG_INT32(0);
	if (nbuckets <= 0)
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("number of buckets must be positive"));
	map = PG_GETARG_ARRAYTYPE_P(1);

	/*
	 * The map of the query is a constant: its ownership is built at the
	 * first row and answers every row after it
	 */
	if (state == NULL)
	{
		state = MemoryContextAllocZero(fcinfo->flinfo->fn_mcxt,
									   sizeof(GpRowOwned));
		fcinfo->flinfo->fn_extra = state;
	}
	if (state->map != map || state->nbuckets != nbuckets || state->self != self)
	{
		Datum	   *mapvals;
		bool	   *mapnulls;
		int			nmap;

		deconstruct_array(map, INT4OID, sizeof(int32), true, 'i',
						  &mapvals, &mapnulls, &nmap);
		if (nmap != nbuckets)
			ereport(ERROR,
					errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					errmsg("the map has %d buckets, %d are named", nmap,
						   nbuckets));
		if (state->capacity < nbuckets)
		{
			state->owned = MemoryContextAllocZero(fcinfo->flinfo->fn_mcxt,
												  sizeof(bool) * nbuckets);
			state->capacity = nbuckets;
		}
		else
			memset(state->owned, 0, sizeof(bool) * nbuckets);
		for (int i = 0; i < nbuckets; i++)
			state->owned[i] = !mapnulls[i] &&
				DatumGetInt32(mapvals[i]) == self;
		state->map = map;
		state->nbuckets = nbuckets;
		state->self = self;
	}

	nargs = extract_variadic_args(fcinfo, 2, true, &args, &types, &nulls);
	if (nargs < 1)
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("a key has at least one column"));

	bucket = gp_key_bucket(nbuckets, nargs, args, nulls, types,
						   PG_GET_COLLATION());
	if (bucket < 0 || bucket >= nbuckets || !state->owned[bucket])
		PG_RETURN_BOOL(false);
	PG_RETURN_BOOL(true);
}

Datum
gp_bucket(PG_FUNCTION_ARGS)
{
	int32		nbuckets;
	Datum	   *args;
	Oid		   *types;
	bool	   *nulls;
	int			nargs;

	if (PG_ARGISNULL(0))
		PG_RETURN_NULL();
	nbuckets = PG_GETARG_INT32(0);
	if (nbuckets <= 0)
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("number of buckets must be positive"));

	nargs = extract_variadic_args(fcinfo, 1, true, &args, &types, &nulls);
	if (nargs < 1)
		ereport(ERROR,
				errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				errmsg("a key has at least one column"));

	PG_RETURN_INT32(gp_key_bucket(nbuckets, nargs, args, nulls, types,
								  PG_GET_COLLATION()));
}

/*
 * Read the policy of a distributed table, in the current memory context;
 * false for a table that is not distributed.  It reads the policy as the
 * superuser, as a user of the table need not read the tables of the
 * extension.
 */
static bool
gp_policy_load(Oid relid, GpPolicy *policy)
{
	const char *sql =
		"SELECT p.kind, p.key_columns, g.nbuckets, g.map, p.colocation_id "
		"FROM gp.distribution_policy p "
		"LEFT JOIN gp.colocation_groups g "
		"ON g.colocation_id OPERATOR(pg_catalog.=) p.colocation_id "
		"WHERE p.relid OPERATOR(pg_catalog.=) $1";
	Oid			argtypes[1] = {REGCLASSOID};
	Datum		args[1] = {ObjectIdGetDatum(relid)};
	MemoryContext callercxt = CurrentMemoryContext;
	Oid			saved_userid;
	int			saved_seccontext;
	bool		found = false;
	bool		fresh;

	GetUserIdAndSecContext(&saved_userid, &saved_seccontext);
	SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID,
						   saved_seccontext | SECURITY_LOCAL_USERID_CHANGE);
	SPI_connect();

	/*
	 * The snapshot of the statement may be older than the policy that the
	 * same transaction has just made, when a function plans its next
	 * statement: it makes a table and fills it.  A parallel operation cannot
	 * take a snapshot, and writes nothing.
	 */
	fresh = !IsInParallelMode();
	/*
	 * An error past this line takes the policy away, and the statement that
	 * catches the error keeps running: the snapshot leaves the stack, the
	 * connection of the SPI closes and the session user returns here on
	 * every way out, or the statement ends with the snapshot of the policy
	 * on the stack
	 */
	PG_TRY();
	{
		if (fresh)
			PushActiveSnapshot(GetLatestSnapshot());
		if (SPI_execute_with_args(sql, 1, argtypes, args, NULL, true, 1) != SPI_OK_SELECT)
			elog(ERROR, "could not read the distribution policy");

		if (SPI_processed == 1)
		{
			HeapTuple	tuple = SPI_tuptable->vals[0];
			TupleDesc	desc = SPI_tuptable->tupdesc;
			bool		isnull;
			char	   *kind = TextDatumGetCString(SPI_getbinval(tuple, desc, 1, &isnull));

			found = true;
			policy->replicated = strcmp(kind, "replicated") == 0;
			policy->kind = strcmp(kind, "replicated") == 0 ? GP_POLICY_REPLICATED :
				strcmp(kind, "range") == 0 ? GP_POLICY_RANGE :
				strcmp(kind, "list") == 0 ? GP_POLICY_LIST : GP_POLICY_HASH;
			policy->nkeys = 0;
			policy->keys = NULL;
			policy->nbuckets = 0;
			policy->map = NULL;
			policy->nrules = 0;
			policy->rule_buckets = NULL;
			policy->rule_segments = NULL;
			policy->rule_lower = NULL;
			policy->rule_upper = NULL;
			policy->rule_values = NULL;
			policy->colocation_id = DatumGetInt32(SPI_getbinval(tuple, desc, 5, &isnull));
			if (isnull)
				policy->colocation_id = 0;

			if (!policy->replicated)
			{
				Datum	   *elems;
				int			n;

				deconstruct_array_builtin(DatumGetArrayTypeP(SPI_getbinval(tuple, desc, 2, &isnull)),
										  INT2OID, &elems, NULL, &n);
				policy->nkeys = n;
				policy->keys = MemoryContextAlloc(callercxt, sizeof(AttrNumber) * n);
				for (int i = 0; i < n; i++)
					policy->keys[i] = DatumGetInt16(elems[i]);

				policy->nbuckets = DatumGetInt32(SPI_getbinval(tuple, desc, 3, &isnull));
				if (!isnull)
				{
					deconstruct_array_builtin(DatumGetArrayTypeP(SPI_getbinval(tuple, desc, 4, &isnull)),
											  INT4OID, &elems, NULL, &n);
					policy->map = MemoryContextAlloc(callercxt, sizeof(int) * n);
					for (int i = 0; i < n; i++)
						policy->map[i] = DatumGetInt32(elems[i]);
				}

				/* The rules of a range or a list distribution; the arrays
				 * keep NULL elements where a bound or a value is NULL */
				/* The rules of a range or a list distribution, one query of
				 * their own, for these tables alone */
				if (policy->kind == GP_POLICY_RANGE ||
					policy->kind == GP_POLICY_LIST)
				{
					const char *rulesql =
						"SELECT bucket, segment, lower, upper, value "
						"FROM gp.distribution_rules "
						"WHERE relid OPERATOR(pg_catalog.=) $1 "
						"ORDER BY bucket";
					int			cnt;
					MemoryContext oldcxt;

					if (SPI_execute_with_args(rulesql, 1, argtypes, args, NULL,
											  true, 0) != SPI_OK_SELECT)
						elog(ERROR, "could not read the distribution rules");
					cnt = SPI_processed;
					if (cnt > 0)
					{
						policy->nrules = cnt;
						policy->rule_buckets = MemoryContextAlloc(callercxt, sizeof(int) * cnt);
						policy->rule_segments = MemoryContextAlloc(callercxt, sizeof(int) * cnt);
						policy->rule_lower = MemoryContextAlloc(callercxt, sizeof(char *) * cnt);
						policy->rule_upper = MemoryContextAlloc(callercxt, sizeof(char *) * cnt);
						policy->rule_values = MemoryContextAlloc(callercxt, sizeof(char *) * cnt);
						/* The texts out of the SPI procedure context: it dies
						 * with SPI_finish, and the policy outlives it */
						oldcxt = MemoryContextSwitchTo(callercxt);

						for (int k = 0; k < cnt; k++)
						{
							HeapTuple	rt = SPI_tuptable->vals[k];
							TupleDesc	rd = SPI_tuptable->tupdesc;
							Datum		d;

							policy->rule_buckets[k] = DatumGetInt32(SPI_getbinval(rt, rd, 1, &isnull));
							policy->rule_segments[k] = DatumGetInt32(SPI_getbinval(rt, rd, 2, &isnull));
							d = SPI_getbinval(rt, rd, 3, &isnull);
							policy->rule_lower[k] = isnull ?
								NULL : TextDatumGetCString(d);
							d = SPI_getbinval(rt, rd, 4, &isnull);
							policy->rule_upper[k] = isnull ?
								NULL : TextDatumGetCString(d);
							d = SPI_getbinval(rt, rd, 5, &isnull);
							policy->rule_values[k] = isnull ?
								NULL : TextDatumGetCString(d);
						}
						MemoryContextSwitchTo(oldcxt);
					}
				}
			}
		}
	}
	PG_FINALLY();
	{
		if (fresh)
			PopActiveSnapshot();
		SPI_finish();
		SetUserIdAndSecContext(saved_userid, saved_seccontext);
	}
	PG_END_TRY();
	return found;
}

/*
 * The policies read so far, by the OID of the table, with those tables that
 * have none.  A table is distributed by gp.distribute(), which invalidates
 * the relcache entry of the table, and the entry of a dropped table goes
 * the same way; a change of an extension drops them all.
 */
typedef struct GpPolicyEntry
{
	Oid			relid;			/* hash key */
	bool		distributed;
	GpPolicy	policy;
} GpPolicyEntry;

static MemoryContext policy_cxt = NULL;
static HTAB *policy_cache = NULL;
static bool policy_callbacks = false;

/* The planner of the query that reads a policy asks for policies as well */
static bool policy_loading = false;

PG_FUNCTION_INFO_V1(gp_policy_changed);

static void
gp_policy_cache_reset(void)
{
	if (policy_cxt != NULL)
		MemoryContextDelete(policy_cxt);
	policy_cxt = NULL;
	policy_cache = NULL;
}

static void
gp_policy_relcache_callback(Datum arg, Oid relid)
{
	if (policy_cache == NULL)
		return;
	if (!OidIsValid(relid))
		gp_policy_cache_reset();
	else
		hash_search(policy_cache, &relid, HASH_REMOVE, NULL);
}

static void
gp_policy_syscache_callback(Datum arg, int cacheid, uint32 hashvalue)
{
	gp_policy_cache_reset();
}

static void
gp_policy_cache_init(void)
{
	HASHCTL		ctl;

	if (!policy_callbacks)
	{
		CacheRegisterRelcacheCallback(gp_policy_relcache_callback, (Datum) 0);
		CacheRegisterSyscacheCallback(EXTENSIONOID, gp_policy_syscache_callback,
									  (Datum) 0);
		policy_callbacks = true;
	}
	if (policy_cache != NULL)
		return;

	policy_cxt = AllocSetContextCreate(CacheMemoryContext, "gp policies",
									   ALLOCSET_DEFAULT_SIZES);
	ctl.keysize = sizeof(Oid);
	ctl.entrysize = sizeof(GpPolicyEntry);
	ctl.hcxt = policy_cxt;
	policy_cache = hash_create("gp policies", 64, &ctl,
							   HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
}

/*
 * The policy of a distributed table, in the current memory context; false
 * for a table that is not distributed, or without the extension in the
 * database
 */
bool
gp_policy_get(Oid relid, GpPolicy *policy)
{
	GpPolicyEntry *entry;

	/* Tables of the system are never distributed */
	if (policy_loading || creating_extension || relid < FirstNormalObjectId ||
		!OidIsValid(get_extension_oid("gp", true)))
		return false;

	gp_policy_cache_init();
	entry = hash_search(policy_cache, &relid, HASH_FIND, NULL);
	if (entry == NULL)
	{
		GpPolicy	loaded;
		bool		distributed;

		policy_loading = true;
		PG_TRY();
		{
			distributed = gp_policy_load(relid, &loaded);
		}
		PG_FINALLY();
		{
			policy_loading = false;
		}
		PG_END_TRY();
		/* The load may have dropped the cache by what it invalidated */
		gp_policy_cache_init();
		entry = hash_search(policy_cache, &relid, HASH_ENTER, NULL);
		entry->distributed = distributed;
		memset(&entry->policy, 0, sizeof(GpPolicy));
		if (distributed)
		{
			entry->policy = loaded;
			if (loaded.keys != NULL)
			{
				entry->policy.keys = MemoryContextAlloc(policy_cxt, sizeof(AttrNumber) * loaded.nkeys);
				memcpy(entry->policy.keys, loaded.keys, sizeof(AttrNumber) * loaded.nkeys);
			}
			if (loaded.map != NULL)
			{
				entry->policy.map = MemoryContextAlloc(policy_cxt, sizeof(int) * loaded.nbuckets);
				memcpy(entry->policy.map, loaded.map, sizeof(int) * loaded.nbuckets);
			}
			if (loaded.nrules > 0)
			{
				GpPolicy  *p = &entry->policy;

				p->nrules = loaded.nrules;
				p->rule_buckets = MemoryContextAlloc(policy_cxt, sizeof(int) * loaded.nrules);
				memcpy(p->rule_buckets, loaded.rule_buckets, sizeof(int) * loaded.nrules);
				p->rule_segments = MemoryContextAlloc(policy_cxt, sizeof(int) * loaded.nrules);
				memcpy(p->rule_segments, loaded.rule_segments, sizeof(int) * loaded.nrules);
				p->rule_lower = MemoryContextAlloc(policy_cxt, sizeof(char *) * loaded.nrules);
				p->rule_upper = MemoryContextAlloc(policy_cxt, sizeof(char *) * loaded.nrules);
				p->rule_values = MemoryContextAlloc(policy_cxt, sizeof(char *) * loaded.nrules);
				{
					/* The strings themselves live in the context of the
					 * cache, not in the one of the caller, which dies with
					 * the plan */
					MemoryContext old = MemoryContextSwitchTo(policy_cxt);

					for (int i = 0; i < loaded.nrules; i++)
					{
						p->rule_lower[i] = loaded.rule_lower[i] != NULL ?
							pstrdup(loaded.rule_lower[i]) : NULL;
						p->rule_upper[i] = loaded.rule_upper[i] != NULL ?
							pstrdup(loaded.rule_upper[i]) : NULL;
						p->rule_values[i] = loaded.rule_values[i] != NULL ?
							pstrdup(loaded.rule_values[i]) : NULL;
					}
					MemoryContextSwitchTo(old);
				}
			}
		}
	}

	if (!entry->distributed)
		return false;

	/* A copy, as an invalidation may drop the entry while the caller works */
	*policy = entry->policy;
	if (policy->keys != NULL)
	{
		policy->keys = palloc(sizeof(AttrNumber) * policy->nkeys);
		memcpy(policy->keys, entry->policy.keys, sizeof(AttrNumber) * policy->nkeys);
	}
	if (policy->map != NULL)
	{
		policy->map = palloc(sizeof(int) * policy->nbuckets);
		memcpy(policy->map, entry->policy.map, sizeof(int) * policy->nbuckets);
	}
	return true;
}

/*
 * gp.policy_changed(relation): make every session read the policy of a table
 * again, as the table is distributed now
 */
Datum
gp_policy_changed(PG_FUNCTION_ARGS)
{
	CacheInvalidateRelcacheByRelid(PG_GETARG_OID(0));
	PG_RETURN_VOID();
}

/*
 * Distribute a new table by its first column that can be a key: one with a
 * hash function that is not generated and does not have a nondeterministic
 * collation.  A table without such a column stays on the coordinator.  It
 * is what gp.default_distribution = first_column wants of CREATE TABLE.
 */
void
gp_distribute_by_default(Oid relid)
{
	const char *sql = "SELECT gp.distribute($1, ARRAY[$2::pg_catalog.name])";
	Oid			argtypes[2] = {REGCLASSOID, TEXTOID};
	Datum		args[2];
	Relation	rel;
	TupleDesc	tupdesc;
	char	   *column = NULL;
	Oid			saved_userid;
	int			saved_seccontext;

	if (creating_extension || !OidIsValid(get_extension_oid("gp", true)))
		return;

	rel = relation_open(relid, NoLock);
	tupdesc = RelationGetDescr(rel);
	if (rel->rd_rel->relkind == RELKIND_RELATION ||
		rel->rd_rel->relkind == RELKIND_PARTITIONED_TABLE)
	{
		for (int i = 0; i < tupdesc->natts && column == NULL; i++)
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, i);

			if (att->attisdropped || att->attgenerated ||
				!OidIsValid(GetDefaultOpClass(att->atttypid, HASH_AM_OID)) ||
				(OidIsValid(att->attcollation) &&
				 !get_collation_isdeterministic(att->attcollation)))
				continue;
			column = pstrdup(NameStr(att->attname));
		}
	}
	relation_close(rel, NoLock);
	if (column == NULL)
		return;

	args[0] = ObjectIdGetDatum(relid);
	args[1] = CStringGetTextDatum(column);

	/* gp.distribute() is for superusers */
	GetUserIdAndSecContext(&saved_userid, &saved_seccontext);
	SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID,
						   saved_seccontext | SECURITY_LOCAL_USERID_CHANGE);
	SPI_connect();
	if (SPI_execute_with_args(sql, 2, argtypes, args, NULL, false, 0) != SPI_OK_SELECT)
		elog(ERROR, "could not distribute the new table");
	SPI_finish();
	SetUserIdAndSecContext(saved_userid, saved_seccontext);
}

/*
 * gp.check_distribution_key(relation, attnums): fail unless the columns
 * may be a distribution key
 */
Datum
gp_check_distribution_key(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	ArrayType  *attnums = PG_GETARG_ARRAYTYPE_P(1);
	Datum	   *elems;
	int			nelems;

	deconstruct_array_builtin(attnums, INT2OID, &elems, NULL, &nelems);
	for (int i = 0; i < nelems; i++)
	{
		AttrNumber	attnum = DatumGetInt16(elems[i]);
		Oid			typid;
		int32		typmod;
		Oid			collation;

		get_atttypetypmodcoll(relid, attnum, &typid, &typmod, &collation);
		(void) gp_hash_proc(typid);
		if (OidIsValid(collation) && !get_collation_isdeterministic(collation))
			ereport(ERROR,
					errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					errmsg("column \"%s\" has a nondeterministic collation",
						   get_attname(relid, attnum, false)),
					errdetail("Its hash depends on the collation."));
	}

	PG_RETURN_VOID();
}
