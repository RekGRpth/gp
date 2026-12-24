# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# A nonrecursive CTE has a locus of its own through PlannedStmt.subplans.
# Projection, a condition, sort and limit above CteScan preserve it.  An
# aggregate CTE runs on the segments even when the outer query keeps its
# join, its sublinks and its aggregates on the coordinator

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run { return $coordinator->safe_psql('postgres', shift); }
sub plan_for { return $coordinator->safe_psql('postgres', "EXPLAIN (COSTS OFF) $_[0]"); }
sub vplan_for { return $coordinator->safe_psql('postgres', "EXPLAIN (VERBOSE, COSTS OFF) $_[0]"); }
sub local_query
{
	my ($query) = @_;

	$query =~ s/\bt\b/l/g;
	$query =~ s/\br\b/lr/g;
	$query =~ s/\bu\b/lu/g;
	$query =~ s/\bw\b/lw/g;
	$query =~ s/\bp\b/lp/g;
	return $query;
}

run('CREATE TABLE t (a int, b text, v numeric)');
run("SELECT gp.distribute('t', ARRAY['a'])");
run("INSERT INTO t VALUES (1, 'x', 1), (1, 'y', 2), (2, 'x', 3), (2, 'y', 4)");
run('CREATE TABLE r (a int)');
run("SELECT gp.distribute('r', NULL)");
run('INSERT INTO r VALUES (10), (20)');
run('CREATE TABLE u (b text, n int)');
run("SELECT gp.distribute('u', ARRAY['b'])");
run("INSERT INTO u VALUES ('x', 1), ('y', 2)");
run('CREATE TABLE w (b text, c int, n int)');
run("SELECT gp.distribute('w', ARRAY['c'])");
run("INSERT INTO w VALUES ('x', 1, 5), ('y', 2, 6)");
run('CREATE TABLE l AS SELECT * FROM t');
run('CREATE TABLE lr AS SELECT * FROM r');
run('CREATE TABLE lu AS SELECT * FROM u');

like(plan_for('WITH s AS MATERIALIZED (SELECT a, b, v FROM t) SELECT a, b, v FROM s'),
	qr/GpSlice/, 'a nonrecursive CTE runs on the segments');
unlike(plan_for('WITH s AS MATERIALIZED (SELECT a, b, v FROM t) SELECT a, b, v FROM s'),
	qr/GpMotion/, 'a CTE needs no motion');
like(plan_for('WITH s AS MATERIALIZED (SELECT a FROM t) SELECT a FROM s WHERE a > 1'),
	qr/GpSlice/, 'a condition above CteScan keeps its locus');
like(plan_for('WITH s AS MATERIALIZED (SELECT a FROM t) SELECT a + 1 FROM s ORDER BY 1'),
	qr/GpSlice/, 'a projection above CteScan keeps its locus');
like(plan_for('WITH s AS MATERIALIZED (SELECT a FROM t) SELECT a FROM s ORDER BY a LIMIT 2'),
	qr/GpSlice/, 'sort and limit stay above the CTE');
like(plan_for('WITH s AS MATERIALIZED (SELECT a FROM r) SELECT a FROM s ORDER BY a'),
	qr/GpSlice/, 'a replicated CTE uses one segment');
unlike(plan_for('WITH s AS MATERIALIZED (SELECT a FROM t) SELECT s.a, t.a FROM s, t'),
	qr/GpSlice/, 'a join of the outer query stays on the coordinator');
unlike(plan_for('WITH s AS MATERIALIZED (SELECT a FROM t), q AS (SELECT a FROM s) SELECT a FROM q'),
	qr/GpSlice/, 'two CTEs stay on the coordinator');
unlike(plan_for('WITH RECURSIVE s(a) AS (SELECT 1 UNION ALL SELECT a + 1 FROM s WHERE a < 3) SELECT a FROM s'),
	qr/GpSlice/, 'a recursive CTE stays on the coordinator');

# An aggregate CTE runs on the segments as a subplan of its own, and the
# join, the sublinks and the aggregates of the outer query stay above it
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b) SELECT * FROM s'),
	qr/GpSlice/, 'an aggregate CTE runs on the segments');
like(plan_for('WITH s AS MATERIALIZED (SELECT a, count(*) AS c FROM t GROUP BY a) SELECT * FROM s'),
	qr/GpSlice/, 'an aggregate CTE grouped by the key runs on the segments');
unlike(plan_for('WITH s AS MATERIALIZED (SELECT a, count(*) AS c FROM r GROUP BY a) SELECT * FROM s'),
	qr/GpSlice/, 'an aggregate CTE of a replicated table reads the copy');
like(plan_for("WITH s AS MATERIALIZED (SELECT b, sum(v) AS total FROM t GROUP BY b)
	SELECT s.b, s.total FROM s, t WHERE s.b = t.b
	  AND s.total = (SELECT max(total) FROM s)"),
	qr/GpSlice/, 'a join and a sublink of the outer query keep the aggregate CTE on the segments');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b) SELECT count(*) FROM s'),
	qr/GpSlice/, 'an aggregate above the CTE keeps the aggregate CTE on the segments');
unlike(plan_for('WITH s AS MATERIALIZED (SELECT b, sum(v) AS total FROM t GROUP BY b ORDER BY total DESC) SELECT * FROM s'),
	qr/GpSlice/, 'an ORDER BY inside the CTE stays on the coordinator');

like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b), q AS MATERIALIZED (SELECT * FROM s) SELECT * FROM q'),
	qr/GpSlice/, 'an aggregate CTE under another CTE runs on the segments');

# A CTE whose body is a UNION ALL has the slices of the branches in its
# subplan, and the scans of the CTE read their answers as before
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS t FROM t GROUP BY b UNION ALL SELECT b, count(*) FROM u GROUP BY b) SELECT * FROM s'),
	qr/GpSlice/, 'a UNION ALL of aggregates is the body of a CTE on the segments');
unlike(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS t FROM t GROUP BY b UNION ALL SELECT b, count(*) FROM u GROUP BY b) SELECT * FROM s'),
	qr/GpGather/, 'every branch of the CTE answers on the segments');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS t FROM t GROUP BY b UNION ALL SELECT b, count(*) FROM u GROUP BY b) SELECT s1.b, s1.t + s2.t FROM s s1 JOIN s s2 ON s1.b = s2.b'),
	qr/GpSlice/, 'a join of the scans of the union CTE keeps its slices');
like(plan_for('WITH s AS MATERIALIZED (SELECT t.b, count(*) AS t FROM t JOIN u ON t.b = u.b GROUP BY t.b UNION ALL SELECT t.b, count(*) FROM t JOIN u ON t.b = u.b WHERE a > 1 GROUP BY t.b) SELECT * FROM s'),
	qr/GpSlice/, 'a join of a branch of the CTE is answered on the segments');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS t FROM t GROUP BY b UNION ALL SELECT b, count(*) FROM u GROUP BY b ORDER BY b) SELECT * FROM s'),
	qr/GpSlice/, 'an ORDER BY of the union stays above the slices of the branches');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS t FROM t GROUP BY b UNION ALL SELECT b, count(*) FROM u GROUP BY b), q AS MATERIALIZED (SELECT * FROM s) SELECT * FROM q'),
	qr/GpSlice/, 'a union CTE under another CTE runs on the segments');

# A CTE whose body is an INTERSECT or an EXCEPT keeps its SetOp on the
# coordinator, and the branches of the body run on the segments
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b INTERSECT SELECT b, count(*) FROM u GROUP BY b) SELECT * FROM s'),
	qr/SetOp/, 'an INTERSECT body of a CTE keeps its SetOp');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b INTERSECT SELECT b, count(*) FROM u GROUP BY b) SELECT * FROM s'),
	qr/GpSlice/, 'the branches of an INTERSECT body run on the segments');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b EXCEPT SELECT b, count(*) FROM u GROUP BY b) SELECT * FROM s'),
	qr/GpSlice/, 'the branches of an EXCEPT body run on the segments');
like(plan_for('WITH s AS MATERIALIZED (SELECT t.b, count(*) AS c FROM t JOIN u ON t.b = u.b GROUP BY t.b INTERSECT SELECT b, count(*) FROM u GROUP BY b) SELECT * FROM s'),
	qr/GpSlice/, 'a join of a branch of an INTERSECT body is answered on the segments');

# Every CTE of the query with a body the machinery takes runs on the
# segments, whatever the bodies of the other CTEs are
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b), q AS MATERIALIZED (SELECT b, count(*) AS c FROM u GROUP BY b) SELECT s.c + q.c FROM s JOIN q ON s.b = q.b'),
	qr/GpSlice/, 'two aggregate CTEs run on the segments');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b UNION ALL SELECT b, count(*) FROM u GROUP BY b), q AS MATERIALIZED (SELECT b, count(*) AS c FROM u GROUP BY b) SELECT s.c + q.c FROM s JOIN q ON s.b = q.b'),
	qr/GpSlice/, 'a union CTE and an aggregate CTE run on the segments');
like(plan_for('WITH s AS MATERIALIZED (SELECT t.b, count(*) AS c FROM t JOIN u ON t.b = u.b GROUP BY t.b), q AS MATERIALIZED (SELECT b, count(*) AS c FROM u GROUP BY b) SELECT s.c + q.c FROM s JOIN q ON s.b = q.b'),
	qr/GpSlice/, 'a join CTE and an aggregate CTE run on the segments');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b), q AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b) SELECT s.c + q.c FROM s JOIN q ON s.b = q.b'),
	qr/GpSlice/, 'two aggregate CTEs over one table run on the segments');

# A sorted aggregate of a CTE hands the order of its groups up, and the
# replacement keeps it with a sort of its own
like(plan_for('WITH s AS MATERIALIZED (SELECT t.b, count(*) AS c FROM t JOIN u ON t.b = u.b GROUP BY t.b) SELECT * FROM s ORDER BY b'),
	qr/Sort/, 'an ORDER BY over a join CTE keeps a sort');

# The columns of the replaced subplan deparse against the whole statement
like($coordinator->safe_psql('postgres',
	'EXPLAIN (VERBOSE, COSTS OFF) WITH s AS MATERIALIZED
		(SELECT b AS bb, sum(v) AS total FROM t GROUP BY bb)
		SELECT * FROM s'),
	qr/Output: s\.bb, s\.total/,
	'the columns of the aggregate CTE deparse against the statement');

# The join of an aggregate CTE with a table runs on the segments when every
# grouping column of the CTE is equated with a column of the table
like(plan_for('WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t FROM s, t WHERE s.b = t.b'),
	qr/GpSlice/, 'the join of an aggregate CTE runs on the segments');
unlike(plan_for('WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t FROM s, t WHERE s.b = t.b'),
	qr/CTE Scan/, 'the join of an aggregate CTE needs no scan of the CTE');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t, t.a FROM s LEFT JOIN t ON s.b = t.b'),
	qr/GpSlice/, 'a left join with the CTE kept runs on the segments');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t, t.a FROM t LEFT JOIN s ON s.b = t.b'),
	qr/GpSlice/, 'a left join with the table kept runs on the segments');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t, u.n FROM s LEFT JOIN u ON s.b = u.b'),
	qr/GpSlice/, 'the CTE meets a table keyed by its grouping column where it stands');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, count(DISTINCT a) AS c FROM t GROUP BY b) SELECT s.b, s.c FROM s, t WHERE s.b = t.b'),
	qr/GpSlice/, 'a distinct aggregate in the CTE joins when the groups are hashed');
like(plan_for('WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t FROM s FULL JOIN t ON s.b = t.b'),
	qr/CTE Scan/, 'a full join of the CTE keeps the scan of the CTE');

# The join of an aggregate CTE with the answer of its own aggregate above
# (an InitPlan) runs on the segments: the filter of the InitPlan carries
# onto the replacement, whose share of the CTE knows nothing of the whole
like(plan_for("WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b)
	SELECT s.b, s.t FROM s, t WHERE s.b = t.b AND s.t = (SELECT max(t) FROM s)"),
	qr/GpSlice/, 'the join with the aggregate of the CTE runs on the segments');
unlike(plan_for("WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b)
	SELECT s.b, s.t FROM s, t WHERE s.b = t.b AND s.t = (SELECT max(t) FROM s)"),
	qr/Join/, 'the join with the aggregate of the CTE needs no join above');
like(plan_for("WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b)
	SELECT s.b, s.t, u.n FROM s LEFT JOIN u ON s.b = u.b WHERE s.t = (SELECT max(t) FROM s)"),
	qr/GpSlice/, 'the join with the aggregate keeps the table keyed by the grouping');
like(plan_for("WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b)
	SELECT s.b, s.t, t.a FROM s JOIN t ON s.b = t.b AND s.t = (SELECT max(t) FROM s)"),
	qr/Join/, 'a sublink in the condition of the join keeps the join above');
like(plan_for("WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b)
	SELECT s.b, s.t, u.n FROM s LEFT JOIN u ON s.b = u.b
	  AND s.t = (SELECT max(t) FROM s)"),
	qr/Join/, 'a sublink in the condition of an outer join keeps the join above');

# A self-join of one CTE, two references of it and more and nothing else,
# answers by one fragment: every segment computes the whole CTE for the
# buckets the column the join pairs by assigns to it and joins the shares
# there.  The query carries WITH s AS in its remote SQL, and nothing else
# of the query does
like(vplan_for('WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b) SELECT s1.a, s1.b, s2.total FROM s s1 JOIN s s2 ON s1.b = s2.b'),
	qr/GpSlice/, 'a self-join of one CTE answers by one fragment');
like(vplan_for('WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b) SELECT s1.a, s1.b, s2.total FROM s s1 JOIN s s2 ON s1.b = s2.b'),
	qr/WITH s AS/, 'the remote SQL of the self-join carries the CTE');
unlike(vplan_for('WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b) SELECT s1.a, s1.b, s2.total FROM s s1 JOIN s s2 ON s1.b = s2.b'),
	qr/CTE Scan/, 'the self-join keeps no CteScan on the coordinator');
like(vplan_for('WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b UNION ALL SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b WHERE t.a > 0 GROUP BY t.a, u.b) SELECT s1.a, s1.b, s2.total FROM s s1 JOIN s s2 ON s1.b = s2.b'),
	qr/WITH s AS/, 'the self-join of a union CTE answers by one fragment');
like(vplan_for('WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b) SELECT s1.a, s1.b, s2.total FROM s s1 JOIN s s2 ON s1.b = s2.b ORDER BY s1.a, s1.b, s2.total LIMIT 3'),
	qr/GpSlice/, 'the sort and the limit of the self-join stay above the fragment');
like(vplan_for('WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b) SELECT s1.a, s1.b, s2.total FROM s s1 JOIN s s2 ON s1.b = s2.b ORDER BY s1.a, s1.b, s2.total LIMIT 3'),
	qr/WITH s AS/, 'the fragment answers the sorted and limited self-join too');
unlike(vplan_for('WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b) SELECT count(*) FROM s s1 CROSS JOIN s s2'),
	qr/WITH s AS/, 'a cross join of the references pairs by nothing');
like(vplan_for('WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b) SELECT s1.a, s2.total FROM s s1 JOIN s s2 ON s1.b = s2.b AND s1.a > s2.a'),
	qr/WITH s AS/, 'an inequality of another column leaves the pairing intact');
like(vplan_for('WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, min(v) AS lo, max(v) AS hi FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b) SELECT s1.a, s2.lo FROM s s1 JOIN s s2 ON s1.b = s2.b'),
	qr/WITH s AS/, 'min and max of the body combine on the segments');
unlike(vplan_for('WITH s AS MATERIALIZED (SELECT t.a AS a, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a) SELECT s1.total, s2.total FROM s s1 JOIN s s2 ON s1.total = s2.total'),
	qr/WITH s AS/, 'the join may not pair by an aggregate');
unlike(vplan_for('WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b), q AS MATERIALIZED (SELECT a FROM t) SELECT s1.b FROM s s1 JOIN q ON s1.a = q.a JOIN s s2 ON s1.b = s2.b'),
	qr/WITH s AS/, 'a mixed FROM of two CTEs and a table stays on the coordinator');

my @selfjoin = (
	'WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b) SELECT s1.a, s1.b, s2.total FROM s s1 JOIN s s2 ON s1.b = s2.b ORDER BY s1.a, s1.b, s2.total',
	'WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b UNION ALL SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b WHERE t.a > 0 GROUP BY t.a, u.b) SELECT s1.a, s1.b, s2.total FROM s s1 JOIN s s2 ON s1.b = s2.b ORDER BY s1.a, s1.b, s2.total',
	'WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, min(v) AS lo, max(v) AS hi FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b) SELECT s1.a, s1.lo, s2.hi FROM s s1 JOIN s s2 ON s1.b = s2.b ORDER BY s1.a, s1.lo, s2.hi',
	'WITH s AS MATERIALIZED (SELECT b, avg(v) AS mean FROM t GROUP BY b) SELECT s1.b, s2.mean FROM s s1 JOIN s s2 ON s1.b = s2.b ORDER BY s1.b, s2.mean',
	'WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total, count(*) AS n FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b) SELECT s1.a, s1.total / s1.n FROM s s1 JOIN s s2 ON s1.b = s2.b ORDER BY s1.a, s1.total, s1.n',
	'WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b) SELECT s1.a, s1.b FROM s s1 JOIN s s2 ON s1.b = s2.b ORDER BY s1.a, s1.b LIMIT 2',
);
is(run($_), run(local_query($_)),
	"the same answer as on the coordinator: $_")
	foreach (@selfjoin);

# The join of the references can sit behind a wrapper, a derived table that
# carries no clause of its own: the analysis and the fragment read the join
# through it, and the answer comes by one fragment the same way.  A wrapper
# with a condition or a limit of its own keeps the join behind it: the
# query answers the way it did before, over the scans of the CTE.  The
# condition of the query itself rides in the fragment with the join
my $wrapped_cte = 'WITH s AS MATERIALIZED (SELECT t.a AS a, u.b AS b, sum(t.v) AS total FROM t JOIN u ON t.b = u.b GROUP BY t.a, u.b)';
my $wrapped_join = 'SELECT s1.a, s1.b, s2.total FROM s s1 JOIN s s2 ON s1.b = s2.b';
like(vplan_for("$wrapped_cte SELECT * FROM ($wrapped_join) x ORDER BY a, b, total"),
	qr/Remote SQL: WITH/, 'the join of the references answers by one fragment behind a wrapper');
unlike(vplan_for("$wrapped_cte SELECT * FROM ($wrapped_join) x ORDER BY a, b, total"),
	qr/CTE Scan/, 'the wrapper keeps no CteScan on the coordinator');
like(vplan_for("$wrapped_cte SELECT * FROM (SELECT * FROM ($wrapped_join) y) x ORDER BY a, b, total"),
	qr/Remote SQL: WITH/, 'the join answers by one fragment behind two wrappers');
unlike(vplan_for("$wrapped_cte SELECT * FROM ($wrapped_join ORDER BY a, b, total) x"),
	qr/WITH s AS/, 'an order of the wrapper keeps the join behind it');
unlike(vplan_for("$wrapped_cte SELECT * FROM (SELECT * FROM ($wrapped_join) y LIMIT 2) x"),
	qr/WITH s AS/, 'a limit of the wrapper keeps the join behind it');
like(vplan_for("$wrapped_cte SELECT * FROM ($wrapped_join) x WHERE a > 1"),
	qr/Remote SQL: WITH/, 'a condition of the query rides in the fragment with the join');
	unlike(vplan_for("$wrapped_cte SELECT * FROM ($wrapped_join) x WHERE a > (extract(year from now()))::int"),
	qr/Remote SQL: WITH/, 'a condition with a function of the server keeps the join behind it');
	is(run("$wrapped_cte SELECT * FROM ($wrapped_join) x WHERE a > 1 ORDER BY a, b, total"),
	run(local_query("$wrapped_cte SELECT * FROM ($wrapped_join) x WHERE a > 1 ORDER BY a, b, total")),
	'the wrapped join under a condition answers the same as on the coordinator');
is(run("$wrapped_cte SELECT * FROM ($wrapped_join) x ORDER BY a, b, total"),
	run(local_query("$wrapped_cte SELECT * FROM ($wrapped_join) x ORDER BY a, b, total")),
	'the wrapped join answers the same as on the coordinator');
is(run("$wrapped_cte SELECT * FROM (SELECT * FROM ($wrapped_join) y) x ORDER BY a, b, total"),
	run(local_query("$wrapped_cte SELECT * FROM (SELECT * FROM ($wrapped_join) y) x ORDER BY a, b, total")),
	'the join behind two wrappers answers the same as on the coordinator');

my @queries = (
	'WITH s AS MATERIALIZED (SELECT a, b, v FROM t) SELECT a, b, v FROM s ORDER BY a, b',
	'WITH s AS MATERIALIZED (SELECT a FROM t) SELECT a FROM s WHERE a > 1 ORDER BY a',
	'WITH s AS MATERIALIZED (SELECT a FROM t) SELECT a + 1 FROM s ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT a FROM t) SELECT a FROM s ORDER BY a LIMIT 2',
	'WITH s AS MATERIALIZED (SELECT a FROM r) SELECT a FROM s ORDER BY a',
	'WITH s AS MATERIALIZED (SELECT a FROM t) SELECT s.a, t.a FROM s, t ORDER BY s.a, t.a',
	'WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b) SELECT * FROM s ORDER BY b',
	'WITH s AS MATERIALIZED (SELECT a, count(*) AS c FROM t GROUP BY a) SELECT * FROM s ORDER BY a',
	'WITH s AS MATERIALIZED (SELECT b, v, sum(v) AS total FROM t GROUP BY b, v) SELECT * FROM s ORDER BY b, v',
	'WITH s AS MATERIALIZED (SELECT a, b, sum(v) AS total FROM t GROUP BY a, b) SELECT * FROM s ORDER BY a, b',
	'WITH s AS MATERIALIZED (SELECT a, count(*) AS c FROM r GROUP BY a) SELECT * FROM s ORDER BY a',
	'WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b) SELECT count(*) FROM s',
	'WITH s AS MATERIALIZED (SELECT b, sum(v) AS total FROM t GROUP BY b)
		SELECT s.b, s.total FROM s, t WHERE s.b = t.b
		  AND s.total = (SELECT max(total) FROM s) ORDER BY s.b',
	'WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t FROM s, t WHERE s.b = t.b ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t, t.a FROM s LEFT JOIN t ON s.b = t.b ORDER BY 1, 3',
	'WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t, t.a FROM t LEFT JOIN s ON s.b = t.b ORDER BY 1, 3',
	'WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t, t.a FROM s RIGHT JOIN t ON s.b = t.b ORDER BY 1, 3',
	'WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t, u.n FROM s LEFT JOIN u ON s.b = u.b ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT b, count(DISTINCT a) AS c FROM t GROUP BY b) SELECT s.b, s.c FROM s, t WHERE s.b = t.b ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t FROM s FULL JOIN t ON s.b = t.b ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t FROM s, t WHERE s.b = t.b AND s.t = (SELECT max(t) FROM s) ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t, t.a FROM s, t WHERE s.b = t.b AND s.t > (SELECT min(t) FROM s) ORDER BY 1, 3',
	'WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t, u.n FROM s LEFT JOIN u ON s.b = u.b WHERE s.t = (SELECT max(t) FROM s) ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t, t.a FROM s JOIN t ON s.b = t.b AND s.t = (SELECT max(t) FROM s) ORDER BY 1, 3',
	'WITH s AS MATERIALIZED (SELECT b, sum(v) AS t FROM t GROUP BY b) SELECT s.b, s.t, u.n FROM s LEFT JOIN u ON s.b = u.b AND s.t = (SELECT max(t) FROM s) ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT b, count(*) AS t FROM t GROUP BY b UNION ALL SELECT b, count(*) FROM u GROUP BY b) SELECT * FROM s ORDER BY 1, 2',
	'WITH s AS MATERIALIZED (SELECT b, count(*) AS t FROM t GROUP BY b UNION ALL SELECT b, count(*) FROM u GROUP BY b) SELECT s1.b, s1.t + s2.t FROM s s1 JOIN s s2 ON s1.b = s2.b ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT t.b, count(*) AS t FROM t JOIN u ON t.b = u.b GROUP BY t.b UNION ALL SELECT t.b, count(*) FROM t JOIN u ON t.b = u.b WHERE a > 1 GROUP BY t.b) SELECT * FROM s ORDER BY 1, 2',
	'WITH s AS MATERIALIZED (SELECT b, count(*) AS t FROM t GROUP BY b UNION ALL SELECT b, count(*) FROM u GROUP BY b ORDER BY b) SELECT * FROM s',
	'WITH s AS MATERIALIZED (SELECT b, count(*) AS t FROM t GROUP BY b UNION ALL SELECT b, count(*) FROM u GROUP BY b) SELECT count(*) FROM s',
	'WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b), q AS MATERIALIZED (SELECT b, count(*) AS c FROM u GROUP BY b) SELECT s.b, s.c + q.c FROM s JOIN q ON s.b = q.b ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b UNION ALL SELECT b, count(*) FROM u GROUP BY b), q AS MATERIALIZED (SELECT b, count(*) AS c FROM u GROUP BY b) SELECT s.b, s.c + q.c FROM s JOIN q ON s.b = q.b ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT t.b, count(*) AS c FROM t JOIN u ON t.b = u.b GROUP BY t.b), q AS MATERIALIZED (SELECT b, count(*) AS c FROM u GROUP BY b) SELECT s.b, s.c + q.c FROM s JOIN q ON s.b = q.b ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b), q AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b) SELECT s.b, s.c + q.c FROM s JOIN q ON s.b = q.b ORDER BY 1',
	'WITH s AS MATERIALIZED (SELECT t.b, count(*) AS c FROM t JOIN u ON t.b = u.b GROUP BY t.b) SELECT * FROM s ORDER BY b',
	'WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b INTERSECT SELECT b, count(*) FROM u GROUP BY b) SELECT * FROM s ORDER BY 1, 2',
	'WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b EXCEPT SELECT b, count(*) FROM u GROUP BY b) SELECT * FROM s ORDER BY 1, 2',
	'WITH s AS MATERIALIZED (SELECT t.b, count(*) AS c FROM t JOIN u ON t.b = u.b GROUP BY t.b INTERSECT SELECT b, count(*) FROM u GROUP BY b) SELECT * FROM s ORDER BY 1, 2',
	'WITH s AS MATERIALIZED (SELECT b, count(*) AS c FROM t GROUP BY b INTERSECT SELECT b, count(*) FROM u GROUP BY b) SELECT * FROM s ORDER BY 1 DESC LIMIT 2',
);
foreach my $query (@queries)
{
	is(run($query), run(local_query($query)),
		"the same answer as on the coordinator: $query");
}

# A window that groups in a body of a CTE — a window over the aggregates
# of a grouping — rides the fragment of the single segment: the statement
# replays there whole, and the bodies of the CTEs it reads walk as levels
# of their own.  A CTE that reads itself never ends the walk, and a body
# that modifies rows is no level of a select: such a statement keeps the
# plan of the coordinator
my $window_body = '(SELECT t.b, r.a, sum(t.v) AS total,
		sum(sum(t.v)) OVER (PARTITION BY t.b ORDER BY r.a) AS running
		FROM t, r GROUP BY t.b, r.a)';
my @window_ctes = (
	"WITH s AS $window_body SELECT * FROM s ORDER BY b, a",
	"WITH unused AS (SELECT b, sum(v) AS t, sum(sum(v)) OVER (PARTITION BY b) AS c FROM t GROUP BY b), s AS $window_body SELECT * FROM s ORDER BY b, a",
	"WITH s AS $window_body SELECT s1.b, s1.a, s2.running FROM s s1 JOIN s s2 ON s1.b = s2.b AND s1.a = s2.a ORDER BY 1, 2",
);
foreach my $query (@window_ctes)
{
	like(vplan_for($query), qr/WITH \w+ AS/,
		"the window over the grouping in a CTE body rides one fragment: $query");
	is(run($query), run(local_query($query)),
		"the same answer as on the coordinator: $query");
}
unlike(vplan_for($window_ctes[0]), qr/CTE Scan/,
	'the window of the CTE body keeps no CteScan on the coordinator');
like(vplan_for($window_ctes[1]), qr/WITH unused AS/,
	'a CTE nothing reads walks with the CTEs the statement reads');
like(vplan_for($window_ctes[0]), qr/gp_partial/,
	'the aggregates under the window of a CTE body ride the pull as partials');

# Two tables that sit by the hash of one key and join by it keep the
# partial of their level: every row of their join sits on one segment.  A
# join by expressions of the keys spreads the pairs over the segments, and
# the pull carries the rows of the tables then
run('CREATE TABLE p (a int, m int)');
run("SELECT gp.distribute('p', ARRAY['a'])");
run('INSERT INTO p VALUES (1, 10), (2, 20)');
run('CREATE TABLE lp AS SELECT * FROM p');
my $key_join = 'WITH s AS (SELECT t.b, r.a, sum(t.v) AS total,
		sum(sum(t.v)) OVER (PARTITION BY t.b ORDER BY r.a) AS running
		FROM t, p, r WHERE t.a = p.a GROUP BY t.b, r.a)
	SELECT * FROM s ORDER BY b, a';
like(vplan_for($key_join), qr/gp_partial/,
	'two tables that join by their key ride the pull as partials');
is(run($key_join), run(local_query($key_join)),
	'the same answer as on the coordinator: the join by the key');
my $other_join = 'WITH s AS (SELECT t.b, r.a, sum(t.v) AS total,
		sum(sum(t.v)) OVER (PARTITION BY t.b ORDER BY r.a) AS running
		FROM t, p, r WHERE t.a + 0 = p.a + 1 GROUP BY t.b, r.a)
	SELECT * FROM s ORDER BY b, a';
unlike(vplan_for($other_join), qr/gp_partial/,
	'a join by expressions of the keys keeps the pull of the rows');
like(vplan_for($other_join), qr/WITH s AS/,
	'a join by expressions of the keys rides one fragment all the same');
is(run($other_join), run(local_query($other_join)),
	'the same answer as on the coordinator: the join by expressions');

# Two columns of one name in the answer — a join of two references to the
# CTE — ride the fragment as well
my $same_name = "WITH s AS $window_body SELECT s1.*, s2.running FROM s s1 JOIN s s2 ON s1.b = s2.b AND s1.a = s2.a ORDER BY 1, 2";
like(vplan_for($same_name), qr/WITH s AS/,
	'two columns of one name ride one fragment');
is(run($same_name), run(local_query($same_name)),
	'the same answer as on the coordinator: two columns of one name');

# A recursive CTE keeps the statement on the coordinator
my $recursive_cte = "WITH RECURSIVE q(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM q WHERE n < 3), s AS $window_body SELECT s.*, (SELECT max(n) FROM q) AS m FROM s ORDER BY b, a";
unlike(plan_for($recursive_cte), qr/GpSlice/,
	'a recursive CTE keeps the statement on the coordinator');
is(run($recursive_cte), run(local_query($recursive_cte)),
	'the same answer as on the coordinator: the recursive CTE');
# A body that modifies rows of a table of the coordinator keeps the
# statement on the coordinator
unlike($coordinator->safe_psql('postgres',
	"CREATE TEMP TABLE td AS SELECT a, b, v FROM t; EXPLAIN (COSTS OFF) WITH d AS (DELETE FROM td RETURNING a), s AS $window_body SELECT s.*, (SELECT count(*) FROM d) AS deleted FROM s ORDER BY b, a"),
	qr/GpSlice/, 'a body that modifies rows keeps the statement on the coordinator');

$_->stop foreach (@segments, $coordinator);

done_testing();
