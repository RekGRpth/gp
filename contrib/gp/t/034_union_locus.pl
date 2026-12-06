# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# A UNION ALL keeps the hashed locus when all its branches are compatible:
# every key of a group stays on its segment, and the coordinator only appends
# the answers.  Other distributions and UNION DISTINCT stay on the coordinator

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run { return $coordinator->safe_psql('postgres', shift); }
sub plan_for { return $coordinator->safe_psql('postgres', "EXPLAIN (COSTS OFF) $_[0]"); }
sub local_query
{
	my ($query) = @_;

	$query =~ s/\bt1\b/lt1/g;
	$query =~ s/\bt2\b/lt2/g;
	$query =~ s/\bt3\b/lt3/g;
	$query =~ s/\bm1\b/lm1/g;
	$query =~ s/\bm2\b/lm2/g;
	$query =~ s/\br1\b/lr1/g;
	$query =~ s/\br2\b/lr2/g;
	$query =~ s/\bs1\b/ls1/g;
	$query =~ s/\bs2\b/ls2/g;
	$query =~ s/\bd1\b/ld1/g;
	$query =~ s/\bh1\b/lh1/g;
	$query =~ s/\bx1\b/lx1/g;
	$query =~ s/\bx2\b/lx2/g;
	$query =~ s/\bj1\b/lj1/g;
	$query =~ s/\bj2\b/lj2/g;
	$query =~ s/\bjsmall\b/ljsmall/g;
	$query =~ s/\bjbig\b/ljbig/g;
	return $query;
}

# A parallel Gather must be removed above a distributed union, not duplicated
sub parallel_query
{
	my ($query) = @_;

	return $coordinator->safe_psql('postgres',
		"SET debug_parallel_query = on;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET min_parallel_table_scan_size = 0;
SET max_parallel_workers_per_gather = 2;
$query");
}

run('CREATE TABLE t1 (a int, b text)');
run("SELECT gp.distribute('t1', ARRAY['a'])");
run('CREATE TABLE t2 (a int, b text)');
run("SELECT gp.distribute('t2', ARRAY['a'])");
run('CREATE TABLE t3 (a int, b text)');
run("SELECT gp.distribute('t3', ARRAY['a'])");
run("INSERT INTO t1 VALUES (1, 'a'), (2, 'b'), (4, 'd')");
run("INSERT INTO t2 VALUES (2, 'bb'), (3, 'c'), (5, 'e')");
run("INSERT INTO t3 VALUES (6, 'f'), (7, 'g')");

# A different colocation map, as after a cluster grew and moved its buckets
run(<<'SQL');
INSERT INTO gp.colocation_groups (key_types, nbuckets, map)
SELECT key_types, nbuckets,
       (SELECT array_agg(map[(i % 1024) + 1] ORDER BY i) FROM generate_series(1, 1024) i)
FROM gp.colocation_groups WHERE colocation_id = 1
SQL
run(<<'SQL');
UPDATE gp.distribution_policy p
SET colocation_id = (SELECT max(colocation_id) FROM gp.colocation_groups)
WHERE p.relid = 't3'::regclass
SQL
run("SELECT gp.policy_changed('t3')");

# The rows of t3 take the places of the turned map, the way the moves of
# the buckets would place them
run('DELETE FROM t3');
run("INSERT INTO t3 VALUES (6, 'f'), (7, 'g')");

run('CREATE TABLE m1 (a int, b int, v text)');
run("SELECT gp.distribute('m1', ARRAY['a', 'b'])");
run('CREATE TABLE m2 (a int, b int, v text)');
run("SELECT gp.distribute('m2', ARRAY['a', 'b'])");
run("INSERT INTO m1 VALUES (1, 2, 'm12'), (2, 1, 'm21')");
run("INSERT INTO m2 VALUES (1, 2, 'n12'), (3, 2, 'n32')");

run('CREATE TABLE r1 (a int)');
run("SELECT gp.distribute('r1', NULL)");
run('CREATE TABLE r2 (a int)');
run("SELECT gp.distribute('r2', NULL)");
run('INSERT INTO r1 VALUES (10), (20)');
run('INSERT INTO r2 VALUES (20), (30)');

run('CREATE TABLE lt1 AS SELECT * FROM t1');
run('CREATE TABLE lt2 AS SELECT * FROM t2');
run('CREATE TABLE lt3 AS SELECT * FROM t3');
run('CREATE TABLE lm1 AS SELECT * FROM m1');
run('CREATE TABLE lm2 AS SELECT * FROM m2');
run('CREATE TABLE lr1 AS SELECT * FROM r1');
run('CREATE TABLE lr2 AS SELECT * FROM r2');

# Branches with aggregates and joins are sliced one by one: the planner
# flattens the union into an appendrel, and the plan of every branch the
# machinery takes is replaced on its own
run('CREATE TABLE s1 (a int, v int)');
run("SELECT gp.distribute('s1', ARRAY['a'])");
run('CREATE TABLE s2 (a int, v int)');
run("SELECT gp.distribute('s2', ARRAY['a'])");
run('CREATE TABLE d1 (a int, z int)');
run("SELECT gp.distribute('d1', NULL)");
run('CREATE TABLE h1 (c int, z int)');
run("SELECT gp.distribute('h1', ARRAY['c'])");
run('INSERT INTO s1 SELECT i, i % 7 FROM generate_series(1, 100) i');
run('INSERT INTO s2 SELECT i, i % 5 FROM generate_series(1, 100) i');
run('INSERT INTO d1 SELECT i, i % 5 FROM generate_series(1, 100) i');
run('INSERT INTO h1 SELECT i, i % 5 FROM generate_series(1, 20) i');
run('CREATE TABLE ls1 AS SELECT * FROM s1');
run('CREATE TABLE ls2 AS SELECT * FROM s2');
run('CREATE TABLE ld1 AS SELECT * FROM d1');
run('CREATE TABLE lh1 AS SELECT * FROM h1');

# An intersect of many rows: the order of the answer is visible
run('CREATE TABLE x1 (a int)');
run("SELECT gp.distribute('x1', ARRAY['a'])");
run('CREATE TABLE x2 (a int)');
run("SELECT gp.distribute('x2', ARRAY['a'])");
run('INSERT INTO x1 SELECT i FROM generate_series(1, 100) i');
run('INSERT INTO x2 SELECT i FROM generate_series(50, 150) i');
run('CREATE TABLE lx1 AS SELECT * FROM x1');
run('CREATE TABLE lx2 AS SELECT * FROM x2');

# Sizes that make the join move the union: the segments run the fragment
# of the union, and the answers are checked against the local tables
run('CREATE TABLE j1 (a int, b int)');
run("SELECT gp.distribute('j1', ARRAY['a'])");
run('CREATE TABLE j2 (a int, b int)');
run("SELECT gp.distribute('j2', ARRAY['a'])");
run('CREATE TABLE jsmall (c int)');
run("SELECT gp.distribute('jsmall', ARRAY['c'])");
run('CREATE TABLE jbig (c int)');
run("SELECT gp.distribute('jbig', ARRAY['c'])");
run('INSERT INTO j1 SELECT i, i % 9 FROM generate_series(1, 2000) i');
run('INSERT INTO j2 SELECT i, i % 9 FROM generate_series(1, 2000) i');
run('INSERT INTO jsmall SELECT i % 30 FROM generate_series(1, 600) i');
run('INSERT INTO jbig SELECT i % 30 FROM generate_series(1, 6000) i');
run('ANALYZE j1; ANALYZE j2; ANALYZE jsmall; ANALYZE jbig');
run('CREATE TABLE lj1 AS SELECT * FROM j1');
run('CREATE TABLE lj2 AS SELECT * FROM j2');
run('CREATE TABLE ljsmall AS SELECT * FROM jsmall');
run('CREATE TABLE ljbig AS SELECT * FROM jbig');

my $union = 'SELECT a FROM t1 UNION ALL SELECT a FROM t2';
like(plan_for($union), qr/GpSlice/, 'equal hash loci of two branches make one slice');
unlike(plan_for($union), qr/GpMotion/, 'a compatible UNION ALL needs no motion');
like(plan_for('SELECT b, a FROM t1 UNION ALL SELECT b, a FROM t2'),
	qr/GpSlice/, 'a projection keeps the hash of the branches');
like(plan_for('SELECT b, a FROM m1 UNION ALL SELECT b, a FROM m2'),
	qr/GpSlice/, 'a compound key survives the projection too');
like(plan_for('SELECT a FROM t1 UNION ALL SELECT a FROM t3'),
	qr/GpSlice/, 'different hash maps still make one distributed union');
my $replicated = 'SELECT a FROM r1 UNION ALL SELECT a FROM r2';
like(plan_for($replicated), qr/GpSlice/, 'replicated branches make one slice');
unlike(plan_for($replicated), qr/GpMotion/, 'replicated branches need no motion');
like(plan_for('SELECT a FROM t1 UNION SELECT a FROM t2'),
	qr/GpSlice/, 'equal output rows of one hash locus are distinct everywhere');
like(plan_for('SELECT b, a FROM m1 UNION SELECT b, a FROM m2'),
	qr/GpSlice/, 'a compound key supports DISTINCT too');
like(plan_for('SELECT a FROM r1 UNION SELECT a FROM r2'),
	qr/GpSlice/, 'replicated inputs are distinct on one segment');
like(plan_for('SELECT a FROM r1 UNION SELECT a FROM r2'),
	qr/GpSlice/, 'replicated inputs are distinct on one segment');
like(plan_for('SELECT a FROM t1 INTERSECT SELECT a FROM t2'),
	qr/GpSlice/, 'INTERSECT works on one hashed locus');
like(plan_for('SELECT a FROM t1 EXCEPT SELECT a FROM t2'),
	qr/GpSlice/, 'EXCEPT works on one hashed locus');
like(plan_for('SELECT a FROM t1 INTERSECT ALL SELECT a FROM t2'),
	qr/GpSlice/, 'INTERSECT ALL keeps the multiplicity of each key');
unlike(plan_for('SELECT a FROM t1 INTERSECT SELECT a FROM t3'),
	qr/GpSlice/, 'different hash maps keep SetOp on the coordinator');
like(plan_for("$union ORDER BY a LIMIT 3"),
	qr/GpSlice/, 'a sort and a limit stay above the union');
like(parallel_query("EXPLAIN (COSTS OFF) $union"),
	qr/GpSlice/, 'a parallel Gather is removed above the union');
is(parallel_query("$union ORDER BY a"), run(local_query("$union ORDER BY a")),
	'a parallel plan does not duplicate the union');

# A branch with an aggregate or a join is a slice of its own
my $agg_branches =
  'SELECT a, sum(v) FROM s1 GROUP BY a UNION ALL SELECT a, sum(v) FROM s2 GROUP BY a';
like(plan_for($agg_branches), qr/GpSlice/,
	'aggregate branches are sliced one by one');
my $join_agg =
  'SELECT z, sum(v) FROM s1 JOIN d1 USING (a) GROUP BY z'
  . ' UNION ALL SELECT z, sum(v) FROM s2 JOIN d1 USING (a) GROUP BY z';
like(plan_for($join_agg), qr/GpSlice/,
	'a join of a branch is answered on the segments');
my $two_hashed =
  'SELECT z, sum(v) FROM s1 JOIN h1 ON s1.a = h1.c GROUP BY z'
  . ' UNION ALL SELECT z, sum(v) FROM s2 JOIN h1 ON s2.a = h1.c GROUP BY z';
like(plan_for($two_hashed), qr/GpSlice/,
	'a branch of two hashed tables moves by the join');
my $mixed_branch =
  'SELECT a, sum(v) FROM s1 GROUP BY a'
  . ' UNION ALL SELECT a, sum(v) FROM (SELECT a, v, row_number() OVER () rn FROM s2) w WHERE rn > 0 GROUP BY a';
like(plan_for($mixed_branch), qr/GpSlice/,
	'a branch the machinery does not take keeps the coordinator plan');
like(plan_for('SELECT a, sum(v) FROM s1 GROUP BY a HAVING sum(v) > 100'
		. ' UNION ALL SELECT a, sum(v) FROM s2 GROUP BY a'),
	qr/GpSlice/, 'a HAVING of a branch rides to the segments');

# A set operation the planner does not flatten keeps its SetOp or its
# Append on the coordinator, and the branches run on the segments
like(plan_for('SELECT a, sum(v) FROM s1 GROUP BY a INTERSECT SELECT a, sum(v) FROM s2 GROUP BY a'),
	qr/SetOp/, 'an INTERSECT of aggregates keeps its SetOp');
like(plan_for('SELECT a, sum(v) FROM s1 GROUP BY a INTERSECT SELECT a, sum(v) FROM s2 GROUP BY a'),
	qr/GpSlice/, 'the branches of an INTERSECT run on the segments');
like(plan_for('SELECT a, sum(v) FROM s1 GROUP BY a EXCEPT SELECT a, sum(v) FROM s2 GROUP BY a'),
	qr/GpSlice/, 'the branches of an EXCEPT run on the segments');
like(plan_for('SELECT z, sum(v) FROM s1 JOIN d1 USING (a) GROUP BY z INTERSECT SELECT z, sum(v) FROM s2 JOIN d1 USING (a) GROUP BY z'),
	qr/GpSlice/, 'a join of a branch of an INTERSECT is answered on the segments');
unlike(plan_for('SELECT a, sum(v) FROM s1 GROUP BY a INTERSECT SELECT a, sum(v) FROM s2 GROUP BY a'),
	qr/GpMotion/, 'the SetOp of the coordinator needs no motion');
like(plan_for('SELECT sum(s) FROM (SELECT a, sum(v) s FROM s1 GROUP BY a UNION ALL SELECT a, sum(v) FROM s2 GROUP BY a) x'),
	qr/GpSlice/, 'the branches of a UNION ALL in FROM run on the segments');
unlike(plan_for('SELECT s FROM (SELECT a, sum(v) s FROM s1 GROUP BY a UNION ALL SELECT a, sum(v) FROM s2 GROUP BY a) x WHERE s > 1'),
	qr/GpSlice/, 'a condition of the outer query keeps the union in FROM on the coordinator');
like(plan_for('SELECT a, sum(v) FROM s1 GROUP BY a UNION ALL SELECT a, sum(v)::numeric FROM s2 GROUP BY a'),
	qr/GpSlice/, 'the branches of a UNION ALL the planner did not flatten run on the segments');

# A UNION ALL of scans of colocated tables is a table of a join: its rows
# sit by the key of the leaves, and the join runs on the segments
like(plan_for('SELECT z, sum(v) FROM (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2) u JOIN d1 ON u.a = d1.a GROUP BY z'),
	qr/GpSlice/, 'a join of a UNION ALL of scans runs on the segments');
like(plan_for('SELECT z, sum(v) FROM (SELECT v FROM s1 UNION ALL SELECT v FROM s2) u JOIN d1 ON u.v = d1.a GROUP BY z'),
	qr/GpSlice/, 'a join of a UNION ALL that hides its key runs on the segments');

# A UNION ALL joined by another key broadcasts to every segment: the
# rows of the staying side each sit on one of them
like(plan_for('SELECT c, sum(v) FROM (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2) u JOIN h1 ON u.a = h1.c GROUP BY c'),
	qr/GpSlice/, 'a UNION ALL joined by another key broadcasts');
like(plan_for('SELECT c, sum(v) FROM h1 JOIN (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2) u ON u.a = h1.c GROUP BY c'),
	qr/GpSlice/, 'the broadcast answers with the sides in either order');
like(plan_for('SELECT c, count(v) FROM h1 LEFT JOIN (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2) u ON u.a = h1.c GROUP BY c'),
	qr/GpSlice/, 'a left join of a union counts the values of the union');
like(plan_for('SELECT c, sum(v) FROM (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2 UNION ALL SELECT a, v FROM s1) u JOIN h1 ON u.a = h1.c GROUP BY c'),
	qr/GpSlice/, 'a union of three leaves broadcasts whole');

# A sorted SetOp hands the order of its answer up, and the sort of the
# query may ride on it with no sort of its own: the replacement keeps
# the order with a sort of its own
sub sorted_setop_query
{
	my ($query) = @_;

	return $coordinator->safe_psql('postgres',
		"SET enable_hashagg = off;
$query");
}

like(sorted_setop_query('EXPLAIN (COSTS OFF) SELECT a FROM x1 INTERSECT SELECT a FROM x2 ORDER BY a'),
	qr/Sort/, 'a sorted SetOp keeps the order of the query');
like(sorted_setop_query('EXPLAIN (COSTS OFF) SELECT a FROM x1 INTERSECT SELECT a FROM x2 ORDER BY a'),
	qr/GpSlice/, 'a sorted SetOp is replaced by a slice');
is(sorted_setop_query('SELECT a FROM x1 INTERSECT SELECT a FROM x2 ORDER BY a LIMIT 5'),
	run(local_query('SELECT a FROM x1 INTERSECT SELECT a FROM x2 ORDER BY a LIMIT 5')),
	'a sorted SetOp answers in the order of the query');

my @queries = (
	$union . ' ORDER BY a',
	'SELECT b, a FROM t1 UNION ALL SELECT b, a FROM t2 ORDER BY b, a',
	'SELECT b, a, v FROM m1 UNION ALL SELECT b, a, v FROM m2 ORDER BY b, a, v',
	'SELECT a FROM t1 UNION ALL SELECT a FROM t3 ORDER BY a',
	$replicated . ' ORDER BY a',
	'SELECT a FROM t1 INTERSECT SELECT a FROM t2 ORDER BY a',
	'SELECT a FROM t1 EXCEPT SELECT a FROM t2 ORDER BY a',
	'SELECT a FROM t1 INTERSECT ALL SELECT a FROM t2 ORDER BY a',
	'SELECT a FROM t1 EXCEPT ALL SELECT a FROM t2 ORDER BY a',
	'SELECT a FROM t1 INTERSECT SELECT a FROM t3 ORDER BY a',
	'SELECT a FROM t1 EXCEPT SELECT a FROM t3 ORDER BY a',
	'SELECT a FROM r1 INTERSECT SELECT a FROM r2 ORDER BY a',
	'SELECT a FROM r1 EXCEPT SELECT a FROM r2 ORDER BY a',
	'SELECT a FROM t1 UNION SELECT a FROM t2 ORDER BY a',
	'SELECT b, a, v FROM m1 UNION SELECT b, a, v FROM m2 ORDER BY b, a, v',
	'SELECT a FROM r1 UNION SELECT a FROM r2 ORDER BY a',
	"$union ORDER BY a LIMIT 3",
	'SELECT a FROM t1 UNION ALL SELECT a FROM t2 UNION ALL SELECT a FROM t1 ORDER BY a',
	$agg_branches . ' ORDER BY 1, 2',
	$join_agg . ' ORDER BY 1, 2',
	$two_hashed . ' ORDER BY 1, 2',
	$mixed_branch . ' ORDER BY 1, 2',
	'SELECT z, sum(v) FROM s1 JOIN d1 USING (a) GROUP BY z'
	. ' UNION ALL SELECT z, sum(v) FROM s2 JOIN d1 USING (a) WHERE a > 50 GROUP BY z ORDER BY 1, 2',
	'SELECT a, sum(v) FROM s1 GROUP BY a'
	. ' UNION ALL SELECT a, sum(v) FROM s2 GROUP BY a ORDER BY 1 LIMIT 3',
	'SELECT a, sum(v) FROM s1 GROUP BY a HAVING sum(v) > 100'
	. ' UNION ALL SELECT a, sum(v) FROM s2 GROUP BY a ORDER BY 1, 2',
	'SELECT a FROM x1 INTERSECT SELECT a FROM x2 ORDER BY a LIMIT 5',
	'SELECT a FROM x1 EXCEPT SELECT a FROM x2 ORDER BY a LIMIT 5',
	'SELECT a FROM x1 INTERSECT SELECT a FROM x2 ORDER BY a DESC LIMIT 5',
	'SELECT a FROM x1 EXCEPT SELECT a FROM x2 ORDER BY a DESC LIMIT 5',
	'SELECT a, sum(v) FROM s1 GROUP BY a INTERSECT SELECT a, sum(v) FROM s2 GROUP BY a ORDER BY 1, 2',
	'SELECT a, sum(v) FROM s1 GROUP BY a EXCEPT SELECT a, sum(v) FROM s2 GROUP BY a ORDER BY 1, 2',
	'SELECT a, sum(v) FROM s1 GROUP BY a INTERSECT ALL SELECT a, sum(v) FROM s2 GROUP BY a ORDER BY 1, 2',
	'SELECT a, sum(v) FROM s1 GROUP BY a INTERSECT SELECT a, sum(v) FROM s2 GROUP BY a INTERSECT SELECT a, sum(v) FROM s1 GROUP BY a ORDER BY 1, 2',
	'SELECT z, sum(v) FROM s1 JOIN d1 USING (a) GROUP BY z INTERSECT SELECT z, sum(v) FROM s2 JOIN d1 USING (a) GROUP BY z ORDER BY 1, 2',
	'SELECT a, sum(v) FROM s1 GROUP BY a HAVING sum(v) > 2 INTERSECT SELECT a, sum(v) FROM s2 GROUP BY a ORDER BY 1, 2',
	'SELECT sum(s) FROM (SELECT a, sum(v) s FROM s1 GROUP BY a UNION ALL SELECT a, sum(v) FROM s2 GROUP BY a) x',
	'SELECT sum(s) FROM (SELECT z, sum(v) s FROM s1 JOIN d1 USING (a) GROUP BY z UNION ALL SELECT z, sum(v) FROM s2 JOIN d1 USING (a) GROUP BY z) x',
	'SELECT s FROM (SELECT a, sum(v) s FROM s1 GROUP BY a UNION ALL SELECT a, sum(v) FROM s2 GROUP BY a) x WHERE s > 1 ORDER BY 1',
	'SELECT a, sum(v) FROM s1 GROUP BY a UNION ALL SELECT a, sum(v)::numeric FROM s2 GROUP BY a ORDER BY 1, 2',
	'SELECT z, sum(v) FROM (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2) u JOIN d1 ON u.a = d1.a GROUP BY z ORDER BY 1, 2',
	'SELECT z, sum(v) FROM (SELECT v FROM s1 UNION ALL SELECT v FROM s2) u JOIN d1 ON u.v = d1.a GROUP BY z ORDER BY 1, 2',
	'SELECT z, sum(v) FROM (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2 UNION ALL SELECT a, v FROM s1) u JOIN d1 ON u.a = d1.a GROUP BY z ORDER BY 1, 2',
	'SELECT z, sum(v) FROM (SELECT a, v FROM s1 WHERE a > 5 UNION ALL SELECT a, v FROM s2) u JOIN d1 ON u.a = d1.a GROUP BY z ORDER BY 1, 2',
	'SELECT z, sum(v) FROM (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2) u JOIN h1 ON u.v = h1.z GROUP BY z ORDER BY 1, 2',
	'SELECT c, sum(v) FROM (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2) u JOIN h1 ON u.a = h1.c GROUP BY c ORDER BY 1, 2',
	'SELECT c, sum(v) FROM h1 JOIN (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2) u ON u.a = h1.c GROUP BY c ORDER BY 1, 2',
	'SELECT c, count(v) FROM h1 LEFT JOIN (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2) u ON u.a = h1.c GROUP BY c ORDER BY 1',
	'SELECT c, sum(v) FROM (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2 UNION ALL SELECT a, v FROM s1) u JOIN h1 ON u.a = h1.c GROUP BY c ORDER BY 1, 2',
	'SELECT c, sum(v) FROM (SELECT a, v FROM s1 UNION ALL SELECT a, v FROM s2) u JOIN h1 ON u.a = h1.c WHERE v > 2 GROUP BY c ORDER BY 1, 2',
	'SELECT jbig.c, count(*) FROM jbig JOIN (SELECT b AS v FROM j1 UNION ALL SELECT b AS v FROM j2) u ON u.v = jbig.c GROUP BY jbig.c ORDER BY 1',
	'SELECT jbig.c, sum(u.v) FROM jbig JOIN (SELECT b AS v FROM j1 UNION ALL SELECT b AS v FROM j2) u ON u.v = jbig.c GROUP BY jbig.c ORDER BY 1',
	'SELECT jsmall.c, count(*) FROM jsmall JOIN (SELECT b AS v FROM j1 UNION ALL SELECT b AS v FROM j2) u ON u.v = jsmall.c GROUP BY jsmall.c ORDER BY 1',
	'SELECT jsmall.c, sum(u.v) FROM jsmall JOIN (SELECT b AS v FROM j1 UNION ALL SELECT b AS v FROM j2) u ON u.v = jsmall.c GROUP BY jsmall.c ORDER BY 1',
	'SELECT jsmall.c, count(*) FROM jsmall JOIN (SELECT b AS v FROM j1 UNION ALL SELECT b AS v FROM j2) u ON u.v = jsmall.c WHERE u.v > 2 GROUP BY jsmall.c ORDER BY 1',
);
foreach my $query (@queries)
{
	is(run($query), run(local_query($query)),
		"the same answer as on the coordinator: $query");
}

$_->stop foreach (@segments, $coordinator);

done_testing();
