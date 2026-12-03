# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# A correlated sublink whose probe reads a distributed table by columns
# that are no key of it runs on the segments when the table of the outer
# level is placed by the hash of the correlation: the placement comes from
# the key of the table, from the move of the join, or from a move of the
# table on its own, and the probe redistributes by its own columns of the
# correlation through the same map.  A condition of the correlation over
# any other column is a filter of the segment

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run { return $coordinator->safe_psql('postgres', shift); }
sub plan_for { return $coordinator->safe_psql('postgres', "EXPLAIN (COSTS OFF) $_[0]"); }

run(<<'DDL');
CREATE TABLE li (l_orderkey int, l_partkey int, l_suppkey int, l_quantity numeric);
SELECT gp.distribute('li', ARRAY['l_orderkey']);
INSERT INTO li SELECT g, g % 200 + 1, g % 50 + 1, (g % 50) + 0.5 FROM generate_series(1, 2000) g;
CREATE TABLE pt (p_partkey int, p_container text);
SELECT gp.distribute('pt', ARRAY['p_partkey']);
INSERT INTO pt SELECT g, 'C' || (g % 3) FROM generate_series(1, 200) g;
CREATE TABLE ps (ps_partkey int, ps_suppkey int, ps_availqty int);
SELECT gp.distribute('ps', ARRAY['ps_partkey']);
INSERT INTO ps SELECT g % 200 + 1, g % 50 + 1, (g * 7) % 100 FROM generate_series(1, 500) g;
CREATE TABLE sup (s_suppkey int, s_nationkey int);
SELECT gp.distribute('sup', ARRAY['s_suppkey']);
INSERT INTO sup SELECT g, g % 5 FROM generate_series(1, 50) g;
CREATE TABLE nat (n_nationkey int, n_name text);
SELECT gp.distribute('nat', NULL);
INSERT INTO nat SELECT g, 'N' || g FROM generate_series(0, 4) g;
CREATE TABLE local_li AS SELECT * FROM li;
CREATE TABLE local_pt AS SELECT * FROM pt;
CREATE TABLE local_ps AS SELECT * FROM ps;
CREATE TABLE local_sup AS SELECT * FROM sup;
CREATE TABLE local_nat AS SELECT * FROM nat;
ANALYZE li; ANALYZE pt; ANALYZE ps; ANALYZE sup; ANALYZE nat;
DDL

# The join moves the side the correlation reads by the columns of the join,
# and the probe follows it by its own columns of the correlation
like(plan_for('SELECT p_container, sum(l_quantity) FROM li, pt WHERE p_partkey = l_partkey AND l_quantity < (SELECT 2.0*avg(l_quantity) FROM li l2 WHERE l2.l_partkey = li.l_partkey) GROUP BY p_container'),
	qr/GpSlice/, 'a correlated aggregate by a non-key column follows the join');

# The one table of the outer level moves on its own by the columns of the
# correlation through its own map
like(plan_for('SELECT l_orderkey, (SELECT avg(l_quantity) FROM li l2 WHERE l2.l_partkey = li.l_partkey) FROM li'),
	qr/GpSlice/, 'a correlated aggregate over the one table moves it by the correlation');

# The correlation may read more columns than the placement: the rest is a
# filter of the segment
like(plan_for('SELECT ps_partkey, ps_availqty FROM ps, sup, nat WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = \'N1\' AND ps_availqty > (SELECT 0.5*sum(l_quantity) FROM li WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey)'),
	qr/GpSlice/, 'a compound correlation over a placement of one column');

# A correlation that is no equality of plain columns asks for no placement:
# the probe broadcasts whole, the way any join of two tables answers
like(plan_for('SELECT l_orderkey, (SELECT avg(l_quantity) FROM li l2 WHERE l2.l_partkey + 0 = li.l_partkey) FROM li'),
	qr/GpSlice/, 'a correlation by an expression broadcasts the probe');

# A scalar aggregate sublink of a WHERE conjunct with a strict operator
# unnests into a join of a grouped derived table: no SubPlan remains
{
	my $plan = plan_for('SELECT p_container, sum(l_quantity) FROM li, pt WHERE p_partkey = l_partkey AND l_quantity < (SELECT 2.0*avg(l_quantity) FROM li l2 WHERE l2.l_partkey = li.l_partkey) GROUP BY p_container');
	like($plan, qr/GpSlice/, 'the scalar aggregate sublink unnests and slices');
	unlike($plan, qr/SubPlan/, 'and no SubPlan remains');
}

# The aggregate may hide in a computation of the conjunct, and avg keeps
# its initial value: the groups of the derived table are the groups of
# the correlation, so an empty group drops the row the way the NULL of
# the sublink would
{
	my $plan = plan_for('SELECT p_container, sum(l_quantity) FROM li, pt WHERE p_partkey = l_partkey AND l_quantity < 1.5*(SELECT avg(l_quantity) FROM li l2 WHERE l2.l_partkey = li.l_partkey) GROUP BY p_container');
	like($plan, qr/GpSlice/, 'a computation over avg unnests and slices');
	unlike($plan, qr/SubPlan/, 'and no SubPlan remains');
}
is(run('SELECT count(*) FROM li WHERE l_quantity < 2.0*(SELECT avg(l_quantity) FROM li l2 WHERE l2.l_partkey = li.l_partkey)'),
   run('SELECT count(*) FROM local_li li WHERE li.l_quantity < 2.0*(SELECT avg(l_quantity) FROM local_li l2 WHERE l2.l_partkey = li.l_partkey)'),
   'a computation over avg answers the same');

# count answers 0 over no rows and a coalesce answers its second
# argument: neither unnests, and the answers stay the ones of the
# coordinator
is(run('SELECT count(*) FROM li WHERE l_quantity < (SELECT count(*) FROM li l2 WHERE l2.l_partkey = li.l_partkey)'),
   run('SELECT count(*) FROM local_li li WHERE li.l_quantity < (SELECT count(*) FROM local_li l2 WHERE l2.l_partkey = li.l_partkey)'),
   'a count sublink answers the same');
is(run('SELECT count(*) FROM li WHERE l_quantity < (SELECT coalesce(avg(l_quantity), 0) FROM li l2 WHERE l2.l_partkey = li.l_partkey)'),
   run('SELECT count(*) FROM local_li li WHERE li.l_quantity < (SELECT coalesce(avg(l_quantity), 0) FROM local_li l2 WHERE l2.l_partkey = li.l_partkey)'),
   'a coalesce sublink answers the same');
is(run('SELECT count(*) FROM li WHERE l_quantity < (SELECT max(l_quantity) FROM li)'),
   run('SELECT count(*) FROM local_li li WHERE li.l_quantity < (SELECT max(l_quantity) FROM local_li)'),
   'an uncorrelated sublink answers the same');

# A derived table of the fromlist reads its base table by the pairing of
# its join: the placement keeps every group of the grouping whole on its
# segment, the way it places the probes of sublinks
like(plan_for('SELECT p_container, sum(l_quantity) FROM li, pt, (SELECT l_partkey AS k, 2.0*avg(l_quantity) AS a FROM li GROUP BY l_partkey) s WHERE pt.p_partkey = li.l_partkey AND li.l_partkey = s.k AND l_quantity < s.a GROUP BY p_container'),
	qr/GpSlice/, 'the unnested shape of q17 slices');
like(plan_for('SELECT count(*) FROM pt, (SELECT l_partkey AS k, avg(l_quantity) AS a FROM li GROUP BY l_partkey) s WHERE s.k = pt.p_partkey'),
	qr/GpSlice/, 'an aggregate over a join with a derived table slices');

my @queries = (
	['SELECT p_container, sum(l_quantity) FROM li, pt WHERE p_partkey = l_partkey AND l_quantity < (SELECT 2.0*avg(l_quantity) FROM li l2 WHERE l2.l_partkey = li.l_partkey) GROUP BY p_container ORDER BY p_container',
	 'SELECT p_container, sum(l_quantity) FROM local_li li, local_pt pt WHERE p_partkey = l_partkey AND l_quantity < (SELECT 2.0*avg(l_quantity) FROM local_li l2 WHERE l2.l_partkey = li.l_partkey) GROUP BY p_container ORDER BY p_container'],
	['SELECT p_container, count(*) FROM li, pt WHERE p_partkey = l_partkey AND l_quantity > (SELECT 1.5*avg(l_quantity) FROM li l2 WHERE l2.l_partkey = li.l_partkey AND l2.l_suppkey = li.l_suppkey) GROUP BY p_container ORDER BY p_container',
	 'SELECT p_container, count(*) FROM local_li li, local_pt pt WHERE p_partkey = l_partkey AND l_quantity > (SELECT 1.5*avg(l_quantity) FROM local_li l2 WHERE l2.l_partkey = li.l_partkey AND l2.l_suppkey = li.l_suppkey) GROUP BY p_container ORDER BY p_container'],
	['SELECT l_orderkey, (SELECT avg(l_quantity) FROM li l2 WHERE l2.l_partkey = li.l_partkey) FROM li ORDER BY l_orderkey',
	 'SELECT l_orderkey, (SELECT avg(l_quantity) FROM local_li l2 WHERE l2.l_partkey = li.l_partkey) FROM local_li li ORDER BY l_orderkey'],
	['SELECT ps_partkey, ps_availqty FROM ps, sup, nat WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = \'N1\' AND ps_availqty > (SELECT 0.5*sum(l_quantity) FROM li WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey) ORDER BY ps_partkey, ps_availqty',
	 'SELECT ps_partkey, ps_availqty FROM local_ps ps, local_sup sup, local_nat nat WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = \'N1\' AND ps_availqty > (SELECT 0.5*sum(l_quantity) FROM local_li WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey) ORDER BY ps_partkey, ps_availqty'],
	['SELECT l_orderkey, (SELECT avg(l_quantity) FROM li l2 WHERE l2.l_partkey + 0 = li.l_partkey) FROM li ORDER BY l_orderkey',
	 'SELECT l_orderkey, (SELECT avg(l_quantity) FROM local_li l2 WHERE l2.l_partkey + 0 = li.l_partkey) FROM local_li li ORDER BY l_orderkey'],
	['SELECT p_container, sum(l_quantity) FROM li, pt, (SELECT l_partkey AS k, 2.0*avg(l_quantity) AS a FROM li GROUP BY l_partkey) s WHERE pt.p_partkey = li.l_partkey AND li.l_partkey = s.k AND l_quantity < s.a GROUP BY p_container ORDER BY p_container',
	 'SELECT p_container, sum(l_quantity) FROM local_li li, local_pt pt, (SELECT l_partkey AS k, 2.0*avg(l_quantity) AS a FROM local_li x GROUP BY l_partkey) s WHERE pt.p_partkey = li.l_partkey AND li.l_partkey = s.k AND l_quantity < s.a GROUP BY p_container ORDER BY p_container'],
	['SELECT count(*), sum(s.a) FROM pt, (SELECT l_partkey AS k, avg(l_quantity) AS a FROM li GROUP BY l_partkey) s WHERE s.k = pt.p_partkey',
	 'SELECT count(*), sum(s.a) FROM local_pt pt, (SELECT l_partkey AS k, avg(l_quantity) AS a FROM local_li x GROUP BY l_partkey) s WHERE s.k = pt.p_partkey'],
);
foreach my $pair (@queries)
{
	is(run($pair->[0]), run($pair->[1]),
	   "the same answer as on the coordinator: " . substr($pair->[0], 0, 60) . "...");
}

$_->stop foreach (@segments, $coordinator);

done_testing();
