# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# A semi join filters the rows of its left side by the rows of its right:
# the planner pulls an IN of the WHERE clause up into one, and the
# placement of an inner join answers it -- the rows of a pair meet on one
# segment the same way, and the rows of the answer keep the placement of
# the left side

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
CREATE TABLE t1 (a int, b text);
SELECT gp.distribute('t1', ARRAY['a']);
INSERT INTO t1 SELECT g, 'b' || g FROM generate_series(1, 500) g;
CREATE TABLE t2 (a int, c text);
SELECT gp.distribute('t2', ARRAY['a'], colocate_with => 't1');
INSERT INTO t2 SELECT g, 'c' || g FROM generate_series(41, 120) g;
CREATE TABLE t3 (k int, d text);
SELECT gp.distribute('t3', ARRAY['k']);
INSERT INTO t3 SELECT g % 100 + 1, 'd' || g FROM generate_series(1, 200) g;
CREATE TABLE l1 AS SELECT * FROM t1;
CREATE TABLE l2 AS SELECT * FROM t2;
CREATE TABLE l3 AS SELECT * FROM t3;
ANALYZE t1; ANALYZE t2; ANALYZE t3;
DDL

# The planner pulls the IN up into a semi join; the placement of an inner
# join answers it, colocated or moved
like(plan_for('SELECT b FROM t1 WHERE a IN (SELECT a FROM t2)'),
	qr/GpSlice/, 'a semi join of colocated tables rides the segments');
like(plan_for('SELECT b FROM t1 WHERE a IN (SELECT k FROM t3)'),
	qr/GpSlice/, 'a semi join of foreign keys rides the segments');
like(plan_for('SELECT t1.b FROM t1, t2 WHERE t1.a = t2.a AND t1.a IN (SELECT k FROM t3)'),
	qr/GpSlice/, 'a semi join beside an inner join rides the segments');

my @queries = (
	['SELECT b FROM t1 WHERE a IN (SELECT a FROM t2) ORDER BY b',
	 'SELECT b FROM l1 t1 WHERE a IN (SELECT a FROM l2 t2) ORDER BY b'],
	['SELECT b FROM t1 WHERE a IN (SELECT k FROM t3) ORDER BY b',
	 'SELECT b FROM l1 t1 WHERE a IN (SELECT k FROM l3 t3) ORDER BY b'],
	['SELECT t1.b, t2.c FROM t1, t2 WHERE t1.a = t2.a AND t1.a IN (SELECT k FROM t3) ORDER BY t1.b, t2.c',
	 'SELECT t1.b, t2.c FROM l1 t1, l2 t2 WHERE t1.a = t2.a AND t1.a IN (SELECT k FROM l3 t3) ORDER BY t1.b, t2.c'],
	['SELECT count(*), sum(a) FROM t1 WHERE a IN (SELECT k FROM t3 WHERE d <> \'d1\')',
	 'SELECT count(*), sum(a) FROM l1 t1 WHERE a IN (SELECT k FROM l3 t3 WHERE d <> \'d1\')'],
);
foreach my $pair (@queries)
{
	is(run($pair->[0]), run($pair->[1]),
	   "the same answer as on the coordinator: " . substr($pair->[0], 0, 60) . "...");
}

# The rows of the answer keep the placement of the left side: a broadcast
# of the left side answers every kept row once per segment that holds a
# match of the right side, and the right side distributed by a column of
# its own scatters the matches of one value over the segments.  The
# nesting keeps the placement of the probes from answering this shape, so
# the broadcast of the whole tables builds the motion
run(<<'DDL');
CREATE TABLE t4 (a int, b int);
SELECT gp.distribute('t4', ARRAY['b']);
INSERT INTO t4 SELECT g % 500 + 1, g FROM generate_series(1, 3000) g;
CREATE TABLE t5 (c int, d int);
SELECT gp.distribute('t5', ARRAY['d']);
INSERT INTO t5 SELECT g, g FROM generate_series(1, 500) g;
CREATE TABLE l4 AS SELECT * FROM t4;
CREATE TABLE l5 AS SELECT * FROM t5;
ANALYZE t4; ANALYZE t5;
DDL
like(plan_for('SELECT t1.b FROM t1, t2 WHERE t1.a = t2.a AND t1.a IN (SELECT a FROM t4 WHERE b IN (SELECT c FROM t5))'),
	qr/GpSlice/, 'a nested semi join by foreign columns rides the segments');
is(run('SELECT t1.b, t2.c FROM t1, t2 WHERE t1.a = t2.a AND t1.a IN (SELECT a FROM t4 WHERE b IN (SELECT c FROM t5)) ORDER BY t1.b, t2.c'),
   run('SELECT t1.b, t2.c FROM l1 t1, l2 t2 WHERE t1.a = t2.a AND t1.a IN (SELECT a FROM l4 t4 WHERE b IN (SELECT c FROM l5 t5)) ORDER BY t1.b, t2.c'),
   'the left side is not multiplied by the segments of the right one');

$_->stop foreach (@segments, $coordinator);

done_testing();
