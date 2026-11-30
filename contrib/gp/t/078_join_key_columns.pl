# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# A two-way inner join whose conditions pair the whole key of one side with
# plain columns of the other can redistribute that other side by the columns
# of the join: every pair that matches hashes to one segment by the map of
# the staying side, whatever key the moving side is distributed by.  The
# move answers when the moving side is the smaller one; the broadcast of the
# smaller side stays for the rest.  The redistribution shows in the plan as
# the subscript of the map over the hash of the join columns

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run { return $coordinator->safe_psql('postgres', shift); }
sub plan_for { return $coordinator->safe_psql('postgres', "EXPLAIN (COSTS OFF, VERBOSE) $_[0]"); }

run(<<'DDL');
CREATE TABLE big (k int, g int, v numeric);
SELECT gp.distribute('big', ARRAY['k']);
INSERT INTO big SELECT i, i % 4, i * 1.5 FROM generate_series(1, 5000) i;
CREATE TABLE small (kk int, j int, w numeric);
SELECT gp.distribute('small', ARRAY['j']);
INSERT INTO small SELECT i, i % 7, i * 2 FROM generate_series(1, 50) i;
CREATE TABLE keyed2 (a int, b int, x numeric);
SELECT gp.distribute('keyed2', ARRAY['a', 'b']);
INSERT INTO keyed2 SELECT i, i % 3, i FROM generate_series(1, 200) i;
CREATE TABLE mover2 (p int, q int, r int, y numeric);
SELECT gp.distribute('mover2', ARRAY['r']);
INSERT INTO mover2 SELECT i, i % 3, i % 50, i FROM generate_series(1, 60) i;
CREATE TABLE tk (t text, x numeric);
SELECT gp.distribute('tk', ARRAY['t']);
INSERT INTO tk SELECT 'k' || i, i FROM generate_series(1, 300) i;
CREATE TABLE tm (t2 text, u int, y numeric);
SELECT gp.distribute('tm', ARRAY['u']);
INSERT INTO tm SELECT 'k' || i, i, i * 2 FROM generate_series(1, 40) i;
CREATE TABLE local_big AS SELECT * FROM big;
CREATE TABLE local_small AS SELECT * FROM small;
CREATE TABLE local_keyed2 AS SELECT * FROM keyed2;
CREATE TABLE local_mover2 AS SELECT * FROM mover2;
CREATE TABLE local_tk AS SELECT * FROM tk;
CREATE TABLE local_tm AS SELECT * FROM tm;
ANALYZE big; ANALYZE small; ANALYZE keyed2; ANALYZE mover2; ANALYZE tk; ANALYZE tm;
DDL

# The smaller side moves by the columns of the join: the whole key of the
# staying side pairs with plain columns of the moving one
like(plan_for('SELECT big.v FROM big, small WHERE big.k = small.kk'),
	qr/SUBSCRIPTINGREF/,
	'a smaller side with no key of the join moves by its columns');
like(plan_for('SELECT keyed2.x FROM keyed2, mover2 WHERE keyed2.a = mover2.p AND keyed2.b = mover2.q'),
	qr/SUBSCRIPTINGREF/,
	'a compound key pairs with a compound of the columns');
like(plan_for('SELECT tk.x FROM tk, tm WHERE tk.t = tm.t2'),
	qr/SUBSCRIPTINGREF/,
	'text columns of the default collation hash for the move');

# The move does not answer when the moving side is the bigger one, or when
# the key of the staying side does not pair whole: the broadcast of the
# smaller side stays
unlike(plan_for('SELECT small.w FROM small, big WHERE small.j = big.g'),
	   qr/SUBSCRIPTINGREF/,
	   'the bigger moving side keeps the broadcast');
unlike(plan_for('SELECT keyed2.x FROM keyed2, mover2 WHERE keyed2.a = mover2.p'),
	   qr/SUBSCRIPTINGREF/,
	   'a key paired in part keeps the broadcast');
unlike(plan_for('SELECT big.v FROM small LEFT JOIN big ON big.k = small.kk'),
	   qr/SUBSCRIPTINGREF/,
	   'an outer join keeps the broadcast');

# Every answer is the one of the local copies
my @queries = (
	['SELECT big.v FROM big, small WHERE big.k = small.kk ORDER BY big.v',
	 'SELECT big.v FROM local_big big, local_small small WHERE big.k = small.kk ORDER BY big.v'],
	['SELECT keyed2.x FROM keyed2, mover2 WHERE keyed2.a = mover2.p AND keyed2.b = mover2.q ORDER BY keyed2.x',
	 'SELECT keyed2.x FROM local_keyed2 keyed2, local_mover2 mover2 WHERE keyed2.a = mover2.p AND keyed2.b = mover2.q ORDER BY keyed2.x'],
	['SELECT tk.x FROM tk, tm WHERE tk.t = tm.t2 ORDER BY tk.x',
	 'SELECT tk.x FROM local_tk tk, local_tm tm WHERE tk.t = tm.t2 ORDER BY tk.x'],
	['SELECT small.w, count(*), sum(big.v) FROM small, big WHERE small.j = big.g GROUP BY small.w ORDER BY small.w',
	 'SELECT small.w, count(*), sum(big.v) FROM local_small small, local_big big WHERE small.j = big.g GROUP BY small.w ORDER BY small.w'],
	['SELECT keyed2.x FROM keyed2, mover2 WHERE keyed2.a = mover2.p ORDER BY keyed2.x',
	 'SELECT keyed2.x FROM local_keyed2 keyed2, local_mover2 mover2 WHERE keyed2.a = mover2.p ORDER BY keyed2.x'],
	['SELECT small.kk, count(big.v) FROM small LEFT JOIN big ON big.k = small.kk GROUP BY small.kk ORDER BY small.kk',
	 'SELECT small.kk, count(big.v) FROM local_small small LEFT JOIN local_big big ON big.k = small.kk GROUP BY small.kk ORDER BY small.kk'],
);
foreach my $pair (@queries)
{
	is(run($pair->[0]), run($pair->[1]),
	   "the same answer as on the coordinator: $pair->[0]");
}

$_->stop foreach (@segments, $coordinator);

done_testing();
