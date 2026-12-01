# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# REPACK and CLUSTER on a distributed table rewrite the rows of the
# segments, not the empty copy of the coordinator: the segments run the
# statement the way VACUUM FULL runs there, and a single table without
# the CONCURRENTLY and ANALYZE options goes with the transaction of the
# coordinator, so a rollback undoes the repack everywhere

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run { return $coordinator->safe_psql('postgres', shift); }

# Whether the rows of every segment lie in the order of their values
sub clustered
{
	foreach my $segment (@segments)
	{
		return 0
		  unless $segment->safe_psql('postgres',
			'SET gp.read_unowned = on; ' .
			'SELECT coalesce(bool_and(a <= b), true) FROM ' .
			'(SELECT a, lead(a) OVER (ORDER BY ctid) AS b FROM t) s') eq 't';
	}
	return 1;
}

sub fill
{
	run('TRUNCATE t');
	run('INSERT INTO t SELECT g FROM generate_series(100, 1, -1) g');
}

run('CREATE TABLE t (a int)');
run(q{SELECT gp.distribute('t', ARRAY['a'])});
run('CREATE INDEX t_a ON t (a)');
run('CREATE TABLE l AS SELECT g AS a FROM generate_series(100, 1, -1) g');

fill();
ok(!clustered(), 'the rows of the segments start unordered');

run('CLUSTER t USING t_a');
ok(clustered(), 'CLUSTER orders the rows of the segments by the index');
is(run('SELECT count(*), sum(a) FROM t'), '100|5050',
   'and keeps the rows');

fill();
ok(!clustered(), 'the rows are unordered again');
run('BEGIN; CLUSTER t USING t_a; ROLLBACK');
ok(!clustered(), 'a rollback undoes the CLUSTER of the segments');

run('BEGIN; REPACK t USING INDEX t_a; COMMIT');
ok(clustered(), 'REPACK orders the rows of the segments by the index');

fill();
run('REPACK (ANALYZE) t');
is(run('SELECT count(*), sum(a) FROM t'), '100|5050',
   'REPACK (ANALYZE) runs on the segments and keeps the rows');

# A table that stays on the coordinator repacks there alone
run('CREATE TABLE c (a int)');
run('INSERT INTO c SELECT g FROM generate_series(10, 1, -1) g');
run('CREATE INDEX c_a ON c (a)');
run('CLUSTER c USING c_a');
is(run('SELECT count(*), sum(a) FROM c'), '10|55',
   'a local table repacks on the coordinator');

$_->stop foreach (@segments, $coordinator);

done_testing();
