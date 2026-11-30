# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# The statistics of the cluster survive the maintenance of a table.  CREATE
# INDEX, REINDEX, CLUSTER and VACUUM count the rows they see, and the copy
# of a distributed table on the coordinator is empty, so the run of such a
# statement writes zeros over the pg_class row of the table; the import of
# the statistics runs again after it.  A table that no ANALYZE has seen
# plans at a guess, not at a row, so the plans of a join keep off the
# nested loops that would re-read a gather for every row of the other side

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run { return $coordinator->safe_psql('postgres', shift); }

run(<<'DDL');
CREATE TABLE t (a int, b text);
SELECT gp.distribute('t', ARRAY['a']);
INSERT INTO t SELECT g, 'r' || g FROM generate_series(1, 1000) gs(g);
ANALYZE t;
DDL

# The sizes the planner sees: the rows of the cluster, and pages of theirs
sub size_of
{
	return run("SELECT reltuples::bigint || '/' || (relpages > 0) "
			   . "FROM pg_class WHERE oid = 't'::regclass");
}

is(size_of(), '1000/true', 'ANALYZE imports the sizes of the cluster');

# Each of these counts the empty copy on the coordinator; the import runs
# again after the statement, and the sizes stay
for my $stmt (
	'CREATE INDEX t_a ON t (a)',
	'VACUUM t',
	'REINDEX TABLE t',
	'CLUSTER t USING t_a',
	'VACUUM (ANALYZE) t',
	'REINDEX SCHEMA public')
{
	run($stmt);
	is(size_of(), '1000/true', "the sizes survive: $stmt");
}

# A statement that runs its work in transactions of its own returns with
# none open, and the import makes its own; one that touches no table or
# only the catalogs of the system imports nothing.  Neither warns
for my $stmt ('REINDEX SCHEMA public', 'REINDEX SCHEMA pg_catalog',
			  'VACUUM (ONLY_DATABASE_STATS)', 'VACUUM')
{
	my ($stdout, $stderr) = ('', '');
	$coordinator->psql('postgres', $stmt, stdout => \$stdout, stderr => \$stderr);
	is($stderr, '', "no warnings: $stmt");
	is(size_of(), '1000/true', "the sizes survive: $stmt");
}

# The column statistics come back with the sizes
is(run("SELECT count(*) FROM pg_stats WHERE schemaname = 'public' "
	   . "AND tablename = 't'"), '2', 'the column statistics survive');

# A table without ANALYZE plans at the guess, not at a row
run(<<'DDL');
CREATE TABLE w (a int, b int);
SELECT gp.distribute('w', ARRAY['a']);
INSERT INTO w SELECT g, g FROM generate_series(1, 500) gs(g);
DDL
like(run("EXPLAIN SELECT * FROM w"), qr/GpGather.*rows=100000/,
	 'the gather of a table without ANALYZE plans at the guess');

# A write of the transaction keeps the join of the tables on the
# coordinator; with the sizes in place the plan is a hash join, not a
# nested loop that would re-read the gather of w for every row of t
my $plan = run("BEGIN; INSERT INTO t VALUES (0, 'x'); "
			   . "EXPLAIN SELECT t.a FROM t JOIN w ON t.a = w.b; ROLLBACK");
like($plan, qr/Hash Join/, 'the fallback of a join is a hash join');
unlike($plan, qr/Nested Loop/, 'and not a nested loop over a gather');

done_testing();
