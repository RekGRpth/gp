# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# A table inside a derived table that cuts its rows, or that groups them by
# other columns than its whole key, cannot stay on its segments while the
# other table of the join comes to them: a segment would cut or group its
# share of the table alone.  Such a join answers on the coordinator, or the
# derived table moves whole, and the answer is the one of local tables

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run { return $coordinator->safe_psql('postgres', shift); }

# The query over the distributed tables answers what the same query over
# their local copies answers
sub same
{
	my ($query, $name) = @_;
	my $local = $query;

	$local =~ s/\bd2\b/ld2/g;
	$local =~ s/\bm\b/lm/g;
	$local =~ s/\bd\b/ld/g;
	is(run($query), run($local), $name);
}

run('CREATE TABLE d (a int, b int, ts int)');
run("SELECT gp.distribute('d', ARRAY['a'])");
run('CREATE TABLE d2 (a int, k int)');
run("SELECT gp.distribute('d2', ARRAY['a'])");
run('INSERT INTO d SELECT g, g % 7, g FROM generate_series(1, 500) g');
run('INSERT INTO d2 SELECT g, g % 3 FROM generate_series(1, 100) g');
run('CREATE TABLE m (x int, y int)');
run("SELECT gp.distribute('m', ARRAY['x'])");
run('INSERT INTO m SELECT g, g FROM generate_series(1, 60) g');
run('CREATE TABLE ld AS SELECT * FROM d');
run('CREATE TABLE ld2 AS SELECT * FROM d2');
run('CREATE TABLE lm AS SELECT * FROM m');

# The planner knows the rows of every table.  d is the larger one: a join
# that may keep the derived table of d on its segments sends d2 to them.
# The rows that a cut keeps are the first ones by ts, where d2 has its rows
run('ANALYZE d');
run('ANALYZE d2');
run('ANALYZE ld');
run('ANALYZE ld2');
run('ANALYZE m');
run('ANALYZE lm');

# A derived table that cuts its rows.  The answers list the rows in order,
# so that a row that comes twice or misses shows
my $rows = "SELECT d2.a FROM d2 JOIN ";

same("SELECT d2.a FROM d2 JOIN (SELECT a FROM d ORDER BY ts LIMIT 3) s ON s.a = d2.a ORDER BY 1",
	'a join with a derived table that orders its rows and cuts them');
same($rows . '(SELECT a FROM d LIMIT 3) s ON s.a = d2.a ORDER BY 1',
	'a join with a derived table that cuts its rows alone');
same($rows . '(SELECT a FROM d ORDER BY ts OFFSET 97) s ON s.a = d2.a ORDER BY 1',
	'a join with a derived table that skips its rows');
same("SELECT d2.a, s.a FROM d2 LEFT JOIN (SELECT a FROM d ORDER BY ts LIMIT 3) s ON s.a = d2.a ORDER BY 1, 2",
	'a left join with a derived table that cuts its rows');
same("WITH s AS (SELECT a FROM d ORDER BY ts LIMIT 3) SELECT d2.a FROM d2 JOIN s ON s.a = d2.a ORDER BY 1",
	'a join with a CTE that cuts its rows');
same($rows . '(SELECT * FROM (SELECT a FROM d ORDER BY ts LIMIT 3) q) s ON s.a = d2.a ORDER BY 1',
	'a cut below another derived table');

# A derived table that groups its rows by other columns than the whole key
# of its table, and one with an aggregate of no group
same($rows . '(SELECT b % 3 AS b, count(*) AS c FROM d GROUP BY 1) s ON s.b = d2.a % 3 ORDER BY 1',
	'a join with a derived table that groups by other columns than the key');
same('SELECT count(*) FROM d2 JOIN (SELECT min(a) AS n FROM d) s ON s.n = d2.a',
	'a join with a derived table with an aggregate of no group');

# A grouping without an aggregate, under an aggregate of the query
same('SELECT count(*) FROM d2 JOIN (SELECT b % 3 AS b FROM d GROUP BY 1) s ON s.b = d2.k',
	'a join with a derived table that groups without an aggregate, under an aggregate');

# The same derived table in a join of three tables, beside a table of its
# colocation group and one of another group
same("SELECT d2.a FROM m JOIN d2 ON m.x = d2.a JOIN (SELECT b % 3 AS b, count(*) AS c FROM d GROUP BY 1) s ON s.b = d2.a % 3 ORDER BY 1",
	'a join of three tables with a derived table that groups by other columns than the key');
same('SELECT count(*) FROM m JOIN d2 ON m.x = d2.a JOIN (SELECT b % 3 AS b, count(*) AS c FROM d GROUP BY 1) s ON s.b = d2.k',
	'the same join under an aggregate');

# A derived table that groups by the whole key of its table keeps its
# groups whole on the segments, and still joins on a slice
my $keyed = 'SELECT d2.a FROM d2 JOIN (SELECT a, count(*) AS c FROM d GROUP BY a) s ON s.a = d2.a ORDER BY 1';
like(run("EXPLAIN (COSTS OFF) $keyed"), qr/GpSlice/,
	'a derived table that groups by the whole key of its table joins on a slice');
same($keyed, 'and answers as the local tables do');

$_->stop foreach (@segments, $coordinator);

done_testing();
