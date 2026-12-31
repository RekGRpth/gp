# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# gp.row_owned() runs for every row of a gather on a segment.  The ownership
# of the buckets of its map is built at the first row and kept for the next
# ones: two conditions with different maps in one query keep their own
# answers, and a map of the wrong size is refused

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();
my $segment = $segments[0];

# The segment answers for itself alone: a map that names it owns every
# bucket, a map that names another segment owns none
my $id = $segment->safe_psql('postgres', 'SELECT gp.self_segment()');
is($segment->safe_psql('postgres',
	"SELECT bool_and(a), bool_and(NOT b) FROM generate_series(1, 5) g, "
	. "LATERAL (SELECT gp.row_owned(4, ARRAY[$id,$id,$id,$id], g) AS a, "
	. "gp.row_owned(4, ARRAY[99,99,99,99], g) AS b) x"),
	't|t', 'two conditions with different maps answer their own maps for every row');
# A bucket that names no segment owns no row in its map: the rows of
# that bucket belong to the map that names the segment there, and to no
# map with the empty bucket; such a map answers as one that names another
# segment in the bucket
is($segment->safe_psql('postgres',
	"SELECT bool_and(NOT (m1 AND m3)) AND bool_and(m3 = m4) "
	. "AND count(*) FILTER (WHERE m1) > 0 AND count(*) FILTER (WHERE m3) > 0 "
	. "FROM (SELECT gp.row_owned(4, ARRAY[99,$id,99,99], g) AS m1, "
	. "gp.row_owned(4, ARRAY[$id,NULL,99,$id], g) AS m3, "
	. "gp.row_owned(4, ARRAY[$id,99,99,$id], g) AS m4 "
	. "FROM generate_series(1, 200) g) x"),
	't', 'a bucket that names no segment owns no row in any map');

# A query over two tables of two colocation groups: each gather carries
# the map of its own table
$coordinator->safe_psql('postgres', 'CREATE TABLE a (k int, v int)');
$coordinator->safe_psql('postgres', "SELECT gp.distribute('a', ARRAY['k'])");
$coordinator->safe_psql('postgres', 'CREATE TABLE b (k int, v int)');
$coordinator->safe_psql('postgres',
	"SELECT gp.distribute('b', ARRAY['k'], 'a')");
$coordinator->safe_psql('postgres',
	'CREATE TABLE c AS SELECT g AS k, g % 7 AS v FROM generate_series(1, 3000) g');
$coordinator->safe_psql('postgres', 'INSERT INTO a SELECT * FROM c');
$coordinator->safe_psql('postgres', 'INSERT INTO b SELECT * FROM c');

my $sum = $coordinator->safe_psql('postgres', 'SELECT sum(v) FROM c');
my $rows = $coordinator->safe_psql('postgres', 'SELECT count(*) FROM c');
is($coordinator->safe_psql('postgres',
	'SELECT count(*), sum(a.v + b.v) FROM a JOIN b USING (k)'),
	"$rows|" . (2 * $sum),
	'a join of two tables answers every row of each table once');
is($coordinator->safe_psql('postgres',
	'SELECT count(*), sum(v) FROM (SELECT v FROM a UNION ALL SELECT v FROM b) u'),
	(2 * $rows) . '|' . (2 * $sum),
	'a union of the two tables answers every row of both');

# A map of the wrong size is refused
my $stderr = '';
$segment->psql('postgres', 'SELECT gp.row_owned(4, ARRAY[1,2,3], 1)',
	stderr => \$stderr);
like($stderr, qr/ERROR:  the map has 3 buckets, 4 are named/,
	'a map with fewer buckets than named is refused');

$_->stop foreach (@segments, $coordinator);

done_testing();
