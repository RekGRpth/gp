# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# The sweep of the foreign rows: the rows that a broken move left on a
# foreign segment keep out of the gathered reads already, and one call
# of gp.repair_moves() takes them off the disks of every segment, so
# the reads that replay a query on a segment answer them no more

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run { return $coordinator->safe_psql('postgres', shift); }
sub seg { return $segments[$_[0] - 1]; }

run(<<'DDL');
CREATE TABLE t (a int, b text);
CREATE TABLE u (a int, d numeric);
SELECT gp.distribute('t', ARRAY['a']);
SELECT gp.distribute('u', ARRAY['a'], 't');
INSERT INTO t SELECT g, 'r' || g FROM generate_series(1, 30) gs(g);
INSERT INTO u SELECT g % 4, g * 1.5 FROM generate_series(1, 30) gs(g);
DDL

# Two buckets with rows, by the keys that fall into them
my @pairs = split /\n/, run("SELECT DISTINCT ON (gp.bucket(1024, a)) "
	. "gp.bucket(1024, a) || ':' || a FROM t "
	. "ORDER BY gp.bucket(1024, a)");
my ($b1, $k1, $b2, $k2);
foreach my $line (@pairs)
{
	my ($bk, $key) = split /:/, $line;
	if (!defined $b1)
	{
		($b1, $k1) = ($bk, $key);
	}
	elsif ($bk != $b1)
	{
		($b2, $k2) = ($bk, $key);
		last;
	}
}
ok(defined $b2, "two buckets with rows: $b1 and $b2");

# A move that a crash broke leaves rows on foreign segments: one bucket
# on segment 1, the other on segment 2
my $owner1 = run("SELECT gp.bucket_segment((SELECT colocation_id FROM "
				 . "gp.distribution_policy WHERE relid = 't'::regclass), $b1)");
my $owner2 = run("SELECT gp.bucket_segment((SELECT colocation_id FROM "
				 . "gp.distribution_policy WHERE relid = 't'::regclass), $b2)");
my $foreign1 = $owner1 == 1 ? 2 : 1;
my $foreign2 = $owner2 == 3 ? 2 : 3;
my $vals1 = run("SELECT string_agg('(' || a || ',' || quote_literal(b) "
				. "|| ')', ', ') FROM t WHERE gp.bucket(1024, a) = $b1");
my $vals2 = run("SELECT string_agg('(' || a || ',' || quote_literal(b) "
				. "|| ')', ', ') FROM t WHERE gp.bucket(1024, a) = $b2");
my $n1 = scalar(() = $vals1 =~ /\(/g);
my $n2 = scalar(() = $vals2 =~ /\(/g);
diag "planted: $n1 rows of $b1 on $foreign1, $n2 rows of $b2 on $foreign2";
seg($foreign1)->safe_psql('postgres', "INSERT INTO t (a, b) VALUES $vals1");
seg($foreign2)->safe_psql('postgres', "INSERT INTO t (a, b) VALUES $vals2");

# The reads keep the foreign rows out: the gathered ones and the ones
# that replay the query on a segment alike
my @rows = split(/\n/, run('SELECT a FROM t'));
is(scalar(@rows), 30,
	'the gather keeps the foreign rows out of the answer');
is(run('SELECT count(*) FROM t'), 30,
	'the aggregate of a slice keeps them out too');

# The reads answer the foreign rows again while the ownership is off:
# the switch is for maintenance only, and it answers the doubles
is(run("SET gp.read_unowned = on; SELECT count(*) FROM t"), 30 + $n1 + $n2,
	'the reads answer the foreign rows while the ownership is off');
is(run("SET gp.read_unowned = off; SELECT count(*) FROM t"), 30,
	'and keep them out when the ownership is back on');

# One call sweeps every segment: the rows of every foreign bucket go
# away from the disks, of both tables of the group
my $uvals1 = run("SELECT string_agg('(' || a || ',' || d::text || ')', ', ') "
				 . "FROM u WHERE gp.bucket(1024, a) = $b1");
my $uvals2 = run("SELECT string_agg('(' || a || ',' || d::text || ')', ', ') "
				 . "FROM u WHERE gp.bucket(1024, a) = $b2");
seg($foreign1)->safe_psql('postgres', "INSERT INTO u (a, d) VALUES $uvals1")
  if length($uvals1) > 0;
seg($foreign2)->safe_psql('postgres', "INSERT INTO u (a, d) VALUES $uvals2")
  if length($uvals2) > 0;
my $swept = run('SELECT gp.repair_moves()');
ok($swept >= $n1 + $n2, "the sweep removed $swept rows");
is(run('SELECT count(*) FROM t'), 30,
	'the aggregate of a slice answers the whole after the sweep');
is(run('SELECT count(*) FROM u'), 30,
	'and the second table of the group is clean too');

# The sweep repeats without taking anything
is(run('SELECT gp.repair_moves()'), 0, 'the sweep of a clean cluster takes nothing');

# The shares of the segments add up again
my $sum = 0;
foreach my $segment (@segments)
{
	$sum += $segment->safe_psql('postgres', 'SELECT sum(a) FROM t');
}
is($sum, 465, 'the shares of the segments add up after the sweep');

# A move keeps working beside the sweep
run("SELECT gp.move_bucket('t', $b1, 3)");
@rows = split(/\n/, run('SELECT a FROM t'));
is(scalar(@rows), 30, 'the move after the sweep keeps the whole');

$coordinator->stop;
foreach my $segment (@segments)
{
	$segment->stop;
}
done_testing();
