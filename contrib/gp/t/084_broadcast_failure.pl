# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# The broadcast of a CTE makes a replica of the set of the CTE on every
# segment, and the references of the query read the replica.  A failure of
# the making turns the machinery away: the statement keeps the plan of the
# coordinator and reports the failure, and the session goes on.  The
# making runs in a subtransaction, so the error of it leaves nothing on
# the stack of the snapshots of the session: a statement that caught the
# error bare ended on the assertion of the portal.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run { return $coordinator->safe_psql('postgres', shift); }
sub vplan_for
{
	return $coordinator->safe_psql('postgres',
		"EXPLAIN (VERBOSE, COSTS OFF) $_[0]");
}

run(<<'DDL');
CREATE TABLE t (a int, b text, v numeric);
SELECT gp.distribute('t', ARRAY['a']);
INSERT INTO t VALUES (1, 'x', 1), (1, 'y', 2), (2, 'x', 3), (2, 'y', 4),
	(3, 'x', 5), (3, 'z', 6), (4, 'z', 7), (5, 'x', 8), (5, 'y', 9), (6, 'x', 10);
CREATE TABLE r (a int);
SELECT gp.distribute('r', NULL);
INSERT INTO r VALUES (10), (20);
CREATE TABLE lt AS SELECT * FROM t;
CREATE TABLE lr AS SELECT * FROM r;
DDL

my $broadcast =
  'WITH s AS (SELECT DISTINCT b FROM t) SELECT s.b, r.a FROM s, r ORDER BY 1, 2';
my $local =
  'WITH s AS (SELECT DISTINCT b FROM lt) SELECT s.b, lr.a FROM s, lr ORDER BY 1, 2';

like(vplan_for($broadcast), qr/gp_bcast_\d+_\d+/,
	'a CTE of a small set joins against its replica');
is(run($broadcast), run($local),
	'the answer over the replica is the answer of the coordinator');

# The first replica of a session names the process of the session: a table
# of that name stands in the way of the making.  The statements of one
# script of psql share the process
sub failing
{
	my ($statement) = @_;

	return $coordinator->psql('postgres', join("\n",
		q{DO $$ BEGIN EXECUTE format('CREATE TABLE gp_bcast_%s_0 (x int)', pg_backend_pid()); END $$;},
		"$statement;",
		q{SELECT 'alive';},
		q{DO $$ BEGIN EXECUTE format('DROP TABLE gp_bcast_%s_0', pg_backend_pid()); END $$;},
		''));
}

my $warning =
  qr/WARNING:  the CTE s keeps the plan of the coordinator: its broadcast failed\nDETAIL:  relation "gp_bcast_\d+_0" already exists/;

my ($ret, $stdout, $stderr) = failing($broadcast);
is($ret, 0, 'a failure of the making of the replica loses no connection');
unlike($stderr, qr/ERROR: /,
	'a failure of the making of the replica is no error of the statement');
like($stderr, $warning, 'the session learns what turned the machinery away');
is(join("\n", split(/\n/, $stdout)),
	join("\n", split(/\n/, run($local)), 'alive'),
	'the statement answers as the coordinator does, and the session goes on');

# The plan of a statement rides a portal of a utility command, and the end
# of that portal asserts that the stack of the snapshots is the stack of
# its start: this is the statement that ends on the assertion when the
# error is caught bare
($ret, $stdout, $stderr) = failing("EXPLAIN (VERBOSE, COSTS OFF) $broadcast");
is($ret, 0, 'the plan of the statement over the failed making keeps the connection');
like($stderr, $warning, 'the plan reports the failure the same way');
unlike($stdout, qr/gp_bcast_/, 'the plan reads no replica');
like($stdout, qr/alive/, 'the session goes on');

$_->stop foreach (@segments, $coordinator);

done_testing();
