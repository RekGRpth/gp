# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# A statement that reads the segments takes its snapshots at its start and
# leaves the gate of the distributed snapshot at once: a long read holds
# back no commit and no statement of another session, and still sees one
# state of the cluster from its first row to its last

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(time sleep);

use GpTest qw(start_cluster);

# The plans of the coordinator get a parallel plan wherever the planner can:
# a query inside a parallel operation takes no snapshot the usual way, and
# must pin all the same
my ($coordinator, @segments) = start_cluster(
	coordinator_conf => "debug_parallel_query = 'regress'\n");

sub run { return $coordinator->safe_psql('postgres', shift); }

# The statements of the coordinator that keep a transaction open on a segment
sub open_transactions
{
	return join ' ', map {
		$_->safe_psql('postgres',
			"SELECT count(*) FROM pg_stat_activity WHERE datname = 'postgres' AND application_name = 'gp coordinator' AND state = 'idle in transaction'"
		)
	} @segments;
}

run('CREATE TABLE t (a int, b text)');
run("SELECT gp.distribute('t', ARRAY['a'])");
run('CREATE TABLE u (a int, b text)');
run("SELECT gp.distribute('u', ARRAY['a'])");
run("INSERT INTO t SELECT g, 't' || g FROM generate_series(1, 300) g");
run("INSERT INTO u SELECT g, 'u' || g FROM generate_series(1, 300) g");

# A statement of six seconds: its gather takes its snapshots at its first
# row and keeps them to the end of the statement
sub long_statement
{
	my $session = $coordinator->background_psql('postgres', on_error_stop => 1);

	$session->query_until(qr/start/,
		"\\echo start\nSELECT count(*) FROM t CROSS JOIN LATERAL (SELECT pg_sleep(0.02) WHERE t.a > 0) s;\n"
	);
	$coordinator->poll_query_until('postgres',
		"SELECT count(*) = 1 FROM pg_stat_activity WHERE wait_event = 'PgSleep'"
	) or die 'the long statement does not run';
	return $session;
}

# A write of two tables over several segments commits beside the long read,
# and the read that started before it sees none of it
my $long = long_statement();
sleep(1);
my $started = time();
my $writer = $coordinator->background_psql('postgres', on_error_stop => 1);
$writer->query_until(qr/start/,
	"\\echo start\nBEGIN;\nINSERT INTO t SELECT g + 1000, 'w' || g FROM generate_series(1, 30) gs(g);\nINSERT INTO u SELECT g + 1000, 'w' || g FROM generate_series(1, 30) gs(g);\nCOMMIT;\n\\echo written\n"
);
$writer->query_until(qr/written/, '');
my $took = time() - $started;
note(sprintf('the commit beside the long read took %.1f s', $took));
is($coordinator->safe_psql('postgres',
	"SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND state = 'active' AND query LIKE '%pg_sleep(0.02)%'"),
	1, 'and the long statement went on all the while');
like($long->query_until(qr/^300$/m, ''), qr/^300$/m,
	'and the read that started before it sees none of its rows');
is(run('SELECT count(*) FROM t'), 330, 'the commit landed in t');
is(run('SELECT count(*) FROM u'), 330, 'and in u');
$writer->quit;

# A statement reads t, waits, reads u.  A transaction that writes both and
# commits in between shows in both of its halves or in none.  The statement
# waits for an advisory lock that a session of the test holds, not for a
# fixed time: on a slow machine it still waits when the write comes
my $holder = $coordinator->background_psql('postgres', on_error_stop => 1);
$holder->query_until(qr/locked/,
	"\\echo start\nSELECT pg_advisory_lock(7531);\n\\echo locked\n");
for my $i (1 .. 3)
{
	my $base = 1000 + $i * 100;

	$long = $coordinator->background_psql('postgres', on_error_stop => 1);
	$long->query_until(qr/start/,
		"\\echo start\nSELECT (SELECT count(*) + 0 * (SELECT count(pg_advisory_xact_lock(7531)) FROM generate_series(1, 1)) FROM t WHERE a > 900), (SELECT count(*) FROM u WHERE a > 900);\n"
	);
	$coordinator->poll_query_until('postgres',
		"SELECT count(*) = 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND wait_event = 'advisory'"
	) or die 'the reading statement does not wait';
	run("BEGIN;\nINSERT INTO t SELECT g + $base, 'x' || g FROM generate_series(1, 40) gs(g);\nINSERT INTO u SELECT g + $base, 'x' || g FROM generate_series(1, 40) gs(g);\nCOMMIT;"
	);
	$holder->query_until(qr/locked/, "SELECT pg_advisory_unlock(7531);\nSELECT pg_advisory_lock(7531);\n\\echo locked\n");
	like($long->query_until(qr/^\d+\|\d+$/m, ''), qr/^(\d+)\|\1$/m,
		"the two reads of one statement see the same state ($i)");
}
$holder->quit;
is(run('SELECT count(*) FROM t'), 450, 'the writes of the three rounds landed');
is(run('SELECT count(*) FROM u'), 450, 'in both tables');

# A statement that fails in the middle leaves no transaction open, and the
# session goes on
eval { run('SELECT 1 / (a - 1) FROM t'); };
like($@, qr/ERROR:  division by zero/, 'a statement fails in the middle');
is(run('SELECT count(*) FROM t'), 450, 'and the session goes on');
is(open_transactions(), '0 0 0', 'no transaction of a statement stays open on a segment');

# A write of the same transaction takes the connections out of the read:
# a cursor stays open across it
my $rows = run('SELECT count(*) FROM t');
is(run('BEGIN;'
	. 'DECLARE c CURSOR FOR SELECT count(*) FROM t;'
	. 'FETCH 1 FROM c;'
	. "INSERT INTO u VALUES (5000, 'c');"
	. 'SELECT count(*) FROM u WHERE a = 5000;'
	. 'CLOSE c;'
	. 'COMMIT;'), "$rows\n1",
	'a write answers in a transaction that keeps a cursor on a read open');
is(run('SELECT count(*) FROM u WHERE a = 5000'), 1, 'and stays committed');

# An error that a function of the statement catches ends a subtransaction
# only: the statement keeps its snapshots and its answer
run('CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $f$ BEGIN '
	. 'BEGIN PERFORM 1 / 0; EXCEPTION WHEN division_by_zero THEN NULL; END; '
	. 'RETURN 1; END $f$;');
is(run('SELECT count(f()) FROM t'), 450,
	'a caught error inside a statement leaves its read whole');
is(open_transactions(), '0 0 0',
	'and no transaction of the statement stays open on a segment');

# A transaction snapshot takes the gate as before
is(run('BEGIN ISOLATION LEVEL REPEATABLE READ;'
	. 'SELECT count(*) FROM t;'
	. 'COMMIT;'), 450, 'a transaction with a transaction snapshot reads');

$_->stop foreach (@segments, $coordinator);

done_testing();
