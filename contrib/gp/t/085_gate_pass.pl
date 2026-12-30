# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# The pass of the recovery worker outside the lock of the distributed
# snapshot: a long statement of one session holds back neither the pass
# nor the statements of other sessions, and the pass reaches a segment
# that stopped while a long statement runs

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(time sleep);

use GpTest qw(start_cluster);

# The worker makes a pass every second: passes are sure to come while a
# long statement runs
my ($coordinator, @segments) = start_cluster(
	coordinator_conf => "gp.recovery_interval = 1\n");

sub run { return $coordinator->safe_psql('postgres', shift); }

is(run('SHOW gp.recovery_interval'), '1',
	'the configuration of the server sets the interval of the passes');

run('CREATE TABLE t (a int)');
run("SELECT gp.distribute('t', ARRAY['a'])");
run('INSERT INTO t SELECT g FROM generate_series(1, 400) g');

# A statement of eight seconds, a fiftieth of a second per row of t: its
# gather takes the lock of the distributed snapshot at its first row and
# keeps it to the end of the statement
sub long_statement
{
	my $session = $coordinator->background_psql('postgres', on_error_stop => 1);

	$session->query_until(qr/start/,
		"\\echo start\nSELECT count(*) FROM t CROSS JOIN LATERAL (SELECT pg_sleep(0.02) WHERE t.a > 0) s;\n"
	);
	$coordinator->poll_query_until('postgres',
		"SELECT count(*) = 1 FROM pg_stat_activity WHERE wait_event = 'PgSleep'")
	  or die 'the long statement does not run';
	return $session;
}

# The worker of the recovery that waits at the gate of the distributed
# snapshot
sub worker_at_gate
{
	return $coordinator->safe_psql('postgres',
		"SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'gp recovery' AND wait_event = 'GpDtxGate'"
	);
}

my $long = long_statement();

# Passes of the worker come and go while the statement runs
sleep(2);
is(worker_at_gate(), 0,
	'the worker of the recovery does not wait for the long statement');

my @slow;
for my $i (1 .. 3)
{
	my $started = time();
	my $answer = run('SELECT count(*) FROM t');
	my $took = time() - $started;

	is($answer, 400,
		"a statement of another session answers while the long one runs ($i)");
	push(@slow, sprintf('%.1f s', $took)) if $took > 3;
}
is(scalar(@slow), 0, 'and none of them waited for the long one');
like($long->query_until(qr/^400$/m, ''), qr/^400$/m,
	'the long statement answers');

# A segment stops while a long statement runs: the pass reaches it at
# once, where a pass under the lock would wait the statement out first
$long = long_statement();
$segments[0]->stop('immediate');
my $reached = '';
for (1 .. 40)
{
	# The statement is known by its text: between two of its sleeps its
	# wait is no event for a moment, and a stop of a segment takes long
	# enough for the loop to meet that moment
	my $running = $coordinator->safe_psql('postgres',
		"SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND state = 'active' AND query LIKE '%pg_sleep(0.02) WHERE t.a > 0%'"
	);

	last if $running ne '1';
	if (slurp_file($coordinator->logfile) =~
		qr/WARNING:  could not connect to segment 1 at /)
	{
		$reached = $running;
		last;
	}
	sleep(0.1);
}
is($reached, '1',
	'the worker of the recovery reaches the stopped segment while the long statement runs'
);
like($long->query_until(qr/^400$/m, ''), qr/^400$/m,
	'and the long statement answers');

$long->quit;

is(run("SELECT current_setting('gp.connect_timeout')"), '5s',
	'a connection to another node gives up connecting after five seconds');
is(run("SELECT current_setting('gp.keepalive_idle')"), '30s',
	'and asks an idle node to answer after thirty seconds');

$_->stop foreach (@segments[1 .. $#segments]);
$coordinator->stop('immediate', fail_ok => 1);

done_testing();
