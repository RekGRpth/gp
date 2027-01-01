# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# An INSERT ... SELECT whose rows move between the segments begins the
# transactions of the segments with the snapshots of the statement and
# leaves the gate of the distributed snapshot at once: a load of many rows
# holds back no commit, and still reads the state of its start

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(time sleep);

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run { return $coordinator->safe_psql('postgres', shift); }

# The load of the test: a million rows of src into a table of another
# distribution.  It takes a fraction of a second here and longer on a slow
# machine: enough for a commit to land beside it
my $rows = 1000000;
my $load = 'INSERT INTO dst SELECT a, c FROM src';

# A row outside the range of the load: the commit of the test puts it there
my $late = 2000000;

# The statements of the coordinator that keep a transaction open on a segment
sub open_transactions
{
	return join ' ', map {
		$_->safe_psql('postgres',
			"SELECT count(*) FROM pg_stat_activity WHERE datname = 'postgres' AND application_name = 'gp coordinator' AND state = 'idle in transaction'"
		)
	} @segments;
}

# The load of the test in the activity of the coordinator
sub loads
{
	return $coordinator->safe_psql('postgres',
		"SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND state = 'active' AND query LIKE '%INSERT INTO dst SELECT a, c FROM src%'"
	);
}

run('CREATE TABLE src (a int, c int)');
run("SELECT gp.distribute('src', ARRAY['a'])");
run('CREATE TABLE dst (a int, c int)');
run("SELECT gp.distribute('dst', ARRAY['c'])");
run("INSERT INTO src SELECT g, g % 7 FROM generate_series(1, $rows) g");

like(run("EXPLAIN (COSTS off) $load"), qr/Motion: true/,
	'the rows of the load move between the segments');

# A commit beside the load
my $load_started = time();
my $writer = $coordinator->background_psql('postgres', on_error_stop => 1);
$writer->query_until(qr/start/,
	"\\echo start\n$load;\n\\echo loaded\n");
$coordinator->poll_query_until('postgres',
	"SELECT count(*) = 1 FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND state = 'active' AND wait_event = 'GpResult' AND query LIKE '%INSERT INTO dst SELECT a, c FROM src%'"
) or die 'the load does not wait for the segments';

# The load shows in the activity before it takes its snapshots: the commit
# must land after the load began to wait for the segments, which it does
# once the segments read through the snapshots of the statement
sleep(0.2);

my $started = time();
run("INSERT INTO src VALUES ($late, 0)");
my $took = time() - $started;
is(loads(), 1, 'and the load went on all the while');

my $answer = $writer->query_until(qr/loaded/, '');
my $load_time = time() - $load_started;

# The commit must answer long before the load ends.  Half of the load is
# the bound on every machine: a slow one makes the commit slow as well,
# and a load that holds the commit makes it wait for the whole load
cmp_ok($took, '<', $load_time / 2,
	sprintf('a commit answers beside the load (the commit took %.1f s, the load %.1f s)',
		$took, $load_time));
unlike($answer, qr/ERROR/, 'and nothing stopped the load');
is(run('SELECT count(*) FROM dst'), "$rows",
	'the load read the state of its start: the row of the commit is not in it');
is(run("SELECT count(*) FROM dst WHERE a = $late"), 0,
	'not in any segment');
$writer->quit;
is(open_transactions(), '0 0 0',
	'no transaction of the load stays open on a segment');

# A load that comes after a write of its transaction runs in the
# transactions that are open there, as one command, as before
is(run('BEGIN;'
	. "INSERT INTO dst VALUES (-1, -1);"
	. "$load;"
	. 'SELECT count(*) FROM dst WHERE a = -1;'
	. 'COMMIT;'), '1', 'a load after a write of its transaction runs as before');
# src has one row more since the commit of the test
is(run('SELECT count(*) FROM dst'), 2 * $rows + 2,
	'and commits its rows beside the ones of the first load');

# A load in a transaction with a transaction snapshot reads the state of
# its BEGIN, with the row that committed after the first load
is(run("BEGIN ISOLATION LEVEL REPEATABLE READ; $load; COMMIT;"
	. 'SELECT count(*) FROM dst'), 3 * $rows + 3,
	'a load in a transaction with a transaction snapshot reads the state of its BEGIN');
is(run("SELECT count(*) FROM dst WHERE a = $late"), 2,
	'with the row of the second load too, which read it as well');
is(open_transactions(), '0 0 0',
	'no transaction of it stays open on a segment');

# The same load starts a block of READ COMMITTED: the transaction takes
# its snapshot there, and the load runs in the transactions that keep it
run('TRUNCATE dst');
is(run("BEGIN; $load; SELECT count(*) FROM dst WHERE a = $late; SELECT count(*) FROM dst; COMMIT;"),
	"1\n" . ($rows + 1),
	'a load that moves rows starts a block of READ COMMITTED and commits');
run('TRUNCATE dst');
run("BEGIN; $load; ROLLBACK");
is(run('SELECT count(*) FROM dst'), 0,
	'and a block that rolls back after the load leaves nothing');
is(open_transactions(), '0 0 0',
	'no transaction of the block stays open on a segment');

$_->stop foreach (@segments, $coordinator);

done_testing();
