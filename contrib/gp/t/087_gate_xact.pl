# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# A transaction with a transaction snapshot takes its snapshots at its BEGIN
# and leaves the gate of the distributed snapshot at once: a transaction
# that is open holds back no commit and no statement of another session,
# and still reads the state of its BEGIN in every statement of it

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(time sleep);

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster(
	coordinator_conf => "debug_parallel_query = 'regress'\n");

sub run { return $coordinator->safe_psql('postgres', shift); }

# The statements of the coordinator that keep a transaction open on a segment
sub open_transactions
{
	return join ' ', map {
		$_->safe_psql('postgres',
			"SELECT count(*) FROM pg_stat_activity WHERE datname = 'postgres' AND application_name = 'gp coordinator' AND xact_start IS NOT NULL"
		)
	} @segments;
}

run('CREATE TABLE t (a int, b text)');
run("SELECT gp.distribute('t', ARRAY['a'])");
run('CREATE TABLE u (a int, b text)');
run("SELECT gp.distribute('u', ARRAY['a'])");

# A table of another distribution group: its join with t moves rows
run('CREATE TABLE w (a int, c int)');
run("SELECT gp.distribute('w', ARRAY['c'])");
run("INSERT INTO t SELECT g, 't' || g FROM generate_series(1, 300) g");
run("INSERT INTO u SELECT g, 'u' || g FROM generate_series(1, 300) g");
run("INSERT INTO w SELECT g, g % 7 FROM generate_series(1, 300) g");

# What a transaction that began before the commit of the test reads
my $joined = run('SELECT count(*) FROM t JOIN w ON t.a = w.a');

# A transaction with a transaction snapshot opens, reads, and waits six
# seconds with nothing to do
my $open = $coordinator->background_psql('postgres', on_error_stop => 1);
$open->query_until(qr/open/,
	"\\echo open\nBEGIN ISOLATION LEVEL REPEATABLE READ;\n"
	. "SELECT count(*) FROM t;\n"
	. "SELECT pg_sleep(6);\n"
	. "\\echo open\n");

# A write of two tables over several segments commits beside it, while
# the open transaction still sleeps: a transaction that held the gate
# would hold the commit to the end of its sleep
sleep(1);
my $writer = $coordinator->background_psql('postgres', on_error_stop => 0);
my $started = time();
$writer->query_until(qr/start/,
	"\\echo start\nBEGIN;\n"
	. "INSERT INTO t SELECT g + 1000, 'w' || g FROM generate_series(1, 30) gs(g);\n"
	. "INSERT INTO u SELECT g + 1000, 'w' || g FROM generate_series(1, 30) gs(g);\n"
	. "INSERT INTO w SELECT g + 1000, 0 FROM generate_series(1, 30) gs(g);\n"
	. "COMMIT;\n\\echo written\n");
$writer->query_until(qr/written/, '');
my $took = time() - $started;
note(sprintf('the commit beside the open transaction took %.1f s', $took));
is($coordinator->safe_psql('postgres',
	"SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND state = 'active' AND wait_event = 'PgSleep'"),
	1, 'a commit answers beside an open transaction with a transaction snapshot');
unlike($writer->{stderr}, qr/ERROR/, 'and nothing stopped the commit');

# The open transaction goes on: each of its statements reads the BEGIN
my $answer = $open->query_until(qr/closed/,
	"SELECT count(*) FROM t WHERE a > 900;\n"
	. "SELECT count(*) FROM u WHERE a > 900;\n"
	. 'SELECT count(*) FROM t JOIN w ON t.a = w.a;'
	. "COMMIT;\n\\echo closed\n");
like($answer, qr/0\r?\n0\r?\n\Q$joined\E\r?\nclosed/,
	'and every statement of it reads the state of its BEGIN, a motion among them');
is(run('SELECT count(*) FROM t'), 330, 'the commit landed in t');
is(run('SELECT count(*) FROM u'), 330, 'and in u');
is(run('SELECT count(*) FROM t JOIN w ON t.a = w.a'), $joined + 30,
	'and a new transaction reads the new state');
is(open_transactions(), '0 0 0', 'no transaction of it stays open on a segment');
$open->quit;
$writer->quit;

# A transaction with a transaction snapshot writes, sees its own rows, and
# commits them
is(run('BEGIN ISOLATION LEVEL REPEATABLE READ;'
	. "INSERT INTO u VALUES (5000, 'r');"
	. 'SELECT count(*) FROM u WHERE a = 5000;'
	. 'SELECT count(*) FROM u WHERE a > 900;'
	. 'COMMIT;'), "1\n31", 'the transaction reads its own rows beside the ones of its BEGIN');
is(run('SELECT count(*) FROM u WHERE a = 5000'), 1, 'and commits them');
is(run('BEGIN ISOLATION LEVEL SERIALIZABLE;'
	. 'SELECT count(*) FROM u WHERE a > 900;'
	. 'ROLLBACK;'), '31', 'a serializable transaction reads as well');

# The isolation set after the BEGIN pins the same way
is(run('BEGIN;'
	. 'SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;'
	. 'SELECT count(*) FROM u WHERE a > 900;'
	. 'COMMIT;'), '31', 'an isolation level set after the BEGIN pins as well');

# A transaction that is not a block takes no snapshot of its own
eval { run("SET default_transaction_isolation = 'repeatable read'; SELECT count(*) FROM t") };
like($@, qr/ERROR:  distributed access in a transaction with a transaction snapshot requires an explicit BEGIN/,
	'a transaction without a block is refused as before');

# The transactions of the BEGIN export their snapshots for a motion.
# PostgreSQL refuses to prepare a transaction that exported a snapshot, so
# the writes of the transaction go to new transactions that import what
# the old ones exported.  The load of x into w moves its rows
run('CREATE TABLE x (a int, c int)');
run("SELECT gp.distribute('x', ARRAY['a'])");
run('INSERT INTO x SELECT g, g FROM generate_series(1, 300) g');
like(run('EXPLAIN (COSTS OFF) INSERT INTO w SELECT a, c FROM x'), qr/Motion/,
	'the load of a table into a table of another distribution moves its rows');
run('TRUNCATE w');
is(run('BEGIN ISOLATION LEVEL REPEATABLE READ;'
	. 'INSERT INTO w SELECT a, c FROM x;'
	. 'SELECT count(*) FROM w;'
	. 'COMMIT;'), '300',
	'a load that moves rows starts a transaction with a transaction snapshot and commits');
is(run('SELECT count(*) FROM w'), 300, 'and its rows are there');

# A read that moves rows, then a write
my $before = run('SELECT count(*) FROM t JOIN w ON t.a = w.a');
is(run('BEGIN ISOLATION LEVEL REPEATABLE READ;'
	. 'SELECT count(*) FROM t JOIN w ON t.a = w.a;'
	. 'INSERT INTO w VALUES (5000, 5000);'
	. 'UPDATE w SET a = 6000 WHERE c = 5000;'
	. 'SELECT count(*) FROM w WHERE a = 6000;'
	. 'COMMIT;'), "$before\n1",
	'a transaction with a transaction snapshot writes after a read that moves rows');
is(run('SELECT count(*) FROM w WHERE a = 6000'), 1, 'and commits the rows');

# A read that moves rows after the write, in a repeatable read and in a
# serializable transaction: both read the state of the BEGIN
is(run('BEGIN ISOLATION LEVEL REPEATABLE READ;'
	. 'SELECT count(*) FROM t JOIN w ON t.a = w.a;'
	. 'INSERT INTO w VALUES (8000, 8000);'
	. 'SELECT count(*) FROM t JOIN w ON t.a = w.a;'
	. 'COMMIT;'), "$before\n$before",
	'a read that moves rows comes after the write and reads the state of the BEGIN');
is(run('BEGIN ISOLATION LEVEL SERIALIZABLE;'
	. 'SELECT count(*) FROM t JOIN w ON t.a = w.a;'
	. 'INSERT INTO w SELECT a + 7000, c FROM x WHERE a <= 10;'
	. 'DELETE FROM w WHERE a = 6000;'
	. 'SELECT count(*) FROM w;'
	. 'COMMIT;'), "$before\n311", 'a serializable transaction writes after a read that moves rows');
is(run('SELECT count(*) FROM w'), 311, 'and commits its rows');
is(open_transactions(), '0 0 0', 'no transaction of them stays open on a segment');
is(join(' ', map { $_->safe_psql('postgres', 'SELECT count(*) FROM pg_prepared_xacts') }
		  @segments), '0 0 0', 'and none stays prepared');

$_->stop foreach (@segments, $coordinator);

done_testing();
