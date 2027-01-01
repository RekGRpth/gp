# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# A transaction of READ COMMITTED takes a transaction snapshot when it first
# sends a command to the segments inside a block.  From then on it reads the
# state of that moment on the segments and on the coordinator, and no
# statement of it holds the gate of the distributed snapshot: a commit
# answers beside a long read that comes after a write

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(time);

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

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
run("SELECT gp.distribute('u', ARRAY['b'])");
run('CREATE TABLE l (a int)');
run("INSERT INTO t SELECT g, 't' || g FROM generate_series(1, 300) g");
run("INSERT INTO u SELECT g, 'u' || g FROM generate_series(1, 300) g");
run('INSERT INTO l SELECT g FROM generate_series(1, 300) g');
my $rows = 300;

# Statements outside a block are transactions alone: each one reads the
# commits that came before it
run("INSERT INTO t VALUES ($rows + 1, 'autocommit')");
is(run("SELECT count(*) FROM t WHERE a = $rows + 1"), 1,
	'a statement outside a block reads the commit before it');
run("DELETE FROM t WHERE a = $rows + 1");

# The transaction takes its snapshot at its first write
run("BEGIN; INSERT INTO t VALUES ($rows + 1, 'own');"
	. "SELECT count(*) FROM t WHERE a = $rows + 1; COMMIT");
is(run('SELECT count(*) FROM t'), $rows + 1, 'the write of the block commits');

# A commit of another session after the write shows in none of the reads
# that come after it: on the segments, in a motion, and on the coordinator
{
	my $session = $coordinator->background_psql('postgres', on_error_stop => 1);
	$session->query_until(qr/^WROTE1\R/m,
		"\\echo start\nBEGIN;\nINSERT INTO u VALUES ($rows + 1, 'own');\n\\echo WROTE1\n");
	run("INSERT INTO t VALUES ($rows + 2, 'other');"
		. "INSERT INTO l VALUES ($rows + 2);");

	# t has the row of the block and u the own write, both with the same
	# key, and l has no row of the other session
	# The markers must not be words of the answer, as the level of the
	# transaction: the wait ends at the first line that matches
	my $expect = join '\\R', ($rows + 1, $rows + 1, $rows, $rows + 1);
	my $answer = $session->query_until(qr/^STATEREAD\R/m, ''
		. "SELECT count(*) FROM t;\n"
		. "SELECT count(*) FROM t JOIN u ON t.a = u.a;\n"
		. "SELECT count(*) FROM l;\n"
		. "SELECT count(*) FROM u;\n"
		. "SHOW transaction_isolation;\n"
		. "\\echo STATEREAD\n");
	like($answer,
		qr/^$expect\Rrepeatable read\RSTATEREAD\R$/m,
		'a read after a write sees the state of the write, and no commit after it');
	$session->query('COMMIT');
	$session->quit;
}
is(run("SELECT count(*) FROM t WHERE a = $rows + 2"), 1,
	'and a new transaction sees the commit of the other session');
is(run("SELECT count(*) FROM u WHERE a = $rows + 1"), 1, 'the write of the block commits');

# The transaction saw its own write in the block above
is(run("SELECT count(*) FROM u WHERE a = $rows + 1 AND b = 'own'"), 1,
	'the transaction read its own write');

# A transaction that reads before it writes takes its snapshot at the write:
# a commit that comes between the read and the write shows in the reads
# after the write
{
	my $before = run('SELECT count(*) FROM l');
	run("INSERT INTO l VALUES ($rows + 3)");
	my $after = run('SELECT count(*) FROM l');
	is(run("BEGIN; SELECT count(*) FROM l; DELETE FROM t WHERE a = 1;"
		. "SELECT count(*) FROM l; SELECT count(*) FROM t; COMMIT"),
		"$after\n$after\n" . ($rows + 1),
		'a read before the write sees the state of its statement, one after it the state of the write');

	run("INSERT INTO l VALUES ($rows + 4)");
	my $session = $coordinator->background_psql('postgres', on_error_stop => 1);
	$session->query_until(qr/read/,
		"\\echo start\nBEGIN;\nSELECT count(*) FROM l;\n\\echo read\n");
	run("INSERT INTO l VALUES ($rows + 5)");
	like($session->query_until(qr/read2/,
			"DELETE FROM t WHERE a = 2;\nSELECT count(*) FROM l;\n\\echo read2\n"),
		qr/^@{[$after + 2]}\Rread2$/m,
		'a read before the write sees the state of its statement');
	run("INSERT INTO l VALUES ($rows + 6)");
	like($session->query_until(qr/read3/,
			"SELECT count(*) FROM l;\n\\echo read3\n"),
		qr/^@{[$after + 2]}\Rread3$/m,
		'a read after the write sees the commits before the write and none after it');
	$session->query('COMMIT');
	$session->quit;
}
is(run('SELECT count(*) FROM t'), $rows, 'the deletes of the two blocks landed');

# A commit answers beside a long read that comes after a write of the same
# transaction: the read holds the gate no more
{
	my $reader = $coordinator->background_psql('postgres', on_error_stop => 1);
	$reader->query_until(qr/wrote/,
		"\\echo start\nBEGIN;\nINSERT INTO u VALUES ($rows + 2, 'own');\n\\echo wrote\n");
	$reader->query_until(qr/reading/,
		"\\echo reading\nSELECT count(*) + 0 * (SELECT count(pg_sleep(0.1)) FROM generate_series(1, 60)) FROM t;\n");
	$coordinator->poll_query_until('postgres',
		"SELECT count(*) = 1 FROM pg_stat_activity WHERE state = 'active' AND wait_event = 'PgSleep'"
	) or die 'the read after the write does not run';

	my $started = time();
	run("INSERT INTO t VALUES ($rows + 3, 'beside')");
	my $took = time() - $started;
	is($coordinator->safe_psql('postgres',
		"SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND wait_event = 'PgSleep'"),
		1, sprintf('a commit answers beside a read after a write of another transaction (%.1f s)', $took));
	$reader->query_until(qr/^$rows\R/m, '');
	$reader->query('COMMIT');
	$reader->quit;
}
is(run("SELECT count(*) FROM t WHERE a = $rows + 3"), 1, 'and the commit landed');
is(run("SELECT count(*) FROM u WHERE a = $rows + 2"), 1, 'and the read transaction committed its write');

# A transaction holds a table it updates from its first write to its end: a
# second one that updates the table waits for it, and takes its snapshot
# when its own write goes on, so the write sees what the first one
# committed
{
	my $n = run('SELECT count(*) FROM t');
	my $first = $coordinator->background_psql('postgres', on_error_stop => 1);
	$first->query_until(qr/wrote/,
		"\\echo start\nBEGIN;\nUPDATE t SET b = 'first' WHERE a = 250;\n\\echo wrote\n");
	my $second = $coordinator->background_psql('postgres', on_error_stop => 1);
	like($second->query_until(qr/read/,
			"\\echo start\nBEGIN;\nSELECT count(*) FROM t;\n\\echo read\n"),
		qr/^$n\Rread$/m, 'a transaction reads the state before the write of another one');
	$second->query_until(qr/writing/,
		"\\echo writing\nUPDATE t SET b = 'second' WHERE a = 251;\n\\echo wrote\n");
	$coordinator->poll_query_until('postgres',
		"SELECT count(*) = 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%UPDATE t SET b = %second%'"
	) or die 'the second writer does not wait for the first one';
	$first->query("INSERT INTO t VALUES (9300, 'first')");
	$first->query('COMMIT');
	$first->quit;
	like($second->query_until(qr/wrote/, ''),
		qr/wrote/, 'and goes on when the first one commits');
	like($second->query_until(qr/read2/,
			"SELECT count(*) FROM t;\n\\echo read2\n"),
		qr/^@{[$n + 1]}\Rread2$/m,
		'its write takes the snapshot after the wait, and sees what the first one committed');
	$second->query('COMMIT');
	$second->quit;
}
is(run("SELECT b FROM t WHERE a = 251"), 'second', 'and the write of the second one commits');

# Across tables nothing holds the second writer back: an update of a row
# that changed after the snapshot of the transaction fails, as in any
# transaction of REPEATABLE READ, and the transaction rolls back
{
	my $session = $coordinator->background_psql('postgres', on_error_stop => 0);
	$session->query_until(qr/wrote/,
		"\\echo start\nBEGIN;\nINSERT INTO t VALUES (9400, 'x');\n\\echo wrote\n");
	run("UPDATE u SET a = 9401 WHERE b = 'u5'");
	$session->query("UPDATE u SET a = 9402 WHERE b = 'u5'");
	like($session->{stderr},
		qr/ERROR:  could not serialize access due to concurrent update/,
		'an update of a row that changed after the snapshot fails');
	$session->query('ROLLBACK');
	$session->quit;
}
is(run("SELECT a FROM u WHERE b = 'u5'"), 9401, 'the row keeps the update that came first');
is(run("SELECT count(*) FROM t WHERE a = 9400"), 0, 'and the transaction that failed rolled back');

# A function reads the state of the transaction through its own statements:
# a commit of another session after the write shows in none of its reads
{
	run('CREATE FUNCTION f() RETURNS int LANGUAGE plpgsql AS $f$ '
		. 'BEGIN INSERT INTO u VALUES (9001, ' . "'f'" . '); '
		. 'RETURN (SELECT count(*) FROM u WHERE a = 9001); END $f$');
	my $u = run('SELECT count(*) FROM u');
	my $session = $coordinator->background_psql('postgres', on_error_stop => 1);
	$session->query_until(qr/wrote/,
		"\\echo start\nBEGIN;\nINSERT INTO t VALUES (9004, 'x');\n\\echo wrote\n");
	run("INSERT INTO l VALUES (9002)");
	run("INSERT INTO u VALUES (9005, 'other')");
	is($session->query('SELECT f()'), '1',
		'a function reads its own write of the transaction');
	is($session->query('SELECT count(*) FROM u'), $u + 1,
		'and a statement after it sees the write of the function and no commit after the snapshot');
	is($session->query('SELECT count(*) FROM l WHERE a = 9002'), 0,
		'and no commit of another session in a table of the coordinator');
	$session->query('COMMIT');
	$session->quit;
}
is(run("SELECT count(*) FROM u WHERE a IN (9001, 9005)"), 2, 'and the writes of both sessions commit');

# A cursor keeps the snapshot of its declaration, and a read after the
# write sees the write
{
	my $declared = run('SELECT count(*) FROM l');
	my $session = $coordinator->background_psql('postgres', on_error_stop => 1);
	$session->query_until(qr/declared/,
		"\\echo start\nBEGIN;\nDECLARE c CURSOR FOR SELECT count(*) FROM l;\n\\echo declared\n");
	run("INSERT INTO l VALUES (9101)");
	$session->query_until(qr/CURWROTE/,
		"INSERT INTO t VALUES (9102, 'x');\n\\echo CURWROTE\n");
	like($session->query_until(qr/CURFETCHED/,
			"FETCH 1 FROM c;\n\\echo CURFETCHED\n"),
		qr/^$declared\RCURFETCHED$/m,
		'a cursor declared before the write keeps its snapshot');
	like($session->query_until(qr/CURREAD/,
			"SELECT count(*) FROM l;\n\\echo CURREAD\n"),
		qr/^@{[$declared + 1]}\RCURREAD$/m,
		'and a read after the write sees the row that came before the write');
	$session->query('COMMIT');
	$session->quit;
}
is(run('SELECT count(*) FROM t WHERE a = 9102'), 1, 'and the transaction commits');

# A subtransaction that rolls back leaves the snapshot where it was
my $l2 = run('SELECT count(*) FROM l');
is(run("BEGIN; INSERT INTO t VALUES (9200, 'x'); SAVEPOINT s; INSERT INTO l VALUES (9201);"
	. "ROLLBACK TO s; SELECT count(*) FROM l; COMMIT"),
	$l2, 'a subtransaction that rolls back leaves no row in a table of the coordinator');

is(open_transactions(), '0 0 0', 'no transaction of them stays open on a segment');
is(join(' ', map { $_->safe_psql('postgres', 'SELECT count(*) FROM pg_prepared_xacts') }
		  @segments), '0 0 0', 'and none stays prepared');

$_->stop foreach (@segments, $coordinator);

done_testing();
