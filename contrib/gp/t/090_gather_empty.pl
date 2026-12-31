# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# A sorted gather reads the answer of every segment into a store of its own,
# and peeks at the first row of each store through a slot.  A segment that
# answers no rows leaves an empty store: the slot of that store must go with
# it.  A slot that stayed held the tuple descriptor of the table, and the end
# of the query reported it as a resource that was not closed

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run { return $coordinator->safe_psql('postgres', shift); }

# The errors and the warnings of one statement
sub stderr_of
{
	my ($sql) = @_;
	my $stdout;
	my $stderr = '';

	$coordinator->psql('postgres', "SET client_min_messages = warning; $sql",
		stdout => \$stdout, stderr => \$stderr);
	return $stderr;
}

run('CREATE TABLE e (a int)');
run("SELECT gp.distribute('e', ARRAY['a'])");
run('CREATE TABLE d (a int)');
run("SELECT gp.distribute('d', ARRAY['a'])");
run('INSERT INTO d SELECT g FROM generate_series(1, 300) g');

# A table that never got a row
is(run('SELECT count(*) FROM (SELECT a FROM e ORDER BY a) x'), 0,
	'a sorted gather over a table with no rows answers no rows');
unlike(stderr_of('SELECT count(*) FROM (SELECT a FROM e ORDER BY a) x'),
	qr/resource was not closed/,
	'and leaves no slot behind');

# A table that lost its rows
run('INSERT INTO e SELECT g FROM generate_series(1, 30) g');
run('TRUNCATE e');
is(run('SELECT count(*) FROM e'), 0, 'the truncated table has no rows');
unlike(stderr_of('SELECT count(*) FROM (SELECT a FROM e ORDER BY a) x'),
	qr/resource was not closed/,
	'a sorted gather over a truncated table leaves no slot behind');
unlike(stderr_of('SELECT * FROM e ORDER BY a LIMIT 1'),
	qr/resource was not closed/,
	'a sorted gather with a limit over it leaves no slot behind');

# The empty table beside a full one in a set operation
is(run('SELECT count(*) FROM (SELECT a FROM d EXCEPT SELECT a FROM e) x'), 300,
	'a set operation over a table with no rows answers the rows of the other');
unlike(stderr_of('SELECT count(*) FROM (SELECT a FROM d EXCEPT SELECT a FROM e) x'),
	qr/resource was not closed/,
	'and leaves no slot behind');

$_->stop foreach (@segments, $coordinator);

done_testing();
