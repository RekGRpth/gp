# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# Every commit of a transaction that wrote on the segments prepares there
# first, whatever the number of segments it wrote.  A transaction that wrote
# one segment alone prepares too: a segment lost between the prepare and the
# commit keeps the transaction, and the worker of the coordinator commits it
# when the segment is back

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster(segments => 2);

sub run { return $coordinator->safe_psql('postgres', shift); }

# Whether a segment keeps a transaction of ours prepared
sub prepared
{
	my ($node) = @_;
	return $node->safe_psql('postgres',
		"SELECT count(*) FROM pg_prepared_xacts WHERE gid LIKE 'gp\\_%'");
}

sub nothing_prepared
{
	is(prepared($_), 0, 'no prepared transaction on ' . $_->name)
	  foreach @segments;
}

# The rows of t on one segment
sub rows_on
{
	my ($node) = @_;
	return $node->safe_psql('postgres', 'SELECT count(*) FROM t');
}

run('CREATE TABLE t (a int)');
run("SELECT gp.distribute('t', ARRAY['a'])");

# The statements of one transaction and of one statement commit, and
# leave nothing prepared behind
run('BEGIN; INSERT INTO t VALUES (1); COMMIT');
run('INSERT INTO t VALUES (2), (3), (4), (5), (6), (7), (8)');
is(run('SELECT count(*) FROM t'), 8, 'the writes of one and of two segments commit');
nothing_prepared();

SKIP:
{
	skip 'injection points are not supported by this build', 10
	  unless $ENV{enable_injection_points} eq 'yes';

	run('TRUNCATE t');
	$coordinator->safe_psql('postgres',
		"CREATE EXTENSION injection_points;
SELECT injection_points_attach('gp-after-prepare-transaction', 'wait')");

	# A row that one segment alone takes: the transaction prepares there
	my $key = run(
		"SELECT k FROM generate_series(1, 100) k, gp.distribution_policy p
		 WHERE p.relid = 't'::regclass
		   AND gp.bucket_segment(p.colocation_id,
								  gp.bucket(1024, k)) = 1 LIMIT 1");
	my $session = $coordinator->background_psql('postgres', on_error_stop => 0);
	$session->query_until(qr/start/,
		"\\echo start\nBEGIN; INSERT INTO t VALUES ($key);\nCOMMIT;\n\\echo committed\n");
	$coordinator->wait_for_event('client backend', 'gp-after-prepare-transaction');
	is(prepared($segments[0]), 1, 'the segment that took the row keeps the transaction prepared');
	is(prepared($segments[1]), 0, 'and the other segment keeps none');
	is(rows_on($segments[0]), 0, 'the row is not committed on the segment yet');

	# The segment is lost before it hears COMMIT PREPARED: the coordinator
	# commits and warns, and the worker commits the transaction on the
	# segment that comes back
	$segments[0]->stop;
	$coordinator->safe_psql('postgres',
		"SELECT injection_points_detach('gp-after-prepare-transaction');
SELECT injection_points_wakeup('gp-after-prepare-transaction')");
	$session->query_until(qr/committed/, '');
	like($session->{stderr},
		qr/WARNING:  could not run COMMIT PREPARED 'gp_\d+' on segment 1/,
		'the commit warns about the lost segment');
	$session->quit;

	$segments[0]->start;
	$coordinator->poll_query_until('postgres',
		'SELECT count(*) = 2 FROM gp.cluster_segments()')
	  or die 'segment 1 did not register again';
	$segments[0]->poll_query_until('postgres',
		"SELECT count(*) = 0 FROM pg_prepared_xacts WHERE gid LIKE 'gp\\_%'")
	  or die 'the transaction stays prepared on ' . $segments[0]->name;
	is(rows_on($segments[0]), 1, 'the worker committed the transaction on the segment that came back');
	is(run('SELECT count(*) FROM t'), 1, 'and the coordinator reads the row');
	nothing_prepared();
}

$_->stop foreach (@segments, $coordinator);

done_testing();
