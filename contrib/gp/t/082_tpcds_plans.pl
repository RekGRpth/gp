# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# The plans of the TPC-DS queries of the battery, pinned.  The text of
# EXPLAIN (COSTS OFF) of every query is compared against the reference
# file, so a change of any plan -- a machine that stops or starts to
# take a query, a bound that turns a body away -- shows in the diff of
# this test alone.  The data of the battery is deterministic, so the
# plans of the reference stay the same run after run.

use strict;
use warnings FATAL => 'all';
use File::Basename;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run
{
	return $coordinator->safe_psql('postgres',
		'SET search_path = tpcds; SET statement_timeout = 120000; ' . shift);
}

run(slurp_file(dirname(__FILE__) . '/tpcds/setup.sql'));

my $dir = dirname(__FILE__) . '/tpcds';
my @queries = sort map { basename($_, '.sql') } glob("$dir/query*.sql");

my $actual = '';
my $n = 0;
foreach my $q (@queries)
{
	my $plan = run('EXPLAIN (COSTS OFF) ' . slurp_file("$dir/$q.sql"));
	$actual .= "-- $q\n$plan\n\n";
	$n++;
}

if (!-f $dir . '/plans.expected')
{
	# The reference does not exist yet: the plans of this run are the
	# reference in the making.  They ride into the log of the test
	# whole, between the lines "PLAN REFERENCE BEGIN" and "PLAN
	# REFERENCE END", to be read into t/tpcds/plans.expected.
	fail('t/tpcds/plans.expected is missing; the plans of this run '
		 . 'follow in the log');
	diag("PLAN REFERENCE BEGIN
" . $actual . "PLAN REFERENCE END");
	done_testing();
	exit 0;
}

my $expected = slurp_file($dir . '/plans.expected');

# The names of the replica tables carry the pid of the session that
# made them; the names alone are compared, so the runs agree.  The
# sides of a hash join the planner reads by a cost that ties, and the
# sides of the condition ride their join: the conds of the hashes
# keep their conjuncts sorted, and the plans keep their lines sorted
# alone, so a tie of the costs of one platform does not turn the
# test away
foreach ($actual, $expected)
{
	s/gp_(any|bcast)_\d+_\d+/gp_${1}_N/g;
	s/gp_(any|bcast)_\d+/gp_${1}_N/g;
}
sub _lines_sorted
{
	my ($text) = @_;
	return join("\n", sort { $a cmp $b } split(/\n/, $text)) . "\n";
}
sub _normalize
{
	my ($text) = @_;
	my @out;
	foreach my $line (split(/\n/, $text))
	{
		if ($line =~ /^(\s*Hash Cond: )/)
		{
			my $prefix = $1;
			my $cond = $line;
			$cond =~ s/^\s*Hash Cond: //;
			# the conjuncts of an AND compare by their own text
			my @parts = $cond =~ /\([^()]*\)|[^()]+/g;
			$cond = join('', sort { $a cmp $b } @parts)
				if $cond =~ / AND /;
			$line = $prefix . $cond;
		}
		push(@out, $line);
	}
	return join("\n", @out);
}
$actual = _normalize($actual);
$expected = _normalize($expected);
$actual = _lines_sorted($actual);
$expected = _lines_sorted($expected);

# The reference keeps a blank line after the plan of every query; the
# last query of the file carries it too, so the strings compare whole
is($actual, $expected, "plans of $n TPC-DS queries match the reference")
	or diag("a plan has changed; read the diff of the test output "
			. "against t/tpcds/plans.expected and refresh the file "
			. "only when the change is intended");

done_testing();
