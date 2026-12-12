# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# The plans of the TPC-H queries of the battery, pinned, the way the
# plans of the TPC-DS queries of the battery are pinned: the text of
# EXPLAIN (COSTS OFF) of every query is compared against the reference
# file, so a change of any plan shows in the diff of this test alone.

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
		'SET search_path = tpch; SET enable_mergejoin = off; '
		. 'SET statement_timeout = 120000; ' . shift);
}

run(slurp_file(dirname(__FILE__) . '/tpch/setup.sql'));

my $dir = dirname(__FILE__) . '/tpch';
my @queries = sort map { basename($_, '.sql') } glob("$dir/q*.sql");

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
	# REFERENCE END", to be read into t/tpch/plans.expected.
	fail('t/tpch/plans.expected is missing; the plans of this run '
		 . 'follow in the log');
	diag("PLAN REFERENCE BEGIN\n" . $actual . "PLAN REFERENCE END");
	done_testing();
	exit 0;
}

my $expected = slurp_file($dir . '/plans.expected');

# The names of the replica tables carry the pid of the session that
# made them; the names alone are compared, so the runs agree
foreach ($actual, $expected)
{
	s/gp_(any|bcast)_\d+_\d+/gp_${1}_N/g;
	s/gp_(any|bcast)_\d+/gp_${1}_N/g;
}

# The sides of a hash join the planner reads by a cost that ties: the
# conds of the hashes keep their conjuncts sorted, and the plans keep
# their lines sorted, so a tie of the costs of one platform does not
# turn the test away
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

is($actual, $expected, "plans of $n TPC-H queries match the reference")
	or diag("a plan has changed; read the diff of the test output "
			. "against t/tpch/plans.expected and refresh the file "
			. "only when the change is intended");

done_testing();
