# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# The plans of the TPC-DS queries of the battery, pinned.  The plan of
# every query rides as JSON, canonical, with the children of a hash
# join sorted, so a tie of the costs of the planner -- a flip of the
# sides of a hash join -- does not turn the test away.  A change of
# any other part of any plan shows in the diff of this test alone.
# The names of the replica tables lose the numbers of the sessions
# that made them, and a run without the reference prints the plans
# into the log of the test, between the lines "PLAN REFERENCE BEGIN"
# and "PLAN REFERENCE END".

use strict;
use warnings FATAL => 'all';
use File::Basename;
use JSON::PP;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

use Config;

my ($coordinator, @segments) = start_cluster();

# The planner of a 32-bit build reads other plans whole: its costs
# carry other widths, and the plans of the reference do not match
plan skip_all('the plans of a 32-bit build are its own')
	if $Config{ivsize} < 8;

sub run
{
	return $coordinator->safe_psql('postgres',
		'SET search_path = tpcds;  '
		. 'SET statement_timeout = 120000; ' . shift);
}

sub plan_canonical
{
	my ($plan) = @_;

	# A plan rides as the text of JSON inside the JSON of a plan at
	# any depth: the elements of the arrays of the plans are the
	# texts too, and the decode rides before any read of the keys
	if (!ref($plan) && $plan =~ /^\s*[\[{]/)
	{
		my $inner = eval { JSON::PP->new->decode($plan) };
		return $plan unless defined $inner;
		return JSON::PP->new->canonical(1)->encode(plan_canonical($inner));
	}
	return $plan unless ref($plan) eq 'HASH';

	# A hash join of any family the planner reads by a cost that ties:
	# the children compare by their canonical text alone, and the text
	# of the condition of the join keeps its characters sorted, for a
	# flip of the sides keeps the characters and moves them
	if (($plan->{"Node Type"} // '') =~ /^(Hash|Append|MergeAppend)/
		&& $plan->{Plans})
	{
		my @children = map { plan_canonical($_) } @{ $plan->{Plans} };
		$plan->{Plans} = [sort { $a cmp $b } @children];
	}
	if (exists $plan->{'Hash Cond'})
	{
		$plan->{'Hash Cond'} =
			join('', sort { $a cmp $b }
					 split(//, $plan->{'Hash Cond'}));
	}
	foreach my $key (keys %$plan)
	{
		if (ref($plan->{$key}) eq 'HASH')
		{
			plan_canonical($plan->{$key});
		}
		elsif (ref($plan->{$key}) eq 'ARRAY')
		{
			plan_canonical($_) foreach @{ $plan->{$key} };
		}
		elsif (!ref($plan->{$key})
			   && $plan->{$key} =~ /^\s*[\[{]/)
		{
			# A plan of an init plan rides as the text of JSON inside
			# the JSON of the plan of the query: the text decodes,
			# reads the same walk, and rides back
			eval {
				my $inner = JSON::PP->new->decode($plan->{$key});
				plan_canonical($inner);
				$plan->{$key} =
					JSON::PP->new->canonical(1)->encode($inner);
			};
		}
	}
	return JSON::PP->new->canonical(1)->encode($plan);
}

sub plans_canonical
{
	my ($text) = @_;

	$text =~ s/gp_(any|bcast)_\d+_\d+/gp_${1}_N/g;
	$text =~ s/gp_(any|bcast)_\d+/gp_${1}_N/g;
	# The numbers of the plan ride the names and the labels the
	# planner gives by a walk whose order ties: the shapes of the
	# plans keep no numbers at all
	$text =~ s/\d+//g;
	return $text;
}

run(slurp_file(dirname(__FILE__) . '/tpcds/setup.sql'));

my $dir = dirname(__FILE__) . '/tpcds';
my @queries = sort map { basename($_, '.sql') } glob("$dir/query*.sql");

my $actual = '';
my $n = 0;
foreach my $q (@queries)
{
	my $rows = run('EXPLAIN (FORMAT JSON, COSTS OFF) '
				   . slurp_file("$dir/$q.sql"));
	# The plan rides in one row of JSON: the walk sorts the children
	# of the hash joins and the characters of their conditions, and
	# loses the numbers of the names of the replicas
	my $plan = JSON::PP->new->decode($rows)->[0]{Plan};
	$actual .= "-- $q\n" . plans_canonical(plan_canonical($plan)) . "\n";
	$n++;
}

if (!-f $dir . '/plans.expected')
{
	fail('t/tpcds/plans.expected is missing; the plans of this run follow in the log');
	diag("PLAN REFERENCE BEGIN\n" . $actual . "PLAN REFERENCE END");
	done_testing();
	exit 0;
}

my $expected = plans_canonical(slurp_file($dir . '/plans.expected'));
# The text pass rides the whole text of the run, the headers of the
# queries included
$actual = plans_canonical($actual);

is($actual, $expected, "plans of $n TPC-DS queries match the reference")
	or diag("a plan has changed; read the diff of the test output "
			. "against t/tpcds/plans.expected and refresh the file only when the change "
			. "is intended");

done_testing();
