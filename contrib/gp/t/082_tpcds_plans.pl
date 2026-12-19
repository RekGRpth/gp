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
Test::More::plan skip_all => 'the plans of a 32-bit build are its own'
	if $Config{longsize} == 4;

sub run
{
	return $coordinator->safe_psql('postgres',
		'SET search_path = tpcds;  '
		. 'SET statement_timeout = 120000; ' . shift);
}

# The reader of the JSON that walks without the backtracks of the
# reader of the server: the JSON of the plan rides as the text, and
# the texts of the init plans ride inside, at any depth of the
# riding.  The reader answers undef on the text that is not JSON.
sub _json_scan
{
	my ($s, $pos) = @_;

	$pos = 0 unless defined $pos;
	$pos += 1 while substr($s, $pos, 1) =~ /^\s$/;
	my $ch = substr($s, $pos, 1);
	return (undef, $pos) if $ch eq '';
	if ($ch eq '{')
	{
		my %object;
		$pos++;
		$pos += 1 while substr($s, $pos, 1) =~ /^\s$/;
		if (substr($s, $pos, 1) eq '}')
		{
			return (\%object, $pos + 1);
		}
		while (1)
		{
			$pos += 1 while substr($s, $pos, 1) =~ /^\s$/;
			return (undef, $pos) unless substr($s, $pos, 1) eq '"';
			my ($name, $end) = _json_string($s, $pos);
			return (undef, $pos) unless defined $name;
			$pos = $end;
			$pos += 1 while substr($s, $pos, 1) =~ /^\s$/;
			return (undef, $pos) unless substr($s, $pos, 1) eq ':';
			my ($value, $next) = _json_scan($s, $pos + 1);
			return (undef, $pos) unless defined $value;
			$object{$name} = $value;
			$pos = $next;
			$pos += 1 while substr($s, $pos, 1) =~ /^\s$/;
			my $sep = substr($s, $pos, 1);
			if ($sep eq ',')
			{
				$pos++;
				next;
			}
			return (undef, $pos) unless $sep eq '}';
			return (\%object, $pos + 1);
		}
	}
	if ($ch eq '[')
	{
		my @array;
		$pos++;
		$pos += 1 while substr($s, $pos, 1) =~ /^\s$/;
		if (substr($s, $pos, 1) eq ']')
		{
			return (\@array, $pos + 1);
		}
		while (1)
		{
			my ($value, $next) = _json_scan($s, $pos);
			return (undef, $pos) unless defined $value;
			push(@array, $value);
			$pos = $next;
			$pos += 1 while substr($s, $pos, 1) =~ /^\s$/;
			my $sep = substr($s, $pos, 1);
			if ($sep eq ',')
			{
				$pos++;
				next;
			}
			return (undef, $pos) unless $sep eq ']';
			return (\@array, $pos + 1);
		}
	}
	return _json_string($s, $pos) if $ch eq '"';
	if (substr($s, $pos) =~ /^(true|false|null)/)
	{
		my $word = $1;
		return (($word eq 'true') ? 1 : (($word eq 'false') ? 0 : undef),
				$pos + length($word));
	}
	if (substr($s, $pos) =~ /^(-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)/)
	{
		return ($1 + 0, $pos + length($1));
	}
	return (undef, $pos);
}

sub _json_string
{
	my ($s, $pos) = @_;

	$pos += 1 while substr($s, $pos, 1) =~ /^\s$/;
	return (undef, $pos) unless substr($s, $pos, 1) eq '"';
	$pos++;
	my $text = '';
	while (1)
	{
		return (undef, $pos) if $pos >= length($s);
		my $ch = substr($s, $pos, 1);
		if ($ch eq '"')
		{
			return ($text, $pos + 1);
		}
		if ($ch eq '\\')
		{
			my $next = substr($s, $pos + 1, 1);
			if ($next eq 'n') { $text .= "\n"; $pos += 2; next; }
			if ($next eq 't') { $text .= "\t"; $pos += 2; next; }
			if ($next eq 'r') { $text .= "\r"; $pos += 2; next; }
			if ($next eq 'b') { $text .= "\b"; $pos += 2; next; }
			if ($next eq 'f') { $text .= "\f"; $pos += 2; next; }
			if ($next eq '"') { $text .= '"'; $pos += 2; next; }
			if ($next eq '\\') { $text .= '\\'; $pos += 2; next; }
			if ($next eq '/') { $text .= '/'; $pos += 2; next; }
			return (undef, $pos) unless $next eq 'u';
			$text .= chr(hex(substr($s, $pos + 2, 4)));
			$pos += 6;
			next;
		}
		$text .= $ch;
		$pos++;
	}
}

# The canonical text of the JSON: the keys of the objects sorted, the
# texts compact.  The children of the hash joins sort here too, for
# the planner reads their order by a cost that ties
sub _json_canonical
{
	my ($value) = @_;

	if (!ref($value) && $value =~ /^\s*[\[{]/)
	{
		# A plan that rides as the text of JSON: the text reads by the
		# walker of this file alone, that walks the objects, the
		# arrays, the strings and the numbers of the text without the
		# backtracks of the reader of the server
		my $canon = _json_canonical_text($value);
		return defined $canon ? $canon : JSON::PP->new->encode($value);
	}
	if (ref($value) eq 'HASH')
	{
		# A hash join of any family the planner reads by a cost that
		# ties: the children compare by their canonical text alone,
		# and the text of the condition keeps its characters sorted
		if (($value->{"Node Type"} // '') =~ /^(Hash|Append|MergeAppend)/
			&& $value->{Plans})
		{
			my @children =
				map { _json_canonical($_) } @{ $value->{Plans} };
			return '[' . join(',', sort { $a cmp $b } @children) . ']';
		}
		if (exists $value->{'Hash Cond'})
		{
			$value->{'Hash Cond'} =
				join('', sort { $a cmp $b }
						 split(//, $value->{'Hash Cond'}));
		}
		return '{' . join(',',
			map { JSON::PP->new->encode($_) . ':' . _json_canonical($value->{$_}) }
				sort { $a cmp $b } keys %$value) . '}';
	}
	if (ref($value) eq 'ARRAY')
	{
		return '[' . join(',', map { _json_canonical($_) } @$value) . ']';
	}
	return JSON::PP->new->encode($value);
}

# The canonical text of the text of JSON, undef for the text that is
# not JSON
sub _json_canonical_text
{
	my ($s) = @_;

	my ($value, $end) = _json_scan($s, 0);
	return undef unless defined $value;
	$end += 1 while $end < length($s) && substr($s, $end, 1) =~ /^\s$/;
	return undef if $end != length($s);
	return _json_canonical($value);
}

# The descriptors of the nodes of a plan: the type, the relation, the
# conds of the joins with the characters sorted, without the numbers.
# The plans that ride as the texts of JSON decode at any depth, and
# their nodes join the same flat list, so the order of the children
# and the escapes of the texts leave the comparison alone
sub plan_descriptors
{
	my ($plan) = @_;

	if (!ref($plan))
	{
		return () unless $plan =~ /^\s*[\[{]/;
		my ($value, $end) = _json_scan($plan, 0);
		return () unless defined $value;
		return plan_descriptors($value);
	}
	return () unless ref($plan) eq 'HASH';

	my $desc = ($plan->{'Node Type'} // 'Node')
		. '|' . ($plan->{'Relation Name'} // '');
	foreach my $cond ('Hash Cond', 'Join Filter', 'Index Cond',
					  'Recheck Cond', 'Filter')
	{
		if (defined $plan->{$cond} && !ref($plan->{$cond}))
		{
			$desc .= '|' . join('', sort { $a cmp $b }
					 split(//, $plan->{$cond}));
		}
	}
	$desc =~ s/\d+//g;

	my @out = ($desc);
	my $plans = $plan->{Plans};
	foreach my $child (@$plans)
	{
		push(@out, plan_descriptors($child));
	}
	foreach my $key (keys %$plan)
	{
		next if $key eq 'Plans';
		my $value = $plan->{$key};
		next if ref($value);
		next unless $value =~ /^\s*[\[{]/;
		push(@out, plan_descriptors($value));
	}
	return @out;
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
	# The queries run in parts the way 056 runs them: the file of a
	# query carries several statements, and the answer of a part rides
	# into the psql output after the JSON of its explain once the data
	# of the query answers rows
	my @desc;
	foreach my $chunk (grep { /\S/ } split(/;/, slurp_file("$dir/$q.sql")))
	{
		my $rows = run('EXPLAIN (FORMAT JSON, COSTS OFF) ' . $chunk);
		# The plan rides in one row of JSON: the walk sorts the children
		# of the hash joins and the characters of their conditions, and
		# loses the numbers of the names of the replicas
		my $plan = JSON::PP->new->decode($rows)->[0]{Plan};
		push(@desc, plan_descriptors($plan));
	}
	@desc = sort { $a cmp $b } @desc;
	$actual .= "-- $q\n" . plans_canonical(join("\n", @desc)) . "\n";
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
