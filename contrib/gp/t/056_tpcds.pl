# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# Differential TPC-DS-shaped correctness and plan regression.  The query
# texts come from the TPC-DS kit, rendered for PostgreSQL with the
# parameters of the kit substituted.  The deterministic data set is
# deliberately small: this is not a dsdgen or performance run.

use strict;
use warnings FATAL => 'all';
use File::Basename;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(same_answers start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run
{
	return $coordinator->safe_psql('postgres',
		'SET search_path = tpcds; SET statement_timeout = 120000; ' . shift);
}

my @tables = qw(store_sales store_returns catalog_sales catalog_returns
				inventory web_sales web_returns
				customer customer_address customer_demographics
				household_demographics income_band
				item store date_dim promotion call_center catalog_page
				reason ship_mode time_dim warehouse web_page web_site);
sub local_sql
{
	my ($sql) = @_;

	# mask string literals so a table name inside a literal (q05 builds
	# ids as 'catalog_page' || cp_catalog_page_id) is not renamed
	my @lit;
	$sql =~ s/'(?:[^']|'')*'/push(@lit, $&); sprintf("\x00%d\x00", $#lit)/ge;
	foreach my $table (sort { length($b) <=> length($a) } @tables)
	{
		$sql =~ s/\b$table\b/local_$table/gi;
	}
	$sql =~ s/\x00(\d+)\x00/$lit[$1]/g;
	return $sql;
}

my $tpcds_dir = dirname(__FILE__) . '/tpcds';
run(slurp_file("$tpcds_dir/setup.sql"));

my %slice = map { $_ => 1 }
  qw(query01 query04 query08 query09 query11 query15 query19 query24 query25 query29
     query30 query31 query32 query34 query40 query45 query48 query50 query53 query55
     query58 query59 query62 query65 query71 query72 query73 query74 query76 query78 query79 query81 query83 query84 query21
     query31 query61 query88 query28 query77
     query87 query89 query90 query91 query92 query93 query96 query97 query99
     query23 query33 query56 query60 query64 query80 query07 query26 query13 query85
     query05 query17 query39 query49 query22 query44 query14
     query37 query82 query75 query38 query12 query20 query98
     query18 query27 query36 query70 query86 query63
     query47 query51 query57);

# query14 orders its answer by a sort key with ties; the distributed and
# the local plan break the ties differently, so compare the sorted rows.
my %sort_answer = (query14 => 1);

foreach my $number (1 .. 99)
{
	my $name = sprintf("query%02d", $number);
	my $sql = slurp_file("$tpcds_dir/$name.sql");
	# query14, query23, query24 and query39 run in two parts; explain each
	# of its statements
	# A slice must keep a statement the deparse survives: the columns of a
	# slice name themselves by their place, and a var the deparse resolves
	# by a table of another level fails the verbose explain (query09 named
	# a column of store_sales a column of reason).  The verbose explain
	# walks the columns of every node, so each statement of each query
	# deparses here or the test fails
	my $plan = join('', map { run('EXPLAIN (VERBOSE, COSTS OFF) ' . $_) }
		grep { /\S/ } split(/;/, $sql));

	if ($slice{$name})
	{
		like($plan, qr/GpSlice/, "$name uses a distributed slice");
	}
	else
	{
		unlike($plan, qr/GpSlice/, "$name keeps the coordinator fallback");
	}
	if ($sort_answer{$name})
	{
		my $settings =
		  'SET search_path = tpcds; SET statement_timeout = 120000; ';
		my $distributed = join("\n",
			sort split(/\n/, $coordinator->safe_psql('postgres', $settings . $sql)));
		my $expected = join("\n",
			sort split(/\n/, $coordinator->safe_psql('postgres', $settings . local_sql($sql))));
		is($distributed, $expected,
			"$name returns the same answer as on local tables");
	}
	else
	{
		same_answers($coordinator, \@segments, $sql, local_sql($sql),
			"$name returns the same answer as on local tables",
			'SET search_path = tpcds; SET statement_timeout = 120000; ');
	}
}

$_->stop foreach (@segments, $coordinator);

done_testing();
