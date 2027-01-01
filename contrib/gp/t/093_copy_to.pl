# Copyright (c) 2026, Georgy Shelkovy
# Licensed under the PostgreSQL License, see LICENSE

# COPY of a distributed table to a file or to the client reads its rows from
# the segments.  A COPY of a table alone reads the copy of the table that
# stands on the coordinator, and that copy is empty: pg_dump copies every
# table this way, and a dump of the table had no row

use strict;
use warnings FATAL => 'all';
use File::Temp qw(tempdir);
use IPC::Run;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use GpTest qw(start_cluster);

my ($coordinator, @segments) = start_cluster();

sub run { return $coordinator->safe_psql('postgres', shift); }

# The output a COPY to the client answers, with the error of it
sub copy_out
{
	my ($stdout, $stderr) = ('', '');

	$coordinator->psql('postgres', shift, stdout => \$stdout,
		stderr => \$stderr);
	return ($stdout, $stderr);
}

# The rows of the output, without its empty lines
sub rows_out
{
	my @out = copy_out(shift);

	return grep { length } split(/\R/, $out[0]);
}

my $rows = 300;
run('CREATE TABLE t (a int, b text)');
run("SELECT gp.distribute('t', ARRAY['a'])");
run("INSERT INTO t SELECT g, 't' || g FROM generate_series(1, $rows) g");
run('CREATE TABLE ref (a int, b text)');
run("SELECT gp.distribute('ref', NULL)");
run("INSERT INTO ref SELECT g, 'r' || g FROM generate_series(1, 30) g");
run('CREATE TABLE own (a int)');
run("INSERT INTO own SELECT g FROM generate_series(1, 20) g");

# A COPY of the table answers the rows of the segments, in the columns of
# the table, and in the order the COPY names
my @copy = sort { $a <=> $b } rows_out('COPY t (a) TO STDOUT');
is(scalar @copy, $rows, 'a COPY of a distributed table answers every row');
is_deeply(\@copy, [1 .. $rows], 'and they are the keys of the table');
@copy = rows_out('COPY t (b, a) TO STDOUT');
is(scalar @copy, $rows, 'a COPY of some columns answers every row');
like($copy[0], qr/^[^\t]+\t\d+$/, 'in the order the COPY names');
is_deeply([sort { $a <=> $b } rows_out('COPY t (a) TO STDOUT (FORMAT csv)')],
	[1 .. $rows], 'a COPY names its format as before');

# A COPY to a file of the server
my $dir = tempdir('copy_to_XXXXXX', TMPDIR => 1, CLEANUP => 1);
my $file = "$dir/t.txt";
run("COPY t TO '$file'");
open my $fh, '<', $file or die "cannot open $file: $!";
is(scalar(grep { length } <$fh>), $rows, 'a COPY to a file of the server writes every row');
close $fh;

# A replicated table and a table of the coordinator answer as before
is(scalar(rows_out('COPY ref TO STDOUT')), 30, 'a COPY of a replicated table answers the rows of its copy');
is(scalar(rows_out('COPY own TO STDOUT')), 20, 'and a COPY of a table of the coordinator its rows');

# A transaction reads its own rows through a COPY
my $session = $coordinator->background_psql('postgres', on_error_stop => 1);
$session->query_until(qr/WROTE/, "\\echo start\nBEGIN;\nINSERT INTO t VALUES (9000, 'own');\n\\echo WROTE\n");
is(scalar(grep { length } split /\R/, $session->query("COPY t TO STDOUT")), $rows + 1,
	'a COPY in a transaction that wrote reads the rows of its write');
$session->query('ROLLBACK');
$session->quit;

# The rows come through a SELECT: the privilege is the one of a SELECT
$coordinator->safe_psql('postgres', 'CREATE ROLE alice');
like((copy_out('SET ROLE alice; COPY t TO STDOUT'))[1],
	qr/ERROR:  permission denied for table t/,
	'a COPY of a distributed table needs the privilege of a SELECT');

# pg_dump copies a distributed table whole, and a restore into a database
# that distributes its tables brings every row back
my $pg_dump = $coordinator->installed_command('pg_dump');
my $psql = $coordinator->installed_command('psql');
my $dump;
IPC::Run::run([$pg_dump, '--dbname=' . $coordinator->connstr('postgres'), '--table=t'],
	'>', \$dump) or die 'pg_dump failed';
like($dump, qr/^COPY public\.t \(a, b\) FROM stdin;$/m, 'pg_dump copies the table through COPY');
is(scalar(grep { /^\d+\tt\d+$/ } split(/\R/, $dump)), $rows,
	'and the dump has every row of the table');

$coordinator->safe_psql('postgres', 'CREATE DATABASE back');
$coordinator->safe_psql('back', 'CREATE EXTENSION gp; CREATE EXTENSION gp_main; '
	. "ALTER DATABASE back SET gp.default_distribution = 'first_column'");
my $restore = "$dir/dump.sql";
open $fh, '>', $restore or die "cannot open $restore: $!";
print $fh $dump;
close $fh;
my ($stdout, $stderr);
IPC::Run::run([$psql, '-X', '-q', '--single-transaction', '-v', 'ON_ERROR_STOP=1',
	 '--dbname=' . $coordinator->connstr('back'), '-f', $restore],
	'>', \$stdout, '2>', \$stderr) or die "the restore failed: $stderr";
is($coordinator->safe_psql('back', 'SELECT count(*) FROM t'), $rows,
	'a restore of the dump into a database that distributes its tables brings every row back');
is($coordinator->safe_psql('back', 'SELECT count(*) FROM gp.distribution_policy '
	. "WHERE relid = 't'::regclass"), 1, 'and the table is distributed there');

$_->stop foreach (@segments, $coordinator);

done_testing();
