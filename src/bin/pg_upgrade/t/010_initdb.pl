# Copyright (c) 2026, PostgreSQL Global Development Group

# Printed source settings must initialize a target that passes ordinary --check
# and upgrade, preserving source rows and configuration added by the caller.

use strict;
use warnings FATAL => 'all';

use Cwd qw(getcwd);
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Text::ParseWords qw(shellwords);

my $oldnode = PostgreSQL::Test::Cluster->new('print_old_node');
# A nondefault WAL size and disabled checksums must override initdb's defaults.
$oldnode->init(
	extra => [
		'--wal-segsize=2', '--no-data-checksums',
		'--encoding=UTF8', '--locale=C'
	]);
$oldnode->start;
$oldnode->safe_psql('postgres',
	'CREATE TABLE t (id int); INSERT INTO t VALUES (1), (2), (3)');
my $newnode = PostgreSQL::Test::Cluster->new('print_new_node');
my @print_command = (
	'pg_upgrade', '--print-initdb-options',
	'--old-datadir' => $oldnode->data_dir,
	'--old-bindir' => $oldnode->config_data('--bindir'),
	'--old-port' => $oldnode->port,
	'--socketdir' => $oldnode->host,);
my $cwd = getcwd();
chdir $oldnode->basedir;

# Printing must never claim the caller's ordinary upgrade output directory.
mkdir 'pg_upgrade_output.d' or die "mkdir pg_upgrade_output.d: $!";
append_to_file('pg_upgrade_output.d/.gitkeep', "caller-owned data\n");
my $globals_dump = 'pg_upgrade_dump_globals.sql';
append_to_file($globals_dump, 'caller-owned globals dump');

# A live source must remain running, with only reusable options on stdout.
my $start_time =
  $oldnode->safe_psql('postgres', 'SELECT pg_postmaster_start_time()');
my ($live_options, $stderr);
ok( run_log(
		[ @print_command, '--verbose' ],
		'>' => \$live_options,
		'2>' => \$stderr),
	'print settings from a live source');
ok( -f $globals_dump
	  && slurp_file($globals_dump) eq 'caller-owned globals dump',
	'printing preserves an existing globals dump');
like($live_options, qr/\A[^\r\n]+\r?\n\z/, 'stdout contains one line');
like($stderr, qr/Running in verbose mode/, 'diagnostics go to stderr');
ok(!-d $newnode->data_dir, 'printing does not create a target');
is($oldnode->safe_psql('postgres', 'SELECT pg_postmaster_start_time()'),
	$start_time, 'printing does not restart the source');
my @options = shellwords($live_options);
is_deeply(
	[ sort @options ],
	[
		sort qw(--wal-segsize=2 --no-data-checksums --encoding=UTF8
		  --locale-provider=libc --lc-collate=C --lc-ctype=C)
	],
	'output contains the source initialization settings');

# Inject a locale string to check shell quoting without requiring an OS locale.
SKIP:
{
	skip 'POSIX shell quoting test', 2 if $windows_os;
	my $locale = q{C's locale $libdir; $(echo ignored)};
	$oldnode->safe_psql('postgres',
			q{UPDATE pg_database SET datcollate = $locale$}
		  . $locale
		  . q{$locale$ WHERE datname = 'template0'});
	my $arguments;
	ok( run_log(
			[
				'sh',
				'-c',
				q{options=$("$@") || exit; eval "set -- $options"; printf '%s\0' "$@"},
				'sh',
				@print_command,
			],
			'>' => \$arguments),
		'reuse printed options in a shell');
	is_deeply(
		[ split /\0/, $arguments ],
		[ map { /^--lc-collate=/ ? "--lc-collate=$locale" : $_ } @options ],
		'shell reuse preserves argument boundaries and literal locale text');
	$oldnode->safe_psql('postgres',
		"UPDATE pg_database SET datcollate = 'C' WHERE datname = 'template0'"
	);
}

# Hold real online transitions at existing injection points, so the control
# file states cannot change while pg_upgrade inspects them.
subtest 'checksum transitions' => sub {
	plan skip_all => 'Injection points not supported by this build'
	  unless $ENV{enable_injection_points} eq 'yes';
	plan skip_all => 'Extension injection_points not installed'
	  unless $oldnode->check_extension('injection_points');
	my $check_dir = $oldnode->basedir . '/checksum_checks';
	mkdir $check_dir or die "mkdir $check_dir: $!";
	chdir $check_dir;
	$oldnode->safe_psql('postgres', 'CREATE EXTENSION injection_points');
	$oldnode->safe_psql('postgres',
		"SELECT injection_points_attach('datachecksums-enable-checksums-delay', 'wait'); "
		  . 'SELECT pg_enable_data_checksums();');
	$oldnode->wait_for_event('datachecksums launcher',
		'datachecksums-enable-checksums-delay');
	command_checks_all(
		\@print_command,
		1,
		[qr/\A\z/],
		[
			qr/data checksums are being enabled.*Retry after the operation completes/s
		],
		'printing rejects checksum activation');
	$oldnode->safe_psql('postgres',
		"SELECT injection_points_detach('datachecksums-enable-checksums-delay'); "
		  . "SELECT injection_points_wakeup('datachecksums-enable-checksums-delay');"
	);
	$oldnode->poll_query_until('postgres',
			"SELECT current_setting('data_checksums') = 'on' "
		  . "AND NOT EXISTS (SELECT FROM pg_stat_activity "
		  . "WHERE backend_type = 'datachecksums launcher')")
	  or die 'timed out waiting for checksum activation';
	my $options_on;
	ok(run_log(\@print_command, '>' => \$options_on, '2>' => \$stderr),
		'print settings with checksums enabled');
	like($options_on, qr/ --data-checksums /,
		'print enabled checksum option');

	$oldnode->safe_psql('postgres',
		"SELECT injection_points_attach('create-checkpoint-initial', 'wait'); "
		  . 'SELECT pg_disable_data_checksums();');
	$oldnode->wait_for_event('checkpointer', 'create-checkpoint-initial');
	$oldnode->poll_query_until('postgres',
		"SELECT current_setting('data_checksums') = 'inprogress-off'")
	  or die 'timed out waiting for checksum deactivation';
	command_checks_all(
		\@print_command,
		1,
		[qr/\A\z/],
		[
			qr/data checksums are being disabled.*Retry after the operation completes/s
		],
		'printing rejects checksum deactivation');
	$oldnode->safe_psql('postgres',
			"SELECT injection_points_detach('create-checkpoint-initial'); "
		  . "SELECT injection_points_wakeup('create-checkpoint-initial');");
	$oldnode->poll_query_until('postgres',
			"SELECT current_setting('data_checksums') = 'off' "
		  . "AND NOT EXISTS (SELECT FROM pg_stat_activity "
		  . "WHERE backend_type = 'datachecksums launcher')")
	  or die 'timed out waiting for checksum deactivation';
	$oldnode->safe_psql('postgres', 'DROP EXTENSION injection_points');
	chdir $oldnode->basedir;
};

# A stopped source must produce the same settings and be stopped again.
$oldnode->stop;
my $stopped_options;
ok(run_log(\@print_command, '>' => \$stopped_options, '2>' => \$stderr),
	'print settings from a stopped source');
is($stopped_options, $live_options, 'live and stopped settings agree');
ok(!-f $oldnode->data_dir . '/postmaster.pid', 'temporary source is stopped');
is( slurp_file('pg_upgrade_output.d/.gitkeep'),
	"caller-owned data\n",
	'printing preserves caller-owned hidden files');
is_deeply([ glob 'pg_upgrade_print-*' ],
	[], 'successful printing removes its private workspace');

# Retention reports the private location on stderr and preserves actual logs.
my $retained_options;
ok( run_log(
		[ @print_command, '--retain' ],
		'>' => \$retained_options,
		'2>' => \$stderr),
	'print settings with retained logs');
is($retained_options, $live_options, 'retention preserves the option output');
my ($retained_dir) = $stderr =~ /Output files are in "([^"\r\n]+)"/;
ok( defined($retained_dir) && -f "$retained_dir/log/pg_upgrade_internal.log",
	'stderr identifies retained diagnostic logs');

# Another server may already occupy the default port in the working directory.
# A stopped independent source must get its own temporary socket instead.
subtest 'private default socket' => sub {
	plan skip_all => 'Unix-domain socket test' if $windows_os;
	my $source = PostgreSQL::Test::Cluster->new('socket_source');
	$source->init(extra => ['--wal-segsize=4']);
	$oldnode->start;
	my $blocker_start =
	  $oldnode->safe_psql('postgres', 'SELECT pg_postmaster_start_time()');
	chdir $oldnode->host;
	my ($printed, $diagnostics);
	{
		local $ENV{PGSOCKETDIR};
		delete $ENV{PGSOCKETDIR};
		ok( run_log(
				[
					'pg_upgrade', '--print-initdb-options',
					'--old-datadir' => $source->data_dir,
					'--old-bindir' => $source->config_data('--bindir'),
					'--old-port' => $oldnode->port
				],
				'>' => \$printed,
				'2>' => \$diagnostics),
			'print a stopped source beside an occupied default socket'
		) or diag($diagnostics);
	}
	like(
		$printed,
		qr/\A--wal-segsize=4 /,
		'private socket connects to the requested source');
	ok(!-f $source->data_dir . '/postmaster.pid',
		'temporary source is stopped');
	is( $oldnode->safe_psql('postgres', 'SELECT pg_postmaster_start_time()'),
		$blocker_start,
		'the existing server remains running');
	my ($workspace) = $diagnostics =~ /Output files are in "([^"\r\n]+)"/;
	ok( defined($workspace) && !-e $workspace,
		'private default socket workspace is removed');
	$oldnode->stop;
	chdir $oldnode->basedir;
};

# Failed discovery must leave stdout empty and stop its temporary source too.
command_checks_all(
	[ @print_command, '--username' => 'missing_print_options_role' ],
	1,
	[qr/\A\z/],
	[qr/role .*missing_print_options_role.* does not exist/],
	'failed discovery does not print options');
ok( !-f $oldnode->data_dir . '/postmaster.pid',
	'failed discovery stops its temporary source');
my @failed_dirs = grep { "./$_" ne $retained_dir } glob 'pg_upgrade_print-*';
ok(@failed_dirs == 1 && -f "$failed_dirs[0]/log/pg_upgrade_internal.log",
	'failed discovery retains its private diagnostic logs');
ok(-f "$retained_dir/log/pg_upgrade_internal.log",
	'an independent printer preserves previously retained logs');

command_checks_all(
	[ 'pg_upgrade', '--print-initdb-options', '--check' ],
	1,
	[qr/\A\z/],
	[qr/options --print-initdb-options and --check cannot be used together/],
	'printing rejects --check');

# The caller can initialize and configure the target before a normal upgrade.
$newnode->init(extra => \@options);
$newnode->append_conf('postgresql.conf',
	'custom.before_upgrade = configured');
my @upgrade_command = (
	'pg_upgrade', '--no-sync',
	'--old-datadir' => $oldnode->data_dir,
	'--new-datadir' => $newnode->data_dir,
	'--old-bindir' => $oldnode->config_data('--bindir'),
	'--old-port' => $oldnode->port,
	'--new-port' => $newnode->port,
	'--socketdir' => $newnode->host,);
command_ok([ @upgrade_command, '--check' ], 'check the initialized target');
command_ok(\@upgrade_command, 'upgrade the initialized target');
$newnode->start;
is( $newnode->safe_psql(
		'postgres', 'SELECT array_agg(id ORDER BY id) FROM t'),
	'{1,2,3}',
	'upgrade preserves source rows');
is($newnode->safe_psql('postgres', 'SHOW custom.before_upgrade'),
	'configured', 'upgrade preserves caller configuration');
$newnode->stop;

# initdb consumes rule bytes in the database encoding, even when the printing
# connection requests a different client encoding.
subtest 'custom ICU rules' => sub {
	plan skip_all => 'ICU not supported by this build'
	  unless $ENV{with_icu} eq 'yes';
	for my $encoding ('UTF8', 'LATIN1')
	{
		my $rules = "&a < "
		  . ($encoding eq 'UTF8' ? "\xc3\xa4" : "\xe4")
		  . q{ < '$' < ';'};
		my $icu_old = PostgreSQL::Test::Cluster->new("icu_old_$encoding");
		$icu_old->init(
			extra => [
				'--locale=C', "--encoding=$encoding",
				'--locale-provider=icu', '--icu-locale=en',
				"--icu-rules=$rules"
			]);
		$icu_old->start;
		# Shared catalog strings belong to template0, even if template1's
		# encoding differs.  Recreate template1 without touching template0.
		my $other_encoding = $encoding eq 'UTF8' ? 'LATIN1' : 'UTF8';
		$icu_old->safe_psql('postgres',
			'ALTER DATABASE template1 IS_TEMPLATE false');
		$icu_old->safe_psql('postgres', 'DROP DATABASE template1');
		$icu_old->safe_psql('postgres',
			"CREATE DATABASE template1 TEMPLATE template0 ENCODING '$other_encoding' "
			  . "LOCALE_PROVIDER libc LOCALE 'C'");
		$icu_old->safe_psql('postgres',
			'ALTER DATABASE template1 IS_TEMPLATE true');
		my @icu_command = (
			'pg_upgrade', '--print-initdb-options',
			'--old-datadir' => $icu_old->data_dir,
			'--old-bindir' => $icu_old->config_data('--bindir'),
			'--old-port' => $icu_old->port,
			'--socketdir' => $icu_old->host);
		my $printed;
		{
			local $ENV{PGCLIENTENCODING} =
			  $encoding eq 'UTF8' ? 'LATIN1' : 'UTF8';
			ok( run_log(\@icu_command, '>' => \$printed, '2>' => \$stderr),
				"print $encoding ICU rules with a different client encoding"
			) or diag($stderr);
		}
	  SKIP:
		{
			skip 'POSIX shell quoting test', 2 if $windows_os;
			my @icu_options = shellwords($printed);
			is_deeply(
				[ grep { /^--icu-rules=/ } @icu_options ],
				["--icu-rules=$rules"],
				"preserve exact $encoding ICU rule bytes");
			my $icu_new = PostgreSQL::Test::Cluster->new("icu_new_$encoding");
			$icu_new->init(extra => \@icu_options);
			$icu_new->start;
			my $query = q{SELECT encode(convert_to(daticurules,
				pg_encoding_to_char(encoding)), 'hex') FROM pg_database
				WHERE datname = 'template0'};
			is( $icu_new->safe_psql('postgres', $query),
				$icu_old->safe_psql('postgres', $query),
				"initdb roundtrips $encoding ICU rules");
			$icu_new->stop;
		}

		for my $char (10, 13)
		{
			$icu_old->safe_psql('postgres',
				"UPDATE pg_database SET daticurules = '&a < b' || chr($char) "
				  . "WHERE datname = 'template0'");
			command_checks_all(
				\@icu_command,
				1,
				[qr/\A\z/],
				[
					qr/shell command argument contains a newline or carriage return/
				],
				"reject unrepresentable ICU rule character $char ($encoding)"
			);
		}
		$icu_old->stop;
	}
};
chdir $cwd;

done_testing();
