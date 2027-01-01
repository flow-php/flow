<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Worker;

use Flow\ETL\Runtime\Exchange\SodiumCipher;
use Flow\ETL\Runtime\Worker\WorkerCommandLine;
use Flow\ETL\Runtime\Worker\WorkerIni;
use Flow\ETL\Tests\Context\ReaderRoundTrip;
use Flow\Filesystem\Path;
use PHPUnit\Framework\TestCase;

use function array_filter;
use function array_slice;
use function date_default_timezone_get;
use function dirname;
use function extension_loaded;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function implode;
use function sort;
use function str_contains;

final class WorkerCommandLineTest extends TestCase
{
    public Path $root;

    protected function setUp(): void
    {
        $this->root = ReaderRoundTrip::scratch('worker-command-line');
        native_local_filesystem()
            ->writeTo($this->root->suffix('/loaded.ini'))
            ->append("extension=/a/sodium.so\nzend_extension=/o/opcache.so\n")
            ->close();
        native_local_filesystem()
            ->writeTo($this->root->suffix('/scanned.ini'))
            ->append("extension = \"/b/flow_php.so\"\n;extension=/c/arrow.so\n")
            ->close();
    }

    protected function tearDown(): void
    {
        native_local_filesystem()->rm($this->root);
    }

    public function test_the_cli_sapi_runs_the_worker_script_with_its_binary(): void
    {
        $command = WorkerCommandLine::locate('cli', '/usr/bin/php');

        static::assertNotNull($command);
        static::assertSame(['/usr/bin/php'], $command->php);
        static::assertSame(dirname(__DIR__, 7) . '/bin/worker.php', $command->script);
    }

    public function test_phpdbg_runs_quietly(): void
    {
        static::assertSame(['/usr/bin/phpdbg', '-qrr'], WorkerCommandLine::locate('phpdbg', '/usr/bin/phpdbg')?->php);
    }

    public function test_another_sapi_or_an_empty_binary_has_no_command_line(): void
    {
        static::assertNull(WorkerCommandLine::locate('fpm-fcgi', '/usr/bin/php'));
        static::assertNull(WorkerCommandLine::locate('cli', ''));
    }

    public function test_locate_takes_the_given_inis_settings_and_extensions(): void
    {
        $command = WorkerCommandLine::locate('cli', '/usr/bin/php', ['/etc/php.ini'], ['precision' => '17'], ['zip']);

        static::assertNotNull($command);
        static::assertSame(['/etc/php.ini'], $command->inis);
        static::assertSame(['precision' => '17'], $command->settings);
        static::assertSame(['zip'], $command->extensions);
    }

    public function test_argv_carries_the_address_the_task_cap_the_memory_share_and_the_resolved_settings_and_nothing_else(): void
    {
        $argv = new WorkerCommandLine(['/usr/bin/php'], '/w.php')->argv(
            'file:///tmp/flow-run-0123456789abcdef',
            7,
            8,
            WorkerIni::resolve([], [], [], '256M'),
            ['sodium'],
        );

        static::assertSame(
            [
                '/usr/bin/php',
                '-n',
                '-d',
                'memory_limit="256M"',
                '-d',
                'date.timezone="' . date_default_timezone_get() . '"',
                '-d',
                'display_errors="stderr"',
                '-d',
                'html_errors="0"',
                '/w.php',
                'file:///tmp/flow-run-0123456789abcdef',
                '7',
                '8',
            ],
            $argv,
        );
    }

    public function test_argv_names_the_required_extensions_that_have_an_ini_line_in_the_ini_order(): void
    {
        $ini = WorkerIni::resolve(
            [$this->root->suffix('/loaded.ini')->path(), $this->root->suffix('/scanned.ini')->path()],
            [],
            [],
            '512M',
        );

        static::assertSame(
            ['/usr/bin/php', '-n', '-d', 'extension=/a/sodium.so', '-d', 'extension=/b/flow_php.so', '-d'],
            array_slice(
                new WorkerCommandLine(['/usr/bin/php'], '/w.php')->argv(
                    '/tmp/x',
                    7,
                    1,
                    $ini,
                    ['arrow', 'flow_php', 'sodium'],
                ),
                0,
                7,
            ),
        );
    }

    public function test_required_is_sodium_the_inherited_extensions_loaded_here_the_users_and_the_declared_set_sorted(): void
    {
        $expected = [
            'sodium',
            'zip',
            'zlib',
            ...array_filter(['arrow', 'flow_php', 'iconv', 'mbstring'], extension_loaded(...)),
        ];
        sort($expected);

        static::assertSame(
            $expected,
            new WorkerCommandLine(['/usr/bin/php'], '/w.php', extensions: ['zip'])->required([
                'zlib',
                'sodium',
                'zlib',
            ]),
        );
    }

    public function test_required_keeps_sodium_when_it_is_loaded_here_and_every_user_and_declared_extension(): void
    {
        $expected = [
            'bz2',
            'gd',
            'zip',
            'zlib',
            ...array_filter(['arrow', 'flow_php', 'iconv', 'mbstring', 'sodium'], extension_loaded(...)),
        ];
        sort($expected);

        static::assertSame(
            $expected,
            new WorkerCommandLine(['/usr/bin/php'], '/w.php', extensions: ['zip', 'bz2'])->required(['zlib', 'gd']),
        );
    }

    public function test_argv_starts_with_every_part_of_the_php_command(): void
    {
        static::assertSame(
            ['/usr/bin/phpdbg', '-qrr', '-n'],
            array_slice(
                new WorkerCommandLine(['/usr/bin/phpdbg', '-qrr'], '/w.php')->argv(
                    '/tmp/x',
                    7,
                    1,
                    WorkerIni::resolve([], [], [], '256M'),
                    ['sodium'],
                ),
                0,
                3,
            ),
        );
    }

    public function test_the_environment_carries_the_key(): void
    {
        $cipher = SodiumCipher::generate();
        $environment = new WorkerCommandLine(['/usr/bin/php'], '/w.php')->environment(
            ['PATH' => '/bin'],
            $cipher,
            ['flow_php', 'sodium'],
        );

        static::assertSame(
            [
                'PATH' => '/bin',
                'FLOW_EXCHANGE_KEY' => $cipher->environmentValue(),
                'FLOW_WORKER_EXTENSIONS' => implode(',', ['flow_php', 'sodium']),
            ],
            $environment,
        );
        static::assertSame(
            [],
            array_filter(
                new WorkerCommandLine(['/usr/bin/php'], '/w.php')->argv(
                    'file:///tmp/flow-run-0123456789abcdef',
                    1,
                    1,
                    WorkerIni::resolve([], [], [], '-1'),
                    ['sodium'],
                ),
                static fn(string $arg): bool => str_contains($arg, $cipher->environmentValue()),
            ),
        );
    }
}
