<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Worker;

use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Runtime\Worker\WorkerIni;
use Flow\ETL\Tests\Context\ReaderRoundTrip;
use Flow\Filesystem\Path;
use PHPUnit\Framework\TestCase;

use function array_keys;
use function date_default_timezone_get;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function proc_close;
use function proc_open;
use function stream_get_contents;

use const E_ALL;
use const E_DEPRECATED;
use const PHP_BINARY;

final class WorkerIniTest extends TestCase
{
    public Path $root;

    protected function setUp(): void
    {
        $this->root = ReaderRoundTrip::scratch('worker-ini');
        native_local_filesystem()
            ->writeTo($this->root->suffix('/loaded.ini'))
            ->append(
                "[PHP]\nmemory_limit = 1G ; the parent's\npost_max_size = 200M\nerror_log = 'php.log'\n"
                . "extension=/a/sodium.so\nzend_extension=/o/opcache.so\narr[] = 1\n",
            )
            ->close();
        native_local_filesystem()
            ->writeTo($this->root->suffix('/scanned.ini'))
            ->append(
                "[Date]\ndate.timezone = \"Pacific/Auckland\"\nextension = \"/b/flow_php.so\"\n;extension=/c/arrow.so\n",
            )
            ->close();
        native_local_filesystem()
            ->writeTo($this->root->suffix('/override.ini'))
            ->append("extension=/z/sodium.so\n")
            ->close();
    }

    protected function tearDown(): void
    {
        native_local_filesystem()->rm($this->root);
    }

    public function test_the_ini_files_settings_reach_the_worker_sections_comments_and_quotes_stripped(): void
    {
        $settings = WorkerIni::resolve([$this->root->suffix('/loaded.ini')->path()], [], [], '512M')->settings();

        static::assertSame('200M', $settings['post_max_size']);
        static::assertSame('php.log', $settings['error_log']);
        static::assertArrayNotHasKey('arr', $settings);
        static::assertArrayNotHasKey('extension', $settings);
        static::assertArrayNotHasKey('zend_extension', $settings);
    }

    public function test_later_layers_win_and_move_to_their_place(): void
    {
        $settings = WorkerIni::resolve(
            [$this->root->suffix('/loaded.ini')->path(), $this->root->suffix('/scanned.ini')->path()],
            ['default_socket_timeout' => '300', 'post_max_size' => '1G'],
            ['default_socket_timeout' => '5'],
            '512M',
        )->settings();

        static::assertSame(
            [
                'error_log',
                'memory_limit',
                'date.timezone',
                'display_errors',
                'html_errors',
                'post_max_size',
                'default_socket_timeout',
            ],
            array_keys($settings),
        );
        static::assertSame('512M', $settings['memory_limit']);
        static::assertSame(date_default_timezone_get(), $settings['date.timezone']);
        static::assertSame('1G', $settings['post_max_size']);
        static::assertSame('5', $settings['default_socket_timeout']);
    }

    public function test_arguments_are_one_d_pair_per_setting(): void
    {
        static::assertSame(
            [
                '-d',
                'memory_limit="256M"',
                '-d',
                'date.timezone="' . date_default_timezone_get() . '"',
                '-d',
                'display_errors="stderr"',
                '-d',
                'html_errors="0"',
                '-d',
                'precision="17"',
            ],
            WorkerIni::resolve([], ['precision' => '17'], [], '256M')->arguments(),
        );
    }

    public function test_a_value_reaches_the_worker_as_the_parent_reads_it(): void
    {
        native_local_filesystem()
            ->writeTo($this->root->suffix('/special.ini'))
            ->append(
                'error_prepend_string = "a;b"'
                . "\n"
                . 'error_append_string = "x = \"y\" \\\\ \$z"'
                . "\n"
                . 'error_reporting = E_ALL & ~E_DEPRECATED'
                . "\n",
            )
            ->close();
        $special = $this->root->suffix('/special.ini')->path();
        /** @var array<int, resource> $pipes */
        $pipes = [];
        $process = proc_open(
            [
                PHP_BINARY,
                '-n',
                ...WorkerIni::resolve([$special], [], [], '128M')->arguments(),
                '-r',
                'echo json_encode([ini_get("error_prepend_string"), ini_get("error_append_string"), ini_get("error_reporting")]);',
            ],
            [1 => ['pipe', 'w'], 2 => ['pipe', 'w']],
            $pipes,
        );
        static::assertNotFalse($process);
        $worker = (string) stream_get_contents($pipes[1]);
        $errors = (string) stream_get_contents($pipes[2]);
        proc_close($process);

        static::assertSame('', $errors);
        static::assertSame(Json::encode(['a;b', 'x = "y" \\ $z', (string) (E_ALL & ~E_DEPRECATED)]), $worker);
    }

    public function test_the_settings_the_cli_sapi_hardcodes_stay_out_of_the_worker(): void
    {
        native_local_filesystem()
            ->writeTo($this->root->suffix('/production.ini'))
            ->append(
                "register_argc_argv = Off\nmax_execution_time = 30\nmax_input_time = 60\noutput_buffering = 4096\n"
                . "implicit_flush = Off\nhtml_errors = On\nprecision = 14\n",
            )
            ->close();

        static::assertSame(
            ['precision', 'memory_limit', 'date.timezone', 'display_errors', 'html_errors'],
            array_keys(
                WorkerIni::resolve([$this->root->suffix('/production.ini')->path()], [], [], '128M')->settings(),
            ),
        );
    }

    public function test_a_worker_keeps_argv_under_a_production_ini(): void
    {
        native_local_filesystem()
            ->writeTo($this->root->suffix('/production.ini'))
            ->append("register_argc_argv = Off\nmax_execution_time = 30\n")
            ->close();
        /** @var array<int, resource> $pipes */
        $pipes = [];
        $process = proc_open(
            [
                PHP_BINARY,
                '-n',
                ...WorkerIni::resolve([$this->root->suffix('/production.ini')->path()], [], [], '128M')->arguments(),
                '-r',
                'echo json_encode([$argv ?? null, ini_get("max_execution_time")]);',
                'address',
            ],
            [1 => ['pipe', 'w'], 2 => ['pipe', 'w']],
            $pipes,
        );
        static::assertNotFalse($process);
        $worker = (string) stream_get_contents($pipes[1]);
        $errors = (string) stream_get_contents($pipes[2]);
        proc_close($process);

        static::assertSame('', $errors);
        static::assertSame(Json::encode([['Standard input code', 'address'], '0']), $worker);
    }

    public function test_extension_lines_last_file_wins(): void
    {
        static::assertSame(
            [
                'sodium' => 'extension=/z/sodium.so',
                'opcache' => 'zend_extension=/o/opcache.so',
                'flow_php' => 'extension=/b/flow_php.so',
            ],
            WorkerIni::resolve(
                [
                    $this->root->suffix('/loaded.ini')->path(),
                    $this->root->suffix('/scanned.ini')->path(),
                    $this->root->suffix('/override.ini')->path(),
                    $this->root->suffix('/missing.ini')->path(),
                ],
                [],
                [],
                '-1',
            )->extensionLines(),
        );
    }

    public function test_a_missing_file_is_skipped_and_an_extension_name_is_case_insensitive(): void
    {
        native_local_filesystem()
            ->writeTo($this->root->suffix('/upper.ini'))
            ->append("extension=/u/SODIUM.so\n")
            ->close();

        static::assertSame(
            ['sodium' => 'extension=/u/SODIUM.so', 'opcache' => 'zend_extension=/o/opcache.so'],
            WorkerIni::resolve(
                [
                    $this->root->suffix('/missing.ini')->path(),
                    $this->root->suffix('/loaded.ini')->path(),
                    $this->root->suffix('/upper.ini')->path(),
                ],
                [],
                [],
                '-1',
            )->extensionLines(),
        );
    }
}
