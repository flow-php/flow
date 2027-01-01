<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Integration;

use Flow\ETL\Foundation\StageName;
use Flow\ETL\Runtime\ErrorHandler\IgnoreError;
use Flow\ETL\Runtime\Exchange\DiskExchange;
use Flow\ETL\Runtime\Exchange\SodiumCipher;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Worker\ExchangeHeartbeat;
use Flow\ETL\Runtime\Worker\WorkerCommandLine;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Context\WorkerScript;
use Flow\ETL\Tests\Double\EchoTask;
use Flow\ETL\Tests\Double\NestedRunTask;
use Flow\ETL\Tests\Double\RecordingProgress;
use Flow\ETL\Tests\Double\ReportingTask;
use Flow\ETL\Tests\Double\WorkerRuntimeTask;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use Flow\ETL\Values\Column\PhpBackend;
use LogicException;
use PHPUnit\Framework\Attributes\TestWith;

use function array_filter;
use function array_map;
use function array_values;
use function current;
use function dirname;
use function Flow\Filesystem\DSL\path;
use function scandir;
use function substr;

final class WorkerScriptTest extends FlowIntegrationTestCase
{
    public function test_a_missing_key_exits_with_two(): void
    {
        [$status, $stderr] = WorkerScript::run(['file:///tmp/flow-run-0123456789abcdef', '1', '1'], []);

        static::assertSame(2, $status);
        static::assertStringContainsString('FLOW_EXCHANGE_KEY is not set', $stderr);
    }

    public function test_missing_arguments_exit_with_two(): void
    {
        [$status, $stderr] = WorkerScript::run([], [
            SodiumCipher::ENVIRONMENT => SodiumCipher::generate()->environmentValue(),
        ]);

        static::assertSame(2, $status);
        static::assertStringContainsString('usage: worker.php <exchange address> <max tasks> <memory share>', $stderr);
    }

    #[TestWith(['vendor/flow-php/etl/bin'])]
    #[TestWith(['vendor/flow-php/flow/src/core/etl/bin'])]
    #[TestWith(['bin'])]
    public function test_the_script_finds_the_autoloader_of_an_installed_package(string $scriptFolder): void
    {
        $script = $this->cacheDir->suffix('/' . $scriptFolder . '/worker.php');
        $this
            ->fs()
            ->writeTo($script)
            ->append($this->fs()->readFrom(path(dirname(__DIR__, 5) . '/bin/worker.php'))->content())
            ->close();
        $this->fs()->writeTo($this->cacheDir->suffix('/vendor/autoload.php'))->append('<?php')->close();

        [$status, $stderr] = WorkerScript::runAt($script->path(), [], []);

        static::assertSame(2, $status);
        static::assertStringContainsString('usage: worker.php <exchange address> <max tasks> <memory share>', $stderr);
    }

    public function test_the_script_stops_without_an_autoloader(): void
    {
        $script = $this->cacheDir->suffix('/bin/worker.php');
        $this
            ->fs()
            ->writeTo($script)
            ->append($this->fs()->readFrom(path(dirname(__DIR__, 5) . '/bin/worker.php'))->content())
            ->close();

        [$status, $stderr] = WorkerScript::runAt($script->path(), [], []);

        static::assertSame(2, $status);
        static::assertStringContainsString('composer autoloader not found', $stderr);
    }

    public function test_a_bad_address_exits_with_one_and_the_exception(): void
    {
        [$status, $stderr] = WorkerScript::run(['file:///nowhere/flow-run-0123456789abcdef', '1', '1'], [
            SodiumCipher::ENVIRONMENT => SodiumCipher::generate()->environmentValue(),
        ]);

        static::assertSame(1, $status);
        static::assertStringContainsString('Flow\ETL\Foundation\Exception\RuntimeException: Exchange is gone', $stderr);
    }

    public function test_a_valid_queue_is_drained_and_the_worker_exits_cleanly(): void
    {
        $cipher = SodiumCipher::generate();
        $exchange = DiskExchange::create($this->cacheDir, $cipher, Launchers::exchangeContext());
        $exchange->publish(Task::of(new EchoTask('a'), 0));
        $exchange->publish(Task::of(new EchoTask('b'), 1));
        $exchange->close();

        [$status, $stderr] = WorkerScript::run([$exchange->address(), '10', '1'], [
            SodiumCipher::ENVIRONMENT => $cipher->environmentValue(),
        ]);

        static::assertSame(0, $status, $stderr);
        static::assertSame('a', Result::fromEnvelope(0, (string) $exchange->result(0))->message['value']);
        static::assertSame('b', Result::fromEnvelope(1, (string) $exchange->result(1))->message['value']);
        static::assertSame(['.', '..', '0', '1'], scandir(substr($exchange->address(), 7) . '/running'));

        $exchange->destroy();
    }

    public function test_a_worker_reports_its_progress_through_the_exchange(): void
    {
        [$sort, $sortId] = StageEntries::startedRun()->opened(StageName::sort);
        $cipher = SodiumCipher::generate();
        $listening = new RecordingProgress();
        $listening->everySeconds = 1.0;
        $exchange = DiskExchange::create($this->cacheDir, $cipher, Launchers::exchangeContext($listening));
        $exchange->publish(Task::of(new ReportingTask(StageName::sort, 5, 0, $sort), 0));
        $exchange->close();

        [$status, $stderr] = WorkerScript::run([$exchange->address(), '10', '1'], [
            SodiumCipher::ENVIRONMENT => $cipher->environmentValue(),
        ]);
        $reports = $exchange->reports();
        $exchange->destroy();

        static::assertSame(0, $status, $stderr);
        static::assertCount(1, $reports);
        $report = ExchangeHeartbeat::decoded((string) current($reports));
        static::assertNotNull($report);
        static::assertSame(5, $report['rows']);
        static::assertSame(
            [[$sortId, StageName::sort, 5]],
            array_map(static fn(array $stage): array => [
                $stage['id'],
                $stage['name'],
                $stage['count'],
            ], $report['stages']),
        );
    }

    public function test_a_nested_run_in_a_worker_keeps_the_count_and_the_id_of_a_parent_stage(): void
    {
        [$sort, $sortId] = StageEntries::startedRun()->opened(StageName::sort);
        $cipher = SodiumCipher::generate();
        $exchange = DiskExchange::create($this->cacheDir, $cipher, Launchers::exchangeContext($sort));
        $exchange->publish(Task::of(new NestedRunTask($sort), 0));
        $exchange->close();

        [$status, $stderr] = WorkerScript::run([$exchange->address(), '10', '1'], [
            SodiumCipher::ENVIRONMENT => $cipher->environmentValue(),
        ]);
        $reports = $exchange->reports();
        $exchange->destroy();

        static::assertSame(0, $status, $stderr);
        $report = ExchangeHeartbeat::decoded((string) current($reports));
        static::assertNotNull($report);
        static::assertSame(
            [[StageName::sort, 10]],
            array_map(static fn(array $stage): array => [
                $stage['name'],
                $stage['count'],
            ], array_values(array_filter($report['stages'], static fn(array $stage): bool => $stage['id'] === $sortId))),
        );
    }

    public function test_the_worker_runs_its_tasks_on_the_backend_and_error_handler_of_the_exchange_context(): void
    {
        $cipher = SodiumCipher::generate();
        $exchange = DiskExchange::create(
            $this->cacheDir,
            $cipher,
            new WorkerContext(new PhpBackend(), new IgnoreError())->describe() ?? throw new LogicException(
                'The context describes',
            ),
        );
        $exchange->publish(Task::of(new WorkerRuntimeTask(), 0));
        $exchange->close();

        [$status, $stderr] = WorkerScript::run([$exchange->address(), '10', '1'], [
            SodiumCipher::ENVIRONMENT => $cipher->environmentValue(),
        ]);
        $message = Result::fromEnvelope(0, (string) $exchange->result(0))->message;
        $exchange->destroy();

        static::assertSame(0, $status, $stderr);
        static::assertSame(PhpBackend::class, $message['backend']);
        static::assertSame(IgnoreError::class, $message['error_handler']);
    }

    public function test_a_missing_extension_stops_the_worker_with_a_message(): void
    {
        [$status, $stderr] = WorkerScript::run(['file:///tmp/flow-run-0123456789abcdef', '1', '1'], [
            SodiumCipher::ENVIRONMENT => SodiumCipher::generate()->environmentValue(),
            WorkerCommandLine::EXTENSIONS => 'flow_php_missing_ext_probe',
        ]);

        static::assertSame(2, $status);
        static::assertStringContainsString(
            'extension flow_php_missing_ext_probe is required by this launch but not loaded in the worker',
            $stderr,
        );
    }
}
