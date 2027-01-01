<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Runtime\Config;
use Flow\ETL\Runtime\Heartbeat\Heartbeat;
use Flow\ETL\Runtime\Launcher\Capacity;
use Flow\ETL\Runtime\Launcher\LaunchCut;
use Flow\ETL\Runtime\Launcher\ProcessLauncher;
use Flow\ETL\Runtime\Launcher\WorkerReports;
use Flow\ETL\Runtime\Shuffle\Shuffle;
use Flow\ETL\Runtime\Worker\WorkerCommandLine;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Tests\Double\RecordingLauncher;
use Flow\ETL\Tests\Double\SteppingClock;
use Flow\ETL\Values\Rows;
use Flow\Filesystem\Path;
use Generator;
use LogicException;
use PHPUnit\Framework\Assert;
use Psr\Clock\ClockInterface;

use function array_filter;
use function array_map;
use function array_values;
use function escapeshellarg;
use function exec;
use function Flow\ETL\DSL\config_builder;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;
use function getmypid;
use function glob;

use const GLOB_ONLYDIR;

final class Launchers
{
    /**
     * @return array{class-string, list<class-string>, list<class-string>}
     */
    public static function shape(?Shuffle $shuffle): array
    {
        Assert::assertNotNull($shuffle, 'expected the launch to shuffle');

        return [
            $shuffle->routing::class,
            array_map(static fn(object $step): string => $step::class, $shuffle->map),
            array_map(static fn(object $step): string => $step::class, $shuffle->reduce),
        ];
    }

    /**
     * @param null|Generator<int, Rows, null|Signal, void> $rows
     *
     * @return Generator<int, Rows, null|Signal, void>
     */
    public static function launched(?Generator $rows): Generator
    {
        Assert::assertNotNull($rows, 'expected the read to launch, it left the source to the executor');

        return $rows;
    }

    public static function cut(RecordingLauncher $launcher, int $read): LaunchCut
    {
        return type_instance_of(LaunchCut::class)->assert(LaunchCut::of(
            $launcher->reads[$read][0],
            $launcher->reads[$read][3],
        ));
    }

    public static function exchangeContext(Progress $progress = new VoidProgress()): Description
    {
        return (
            WorkerContext::readOnly($progress)->describe() ?? throw new LogicException(
                'The read-only context describes',
            )
        );
    }

    public static function listenedConfig(Path $exchangeRoot, Heartbeat $heartbeat): Config
    {
        return config_builder()
            ->launcher(
                new ProcessLauncher(
                    new Capacity(slots: 2, splitBytes: 200, thresholdBytes: 1),
                    exchangeRoot: $exchangeRoot,
                ),
            )
            ->clock(new SteppingClock())
            ->heartbeat($heartbeat, everySeconds: 1)
            ->build();
    }

    public static function reports(Progress $progress, ClockInterface $clock): WorkerReports
    {
        return new WorkerReports($progress, $clock, WorkerContext::readOnly($progress)->heartbeatSeconds);
    }

    /**
     * @param int<1, max> $slots
     */
    public static function process(Path $exchangeRoot, int $slots, ?WorkerCommandLine $command = null): ProcessLauncher
    {
        return new ProcessLauncher(new Capacity(slots: $slots, thresholdBytes: 1), $command, $exchangeRoot);
    }

    /**
     * @return list<string>
     */
    public static function runDirectories(string $exchangeRoot): array
    {
        return glob($exchangeRoot . '/flow-run-*', GLOB_ONLYDIR) ?: [];
    }

    /**
     * @return list<string> pids of the live processes whose command line names $exchangeRoot
     */
    public static function workersUnder(string $exchangeRoot): array
    {
        $pids = [];
        // the shell exec() starts must not stay alive with the path in its command line
        exec('exec pgrep -f ' . escapeshellarg($exchangeRoot), $pids);

        return array_values(array_filter(
            type_list(type_string())->assert($pids),
            static fn(string $pid): bool => (int) $pid !== getmypid(),
        ));
    }
}
