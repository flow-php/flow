<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Launcher;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\SplittableExtractor;
use Flow\ETL\IO\Inference\Sniffer;
use Flow\ETL\Planning\Physical\PhysicalPlan;
use Flow\ETL\Runtime\Exchange\DiskExchange;
use Flow\ETL\Runtime\Exchange\SodiumCipher;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Read\ParallelRead;
use Flow\ETL\Runtime\Sniff\ParallelSniff;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Worker\WorkerCommandLine;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Runtime\Worker\WorkerIni;
use Flow\ETL\Runtime\Worker\WorkerProcess;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Storage\RowsStorage;
use Flow\Filesystem\Local\NativeLocalFilesystem;
use Flow\Filesystem\Path;
use Generator;
use Throwable;

use function array_map;
use function array_merge;
use function count;
use function getenv;
use function ini_get;
use function min;
use function spl_object_id;
use function sprintf;
use function usleep;

use const PHP_OS_FAMILY;

final class ProcessLauncher implements Launcher, TaskLauncher
{
    private readonly WorkerCommandLine $command;

    private readonly Path $exchangeRoot;

    /**
     * Shared by every launch: any launch being iterated reaps any finished worker, so a slot frees either way.
     *
     * @var array<int, array{WorkerProcess, int}> worker object id => [process, launch]
     */
    private array $live = [];

    /**
     * @var array<int, list<array{int, int, string}>> launch => [pid, exit code, stderr], reaped by another launch
     */
    private array $crashed = [];

    private int $launches = 0;

    /**
     * @param int<1, max> $maxTasksPerWorker
     * @param int<1, max> $rowsBatchSize
     *
     * @throws InvalidArgumentException
     * @throws RuntimeException
     */
    public function __construct(
        private readonly Capacity $capacity,
        ?WorkerCommandLine $command = null,
        ?Path $exchangeRoot = null,
        private readonly int $maxTasksPerWorker = 1_000,
        private readonly ?RowsStorage $rows = null,
        private readonly int $rowsBatchSize = 2_048,
    ) {
        if (PHP_OS_FAMILY === 'Windows') {
            throw new RuntimeException('ProcessLauncher needs a POSIX system: signals');
        }

        // @mago-ignore analysis:docblock-type-contradiction,redundant-condition-given-docblock-type
        if ($maxTasksPerWorker < 1) {
            throw new InvalidArgumentException('Max tasks per worker must be at least 1');
        }

        // @mago-ignore analysis:docblock-type-contradiction,redundant-condition-given-docblock-type
        if ($rowsBatchSize < 1) {
            throw new InvalidArgumentException('Rows batch size must be at least 1');
        }

        $this->command =
            $command
            ?? WorkerCommandLine::locate()
            ?? throw new RuntimeException(
                'ProcessLauncher needs the cli or phpdbg SAPI and a worker script outside a phar',
            );
        $this->exchangeRoot = $exchangeRoot ?? new NativeLocalFilesystem()->getSystemTmpDir();
    }

    public function capacity(): Capacity
    {
        return $this->capacity;
    }

    public function launch(
        array $tasks,
        WorkerContext $context,
        int $concurrency,
        int $window,
        WorkerReports $reports,
    ): Generator {
        // @mago-ignore analysis:docblock-type-contradiction,redundant-condition-given-docblock-type
        if ($tasks === []) {
            throw new InvalidArgumentException('A launch needs at least one task');
        }

        // @mago-ignore analysis:docblock-type-contradiction,redundant-condition-given-docblock-type
        if ($concurrency < 1) {
            throw new InvalidArgumentException('Concurrency must be at least 1');
        }

        // @mago-ignore analysis:docblock-type-contradiction,redundant-condition-given-docblock-type
        if ($window < 1) {
            throw new InvalidArgumentException('Window must be at least 1');
        }

        $described = $context->describe() ?? throw new InvalidArgumentException(
            'The launch context cannot be described, so it cannot reach a worker',
        );
        $declared = $described->settings();

        foreach ($tasks as $task) {
            $declared = Description::unionSettings($declared, $task->settings);
        }

        $ini = WorkerIni::resolve(
            $this->command->inis,
            array_map(static fn(array $setting): string => $setting['value'], $declared),
            $this->command->settings,
            ini_get('memory_limit'),
        );
        $required = $this->command->required(array_merge($described->extensions(), ...array_map(
            static fn(Task $task): array => $task->extensions,
            $tasks,
        )));
        $launch = ++$this->launches;
        $cipher = SodiumCipher::generate();
        // one exchange per launch: its context is written once and read by every worker
        $exchange = DiskExchange::create($this->exchangeRoot, $cipher, $described);
        $argv = $this->command->argv(
            $exchange->address(),
            $this->maxTasksPerWorker,
            $this->capacity->slots,
            $ini,
            $required,
        );
        $environment = $this->command->environment(getenv(), $cipher, $required);
        /** @var array<int, true> $pending */
        $pending = [];
        $published = 0;
        $completed = 0;
        $total = count($tasks);
        $reports->watch($exchange);

        try {
            while ($published < $total && $published < $window) {
                $exchange->publish($tasks[$published]);
                $pending[$tasks[$published]->index] = true;
                $published++;
            }

            if ($published === $total) {
                $exchange->close();
            }

            while ($pending !== []) {
                $progressed = false;

                // reaped first: a worker completes its task before it exits, so this poll still collects its results
                foreach ($this->live as $id => [$worker, $owner]) {
                    $exitCode = $worker->exited();

                    if ($exitCode === null) {
                        continue;
                    }

                    unset($this->live[$id]);
                    $progressed = true;

                    if ($exitCode !== 0) {
                        $this->crashed[$owner][] = [$worker->pid(), $exitCode, $worker->stderr()];
                    }
                }

                $this->foldReports($reports, $launch);

                foreach ($pending as $index => $_) {
                    $envelope = $exchange->result($index);

                    if ($envelope === null) {
                        continue;
                    }

                    unset($pending[$index]);
                    $completed++;
                    $progressed = true;

                    while ($published < $total && ($published - $completed) < $window) {
                        $exchange->publish($tasks[$published]);
                        $pending[$tasks[$published]->index] = true;
                        $published++;
                    }

                    if ($published === $total && !$exchange->closed()) {
                        $exchange->close();
                    }

                    // a parent that takes a while over a result must still see the workers that finished meanwhile
                    $this->foldReports($reports, $launch);

                    yield Result::fromEnvelope($index, $envelope);
                }

                foreach ($this->crashed[$launch] ?? [] as [$pid, $exitCode, $stderr]) {
                    $held = false;

                    foreach ($pending as $index => $_) {
                        if ($exchange->claimedBy($index) !== $pid) {
                            continue;
                        }

                        $held = true;
                        unset($pending[$index]);
                        $completed++;

                        yield new Result($index, $exitCode, $stderr, [], $pid, null);
                    }

                    // a worker that died holding nothing could not start at all: replacing it would loop for ever
                    if (!$held) {
                        throw new RuntimeException(sprintf(
                            "Worker %d exited with status %d holding no task:\n%s",
                            $pid,
                            $exitCode,
                            $stderr,
                        ));
                    }
                }

                unset($this->crashed[$launch]);

                $mine = 0;

                foreach ($this->live as [$worker, $owner]) {
                    $mine += $owner === $launch ? 1 : 0;
                }

                // spawn only for work nobody holds, so no worker starts just to find a drained queue
                if ($mine < min($concurrency, $this->capacity->slots) && count($this->live) < $this->capacity->slots) {
                    $unclaimed = $total - $published;

                    foreach ($pending as $index => $_) {
                        if ($unclaimed > $mine) {
                            break;
                        }

                        if ($exchange->claimedBy($index) === null) {
                            $unclaimed++;
                        }
                    }

                    while (
                        $unclaimed > $mine
                        && $mine < min($concurrency, $this->capacity->slots)
                        && count($this->live) < $this->capacity->slots
                    ) {
                        $worker = new WorkerProcess($argv, $environment);
                        $this->live[spl_object_id($worker)] = [$worker, $launch];
                        $mine++;
                    }
                }

                if (!$progressed) {
                    usleep(1_000);
                }
            }
        } finally {
            foreach ($this->live as [$worker, $owner]) {
                if ($owner === $launch) {
                    $worker->terminate();
                }
            }

            foreach ($this->live as $id => [$worker, $owner]) {
                if ($owner === $launch) {
                    $worker->close();
                    unset($this->live[$id]);
                }
            }

            unset($this->crashed[$launch]);

            $reports->end();
            $exchange->destroy();
        }
    }

    /**
     * @throws Throwable what a heartbeat failing with HeartbeatFailure::stop threw
     */
    private function foldReports(WorkerReports $reports, int $launch): void
    {
        // a launch nobody listens to polls without building anything
        if (!$reports->listens()) {
            return;
        }

        $livePids = [];

        foreach ($this->live as [$worker, $owner]) {
            if ($owner === $launch) {
                $livePids[] = $worker->pid();
            }
        }

        $reports->live($livePids);
        $reports->foldWhenDue();
    }

    public function read(
        PhysicalPlan $plan,
        SplittableExtractor $source,
        Criteria $criteria,
        FlowContext $context,
        ?RunCounts $counts = null,
    ): ?Launch {
        $cut = LaunchCut::of($plan, $context);

        if ($cut === null) {
            return null;
        }

        $stays = LaunchCut::rejects($source->reader(), $criteria, $plan);

        if ($stays !== null) {
            $context
                ->telemetry()
                ->logger()
                ->info('Parallel read stays in this process: reject loader {reason}', ['reason' => $stays->value]);

            return null;
        }

        $read = $plan->pipelines()[0]->read;

        // the planner gives every read a stage; a plan without one stays serial, where the read reports on its own
        if ($read === null) {
            return null;
        }

        $heartbeat = $context->config->heartbeat();
        $readBefore = $heartbeat?->rowsRead() ?? 0;
        $rows = new ParallelRead(
            $this,
            $this->rows ?? new FilesystemRowsStorage(
                new NativeLocalFilesystem(),
                $context->config->cache->localFilesystemCacheDir->suffix('/flow-php-launch/'),
                $context->backend(),
                $this->rowsBatchSize,
            ),
        )->rows($source, $context, $criteria, $cut, $read, $counts);

        if ($rows === null) {
            // the serial run reads every row again, a fitting broadcast side included
            if ($heartbeat !== null) {
                $heartbeat->unread($heartbeat->rowsRead() - $readBefore);
            }

            return null;
        }

        return new Launch($cut->consumed, $cut->rest, $rows);
    }

    public function sniff(Sniffer $sniffer, int $units, Progress $progress): ?array
    {
        return new ParallelSniff($this)->samples($sniffer, $units, $progress);
    }
}
