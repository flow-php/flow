<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Runtime\Heartbeat\Pulse;
use Flow\ETL\Runtime\Launcher\Capacity;
use Flow\ETL\Runtime\Launcher\TaskLauncher;
use Flow\ETL\Runtime\Launcher\WorkerReports;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Worker\ExchangeHeartbeat;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Generator;

final class ScriptedLauncher implements TaskLauncher
{
    public bool $destroyed = false;

    public MemoryExchange $exchange;

    public ?int $window = null;

    /**
     * @param iterable<int, Result> $results
     * @param list<array{int, list<StageProgress>, int, int}> $totals reported to the launch progress before the results
     */
    public function __construct(
        private readonly Capacity $capacity,
        private readonly iterable $results,
        private readonly array $totals = [],
    ) {}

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
        $this->destroyed = false;
        $this->window = $window;
        $exchange = $this->exchange = new MemoryExchange();
        $reports->watch($exchange);
        $reports->live([1]);

        // the scripted totals take the real path: one worker's envelopes, read and folded by the launch's reports
        foreach ($this->totals as $beat => [$rowsRead, $stages, $memoryBytes, $peakMemoryBytes]) {
            new ExchangeHeartbeat($exchange, 1)->beat(
                new Pulse($beat + 1, 1.0, $rowsRead, $stages, $memoryBytes, $peakMemoryBytes, 0.0),
            );
            $reports->foldWhenDue();
        }

        try {
            yield from $this->results;
        } finally {
            $reports->end();
            $this->destroyed = true;
        }
    }
}
