<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Launcher;

use DateTimeImmutable;
use DateTimeZone;
use Flow\ETL\Foundation\Clock\SystemClock;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\Runtime\Exchange\Exchange;
use Flow\ETL\Runtime\Worker\ExchangeHeartbeat;
use Psr\Clock\ClockInterface;
use Throwable;

use function array_map;
use function in_array;
use function max;
use function round;

/**
 * @import-type WorkerReport from ExchangeHeartbeat
 * @import-type WorkerStage from ExchangeHeartbeat
 */
final class WorkerReports
{
    private ?Exchange $exchange = null;

    /**
     * @var list<int>
     */
    private array $livePids = [];

    private ?DateTimeImmutable $nextReadAt = null;

    private bool $progressed = false;

    /**
     * @var array<int, WorkerReport> by pid
     */
    private array $reports = [];

    /**
     * @param null|float $everySeconds how often the reports are read; null: nobody listens, nothing is read
     */
    public function __construct(
        private readonly Progress $progress = new VoidProgress(),
        private readonly ClockInterface $clock = new SystemClock(new DateTimeZone('UTC')),
        private readonly ?float $everySeconds = null,
    ) {}

    public function end(): void
    {
        if ($this->everySeconds !== null && $this->exchange !== null) {
            try {
                $this->read($this->exchange);
            } catch (Throwable) {
                // progress is best-effort: a broken exchange must not mask what ends the launch
            }
        }

        [$rows, $memory, $peak] = $this->totals([]);

        $this->progress->ended(
            $rows,
            array_map(static fn(array $stage): StageProgress => self::part(
                $stage,
                $stage['ended'] ?? $stage['started'],
            ), $this->parts()),
            $memory,
            $peak,
        );
    }

    /**
     * @throws Throwable what a heartbeat failing with HeartbeatFailure::stop threw
     */
    public function foldWhenDue(): void
    {
        if ($this->everySeconds === null || $this->exchange === null) {
            return;
        }

        $now = $this->clock->now();

        // between two reads nothing new can reach the parent: the fold costs one clock read
        if ($this->nextReadAt !== null && $now < $this->nextReadAt) {
            return;
        }

        $this->nextReadAt = $now->modify('+' . (int) round($this->everySeconds * 1_000_000) . ' microseconds');
        $this->read($this->exchange);

        [$rows, $memory, $peak] = $this->totals($this->livePids);

        // a step a launch runs ends when the launch ends, not when every worker sits between two of its tasks
        $this->progress->reported(
            $rows,
            array_map(static fn(array $stage): StageProgress => self::part($stage, null), $this->parts()),
            $memory,
            $peak,
            $this->progressed,
        );
        $this->progressed = false;
    }

    public function listens(): bool
    {
        return $this->everySeconds !== null;
    }

    /**
     * @param list<int> $pids the workers of this launch that are alive: only their memory counts
     */
    public function live(array $pids): void
    {
        $this->livePids = $pids;
    }

    public function watch(Exchange $exchange): void
    {
        // one object serves every launch of its set: nothing of the previous launch counts in this one
        $this->exchange = $exchange;
        $this->reports = [];
        $this->livePids = [];
        $this->progressed = false;
        $this->nextReadAt = null;
    }

    private function read(Exchange $exchange): void
    {
        foreach ($exchange->reports() as $pid => $envelope) {
            $report = ExchangeHeartbeat::decoded($envelope);

            if ($report === null) {
                continue;
            }

            // a worker that is busy without counting still moves its own clock of the last progress
            $this->progressed =
                $this->progressed || $report['progressed_at'] > ($this->reports[$pid]['progressed_at'] ?? -1.0);
            $this->reports[$pid] = $report;
        }
    }

    /**
     * @param list<int> $livePids
     *
     * @return array{int, int, int} rows, memory of the live workers, peak
     */
    private function totals(array $livePids): array
    {
        $rows = 0;
        $memory = 0;
        $peak = 0;

        foreach ($this->reports as $pid => $report) {
            $rows += $report['rows'];
            $memory += in_array($pid, $livePids, true) ? $report['memory'] : 0;
            $peak = max($peak, $report['peak']);
        }

        return [$rows, $memory, $peak];
    }

    /**
     * @param WorkerStage $stage
     */
    private static function part(array $stage, ?float $endedAtSeconds): StageProgress
    {
        // a worker never reports a total: the parent sets the one of its own entry
        return new StageProgress(
            $stage['id'],
            $stage['name'],
            $stage['unit'],
            $stage['subject'],
            $stage['count'],
            null,
            $stage['started'],
            $endedAtSeconds,
        );
    }

    /**
     * @return list<WorkerStage> every worker's stages as it reported them; the parent merges them by id
     */
    private function parts(): array
    {
        $parts = [];

        foreach ($this->reports as $report) {
            $parts = [...$parts, ...$report['stages']];
        }

        return $parts;
    }
}
