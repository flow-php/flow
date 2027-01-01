<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\ProgressStages;
use Flow\ETL\Foundation\ProgressUnit;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Tests\Context\StageEntries;

use function end;

final class RecordingProgress implements Progress, ProgressStages
{
    /**
     * @var list<int>
     */
    public array $advanced = [];

    /**
     * @var list<array{StageName, ProgressUnit, ?int, ?string, ?int}> every stage() call; each returns this object
     */
    public array $built = [];

    public int $busyCalls = 0;

    public int $doneCalls = 0;

    public ?float $everySeconds = null;

    /**
     * @var list<array{int, list<StageProgress>, int, int}>
     */
    public array $ended = [];

    public int $progressedReports = 0;

    public int $reportedCalls = 0;

    /**
     * @var list<array{int, list<StageProgress>, int, int}> each change of the reported totals, in order
     */
    public array $reports = [];

    public function advanced(int $rows): void
    {
        $this->advanced[] = $rows;
    }

    public function busy(): void
    {
        $this->busyCalls++;
    }

    public function countsIn(ProgressUnit $unit): void {}

    public function done(): void
    {
        $this->doneCalls++;
    }

    public function ended(int $rowsRead, array $stages, int $memoryBytes, int $peakMemoryBytes): void
    {
        $this->ended[] = [$rowsRead, $stages, $memoryBytes, $peakMemoryBytes];
    }

    public function reportsEverySeconds(): ?float
    {
        return $this->everySeconds;
    }

    public function stage(
        StageName $stage,
        ProgressUnit $unit = ProgressUnit::rows,
        ?int $id = null,
        ?string $subject = null,
        ?int $total = null,
    ): Progress {
        $this->built[] = [$stage, $unit, $id, $subject, $total];

        return $this;
    }

    public function reported(
        int $rowsRead,
        array $stages,
        int $memoryBytes,
        int $peakMemoryBytes,
        bool $progressed,
    ): void {
        $this->reportedCalls++;
        $this->progressedReports += $progressed ? 1 : 0;
        $last = end($this->reports);

        // strict: a report that differs only by null against 0 or 0.0 is a change
        if (
            $last === false
            || [$last[0], StageEntries::fields($last[1]), $last[2], $last[3]] !== [
                $rowsRead,
                StageEntries::fields($stages),
                $memoryBytes,
                $peakMemoryBytes,
            ]
        ) {
            $this->reports[] = [$rowsRead, $stages, $memoryBytes, $peakMemoryBytes];
        }
    }
}
