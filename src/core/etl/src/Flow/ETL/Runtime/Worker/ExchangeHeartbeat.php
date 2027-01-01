<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Worker;

use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\ProgressUnit;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Runtime\Exchange\Exchange;
use Flow\ETL\Runtime\Heartbeat\Heartbeat;
use Flow\ETL\Runtime\Heartbeat\Pulse;
use Flow\Types\Exception\InvalidTypeException;
use JsonException;

use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_null;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function Flow\Types\DSL\type_union;
use function round;

/**
 * @type WorkerStage = array{id: int, name: StageName, unit: ProgressUnit, subject: ?string, count: int, started: float, ended: ?float}
 * @type WorkerReport = array{rows: int, stages: list<WorkerStage>, memory: int, peak: int, progressed_at: float}
 */
final readonly class ExchangeHeartbeat implements Heartbeat
{
    public function __construct(
        private Exchange $exchange,
        private int $pid,
    ) {}

    /**
     * @return null|WorkerReport
     */
    public static function decoded(string $envelope): ?array
    {
        try {
            $report = type_structure([
                'rows' => type_integer(),
                'stages' => type_list(type_structure([
                    'id' => type_integer(),
                    'name' => type_string(),
                    'unit' => type_string(),
                    'subject' => type_union(type_string(), type_null()),
                    'count' => type_integer(),
                    'started' => type_float(),
                    'ended' => type_union(type_float(), type_null()),
                ])),
                'memory' => type_integer(),
                'peak' => type_integer(),
                'progressed_at' => type_float(),
            ])->assert(Json::decode($envelope));
        } catch (JsonException|InvalidArgumentException|InvalidTypeException) {
            // a report of another shape is skipped: progress never fails a run
            return null;
        }

        $units = [];

        foreach (ProgressUnit::cases() as $unit) {
            $units[$unit->name] = $unit;
        }

        $stages = [];

        foreach ($report['stages'] as $stage) {
            $name = StageName::tryFrom($stage['name']);
            $unit = $units[$stage['unit']] ?? null;

            // a stage or a unit this parent does not know comes from another version of the package: the report is skipped
            if ($name === null || $unit === null) {
                return null;
            }

            $stages[] = [...$stage, 'name' => $name, 'unit' => $unit];
        }

        return [...$report, 'stages' => $stages];
    }

    public function beat(Pulse $pulse): void
    {
        $stages = [];

        foreach ($pulse->stages as $stage) {
            // a stage without the parent's id is the worker's own, and a total is the parent's: neither is sent
            if ($stage->id !== null && $stage->startedAtSeconds !== null) {
                $stages[] = [
                    'id' => $stage->id,
                    'name' => $stage->name->value,
                    'unit' => $stage->unit->name,
                    'subject' => $stage->subject,
                    'count' => $stage->count,
                    'started' => $stage->startedAtSeconds,
                    'ended' => $stage->endedAtSeconds,
                ];
            }
        }

        $this->exchange->report($this->pid, Json::encode([
            'rows' => $pulse->rowsRead,
            'stages' => $stages,
            'memory' => $pulse->memoryBytes,
            'peak' => $pulse->peakMemoryBytes,
            // the worker's own clock, in whole microseconds as the throttle counts: the parent compares one worker's values
            'progressed_at' => round($pulse->elapsedSeconds - $pulse->idleSeconds, 6),
        ]));
    }
}
