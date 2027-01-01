<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Runtime\Config;
use Flow\ETL\Runtime\Heartbeat\HeartbeatStage;
use Flow\ETL\Runtime\Heartbeat\HeartbeatThrottle;
use Flow\ETL\Runtime\Heartbeat\Pulse;
use Flow\ETL\Tests\Double\RecordingHeartbeat;
use LogicException;
use Psr\Clock\ClockInterface;

use function array_filter;
use function array_map;
use function array_values;
use function count;
use function Flow\ETL\DSL\config_builder;

final readonly class StageEntries
{
    private function __construct(
        public Config $config,
        public HeartbeatThrottle $throttle,
        public RecordingHeartbeat $recording,
    ) {}

    public static function startedRun(?ClockInterface $clock = null, float $everySeconds = 120.0): self
    {
        $recording = new RecordingHeartbeat();
        $builder = config_builder()->heartbeat($recording, $everySeconds);
        $config = ($clock === null ? $builder : $builder->clock($clock))->build();
        $throttle = $config->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        $throttle->started();

        return new self($config, $throttle, $recording);
    }

    /**
     * @param list<StageProgress> $stages
     *
     * @return list<array{?int, StageName, string, ?string, int, ?int, ?float, ?float}> strict: assertSame tells null from 0 and 0.0
     */
    public static function fields(array $stages): array
    {
        return array_map(static fn(StageProgress $stage): array => [
            $stage->id,
            $stage->name,
            $stage->unit->name,
            $stage->subject,
            $stage->count,
            $stage->total,
            $stage->startedAtSeconds,
            $stage->endedAtSeconds,
        ], $stages);
    }

    /**
     * @param list<Pulse> $pulses
     *
     * @return list<non-empty-list<StageProgress>> per pulse that has one, the entries of $name
     */
    public static function named(array $pulses, StageName $name): array
    {
        return array_values(array_filter(array_map(static fn(Pulse $pulse): array => array_values(array_filter(
            $pulse->stages,
            static fn(StageProgress $stage): bool => $stage->name === $name,
        )), $pulses)));
    }

    /**
     * @return array{HeartbeatStage, int} the stage, opened, and the id the parent's next pulse gives it
     */
    public function opened(StageName $name): array
    {
        $stage = $this->throttle->stage($name);
        $stage->busy();
        $this->throttle->beatNow();
        $entries = self::named([$this->recording->pulses()[count($this->recording->pulses()) - 1]], $name)[0] ?? [];

        if (count($entries) !== 1 || $entries[0]->id === null) {
            throw new LogicException('one ' . $name->value . ' entry with an id in the parent pulse');
        }

        return [$stage, $entries[0]->id];
    }
}
