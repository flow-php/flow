<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Worker;

use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Foundation\ProgressUnit;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Runtime\Heartbeat\Pulse;
use Flow\ETL\Runtime\Worker\ExchangeHeartbeat;
use Flow\ETL\Tests\Double\MemoryExchange;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_keys;
use function array_map;

final class ExchangeHeartbeatTest extends TestCase
{
    public function test_a_beat_reports_the_parent_stages_of_the_workers_pulse_under_its_pid(): void
    {
        $exchange = new MemoryExchange();

        new ExchangeHeartbeat($exchange, 42)->beat(
            new Pulse(
                3,
                2.0,
                1500,
                [
                    new StageProgress(7, StageName::sort, ProgressUnit::rows, null, 900, null, 0.4, null),
                    new StageProgress(
                        null,
                        StageName::read,
                        ProgressUnit::rows,
                        'memory://in/a.floe',
                        1500,
                        1500,
                        0.0,
                        1.0,
                    ),
                ],
                64_000_000,
                96_000_000,
                0.0,
            ),
        );

        static::assertSame([42], array_keys($exchange->reports()));
        static::assertSame(
            [
                'rows' => 1500,
                'stages' => [
                    [
                        'id' => 7,
                        'name' => 'sort',
                        'unit' => 'rows',
                        'subject' => null,
                        'count' => 900,
                        'started' => 0.4,
                        'ended' => null,
                    ],
                ],
                'memory' => 64_000_000,
                'peak' => 96_000_000,
                'progressed_at' => 2.0,
            ],
            Json::decode($exchange->reports()[42]),
        );
    }

    public function test_a_report_decodes_back_to_the_stages_of_the_pulse(): void
    {
        $exchange = new MemoryExchange();

        new ExchangeHeartbeat($exchange, 42)->beat(
            new Pulse(
                1,
                1.0,
                10,
                [
                    new StageProgress(7, StageName::group_by, ProgressUnit::groups, null, 3, null, 0.0, 1.0),
                    new StageProgress(9, StageName::commit, ProgressUnit::files, 'memory://out/', 2, null, 1.0, null),
                ],
                1,
                2,
                0.0,
            ),
        );

        static::assertSame(
            [
                'rows' => 10,
                'stages' => [
                    [
                        'id' => 7,
                        'name' => StageName::group_by,
                        'unit' => ProgressUnit::groups,
                        'subject' => null,
                        'count' => 3,
                        'started' => 0.0,
                        'ended' => 1.0,
                    ],
                    [
                        'id' => 9,
                        'name' => StageName::commit,
                        'unit' => ProgressUnit::files,
                        'subject' => 'memory://out/',
                        'count' => 2,
                        'started' => 1.0,
                        'ended' => null,
                    ],
                ],
                'memory' => 1,
                'peak' => 2,
                'progressed_at' => 1.0,
            ],
            ExchangeHeartbeat::decoded($exchange->reports()[42]),
        );
    }

    #[TestWith(['5'])]
    #[TestWith(['null'])]
    public function test_a_report_that_is_not_a_json_object_is_skipped(string $envelope): void
    {
        static::assertNull(ExchangeHeartbeat::decoded($envelope));
    }

    public function test_a_report_with_an_unknown_unit_is_skipped(): void
    {
        static::assertNull(ExchangeHeartbeat::decoded(Json::encode([
            'rows' => 10,
            'stages' => [
                [
                    'id' => 7,
                    'name' => 'sort',
                    'unit' => 'bytes',
                    'subject' => null,
                    'count' => 3,
                    'started' => 0.0,
                    'ended' => null,
                ],
            ],
            'memory' => 1,
            'peak' => 2,
            'progressed_at' => 0.5,
        ])));
    }

    public function test_a_report_with_an_unknown_stage_is_skipped(): void
    {
        static::assertNull(ExchangeHeartbeat::decoded(Json::encode([
            'rows' => 10,
            'stages' => [
                [
                    'id' => 7,
                    'name' => 'merge',
                    'unit' => 'rows',
                    'subject' => null,
                    'count' => 3,
                    'started' => 0.0,
                    'ended' => null,
                ],
            ],
            'memory' => 1,
            'peak' => 2,
            'progressed_at' => 0.5,
        ])));
    }

    public function test_a_planned_stage_that_never_started_is_not_reported(): void
    {
        $exchange = new MemoryExchange();

        new ExchangeHeartbeat($exchange, 42)->beat(
            new Pulse(
                1,
                1.0,
                0,
                [new StageProgress(7, StageName::sort, ProgressUnit::rows, null, 0, null, null, null)],
                1,
                1,
                0.0,
            ),
        );

        static::assertSame([], Json::decode($exchange->reports()[42])['stages']);
    }

    public function test_a_later_beat_replaces_the_earlier_report(): void
    {
        $exchange = new MemoryExchange();
        $heartbeat = new ExchangeHeartbeat($exchange, 42);

        $heartbeat->beat(new Pulse(1, 1.0, 10, [], 1, 1, 0.0));
        $heartbeat->beat(new Pulse(2, 2.0, 20, [], 2, 2, 0.0));

        static::assertSame(20, Json::decode($exchange->reports()[42])['rows']);
    }

    public function test_a_report_carries_the_worker_clock_time_of_its_last_progress(): void
    {
        $exchange = new MemoryExchange();

        new ExchangeHeartbeat($exchange, 42)->beat(new Pulse(5, 12.5, 10, [], 1, 2, 4.25));

        static::assertSame(8.25, ExchangeHeartbeat::decoded($exchange->reports()[42])['progressed_at'] ?? null);
    }

    public function test_the_time_of_the_last_progress_is_kept_to_the_microsecond(): void
    {
        $exchange = new MemoryExchange();
        $heartbeat = new ExchangeHeartbeat($exchange, 42);

        // one progress, seen by two beats: the subtraction of their seconds differs only in float noise
        $heartbeat->beat(new Pulse(1, 0.004712, 5, [], 1, 1, 0.000011));
        $first = ExchangeHeartbeat::decoded($exchange->reports()[42])['progressed_at'] ?? null;
        $heartbeat->beat(new Pulse(2, 0.157244, 5, [], 1, 1, 0.152543));

        static::assertSame($first, ExchangeHeartbeat::decoded($exchange->reports()[42])['progressed_at'] ?? null);
    }

    public function test_every_unit_of_a_stage_decodes_to_its_case(): void
    {
        $exchange = new MemoryExchange();

        new ExchangeHeartbeat($exchange, 42)->beat(
            new Pulse(
                1,
                1.0,
                0,
                array_map(
                    static fn(ProgressUnit $unit): StageProgress => new StageProgress(
                        1,
                        StageName::sort,
                        $unit,
                        null,
                        1,
                        null,
                        0.0,
                        null,
                    ),
                    ProgressUnit::cases(),
                ),
                0,
                0,
                0.0,
            ),
        );

        static::assertSame(ProgressUnit::cases(), array_map(
            static fn(array $stage): ProgressUnit => $stage['unit'],
            ExchangeHeartbeat::decoded($exchange->reports()[42])['stages'] ?? [],
        ));
    }
}
