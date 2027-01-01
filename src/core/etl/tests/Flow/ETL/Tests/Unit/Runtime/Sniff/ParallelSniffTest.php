<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Sniff;

use Flow\ETL\Foundation\Exception\RemoteStepException;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\Memory\InMemoryRows;
use Flow\ETL\Runtime\Heartbeat\Pulse;
use Flow\ETL\Runtime\Launcher\Capacity;
use Flow\ETL\Runtime\Sniff\ParallelSniff;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Double\DescribedSniffer;
use Flow\ETL\Tests\Double\OutOfOrderLauncher;
use Flow\ETL\Tests\Double\SteppingClock;
use PHPUnit\Framework\TestCase;

use function array_map;
use function array_merge;

final class ParallelSniffTest extends TestCase
{
    public function test_every_unit_is_sniffed_in_a_worker_and_the_samples_come_back_in_unit_order(): void
    {
        $sniffer = new DescribedSniffer(['id', 'name'], [
            [['id' => 1, 'name' => 'a']],
            [['id' => 2, 'name' => 'b'], ['id' => 3, 'name' => 'c']],
            [['id' => 4, 'name' => 'd']],
        ]);
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4, thresholdBytes: 100), reversed: true);

        $samples = new ParallelSniff($launcher)->samples($sniffer, 3, new VoidProgress());

        static::assertEquals(
            [
                $sniffer->sniff(0, null, new VoidProgress()),
                $sniffer->sniff(1, null, new VoidProgress()),
                $sniffer->sniff(2, null, new VoidProgress()),
            ],
            $samples,
        );
        static::assertSame([0, 1, 2], $launcher->published);
        static::assertSame(1, $launcher->launches);
    }

    public function test_zero_units_are_left_to_the_caller_without_a_launch(): void
    {
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4));

        static::assertNull(new ParallelSniff($launcher)->samples(
            new DescribedSniffer(['id'], []),
            0,
            new VoidProgress(),
        ));
        static::assertSame(0, $launcher->launches);
    }

    public function test_an_undescribable_unit_leaves_every_unit_to_the_caller(): void
    {
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4));

        static::assertNull(new ParallelSniff($launcher)->samples(
            new InMemoryRows([['id' => 1], ['id' => 2]]),
            1,
            new VoidProgress(),
        ));
        static::assertSame(0, $launcher->launches);
    }

    public function test_a_value_that_is_not_utf8_leaves_every_unit_to_the_caller(): void
    {
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4));

        static::assertNull(new ParallelSniff($launcher)->samples(
            new DescribedSniffer(['id'], [[['id' => "\xE9"]]]),
            1,
            new VoidProgress(),
        ));
        static::assertSame(0, $launcher->launches);
    }

    public function test_a_single_slot_leaves_every_unit_to_the_caller(): void
    {
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 1));

        static::assertNull(new ParallelSniff($launcher)->samples(
            new DescribedSniffer(['id'], [[['id' => 1]], [['id' => 2]]]),
            2,
            new VoidProgress(),
        ));
        static::assertSame(0, $launcher->launches);
    }

    public function test_a_unit_cut_into_parts_is_sniffed_part_by_part_and_merged_back_in_part_order(): void
    {
        $sniffer = new DescribedSniffer(['id', 'name'], [
            [['id' => 1, 'name' => 'a'], ['id' => 'x', 'name' => 'b'], ['id' => 3, 'name' => 'c']],
            [['id' => 4, 'name' => 'd']],
        ]);
        $launcher = new OutOfOrderLauncher(
            new Capacity(slots: 4, splitBytes: 100, thresholdBytes: 100),
            reversed: true,
        );

        $samples = new ParallelSniff($launcher)->samples($sniffer, 2, new VoidProgress());

        static::assertEquals(
            [$sniffer->sniff(0, null, new VoidProgress()), $sniffer->sniff(1, null, new VoidProgress())],
            $samples,
        );
        static::assertSame([0, 1, 2, 3], $launcher->published);
        static::assertSame(1, $launcher->launches);
    }

    public function test_a_single_task_is_left_to_the_caller(): void
    {
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4, thresholdBytes: 1));

        static::assertNull(new ParallelSniff($launcher)->samples(
            new DescribedSniffer(['id'], [[['id' => 1], ['id' => 2]]]),
            1,
            new VoidProgress(),
        ));
        static::assertSame(0, $launcher->launches);
    }

    public function test_bytes_below_the_threshold_of_a_second_worker_leave_every_unit_to_the_caller(): void
    {
        $launcher = new OutOfOrderLauncher(new Capacity(slots: 4, thresholdBytes: 1_000));

        static::assertNull(new ParallelSniff($launcher)->samples(
            new DescribedSniffer(['id'], [[['id' => 1]], [['id' => 2]]]),
            2,
            new VoidProgress(),
        ));
        static::assertSame(0, $launcher->launches);
    }

    public function test_a_failing_unit_fails_the_inference(): void
    {
        $this->expectException(RemoteStepException::class);
        $this->expectExceptionMessageIsOrContains('sniff failed');

        new ParallelSniff(new OutOfOrderLauncher(new Capacity(slots: 4, thresholdBytes: 1)))->samples(
            new DescribedSniffer(['id'], [[['id' => 1]], [['id' => 2]]], failing: true),
            2,
            new VoidProgress(),
        );
    }

    public function test_the_workers_report_the_sniffed_rows_to_the_launch_progress_as_the_infer_stage(): void
    {
        $run = StageEntries::startedRun();
        [$inference, $inferenceId] = $run->opened(StageName::infer);

        new ParallelSniff(new OutOfOrderLauncher(new Capacity(slots: 4, thresholdBytes: 1)))->samples(
            new DescribedSniffer(['id'], [[['id' => 1], ['id' => 2]], [['id' => 3]]]),
            2,
            $inference,
        );
        $inference->done();
        $run->throttle->beatNow();

        static::assertSame(
            [[$inferenceId, StageName::infer, 3, true]],
            array_map(static fn(StageProgress $stage): array => [
                $stage->id,
                $stage->name,
                $stage->count,
                $stage->endedAtSeconds !== null,
            ], $run->recording->pulses()[1]->stages),
        );
        static::assertSame(0, $run->recording->pulses()[1]->rowsRead);
    }

    public function test_the_workers_report_the_sniffed_rows_to_the_heartbeat_while_the_launch_runs(): void
    {
        $run = StageEntries::startedRun(new SteppingClock(), 1.0);

        new ParallelSniff(new OutOfOrderLauncher(new Capacity(slots: 4, thresholdBytes: 1)))->samples(
            new DescribedSniffer(['id'], [[['id' => 1], ['id' => 2]], [['id' => 3]]]),
            2,
            $run->throttle->stage(StageName::infer),
        );

        // ended() never calls a heartbeat, so every pulse here came from a report while the launch ran
        static::assertContains(
            [StageName::infer, 3],
            array_merge(...array_map(static fn(Pulse $pulse): array => array_map(
                static fn(StageProgress $stage): array => [$stage->name, $stage->count],
                $pulse->stages,
            ), $run->recording->pulses())),
        );
    }
}
