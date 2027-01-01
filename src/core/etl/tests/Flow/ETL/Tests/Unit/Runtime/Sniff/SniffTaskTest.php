<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Sniff;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\IO\Inference\Sample;
use Flow\ETL\Runtime\Sniff\SniffTask;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Tests\Context\StageEntries;
use Flow\ETL\Tests\Double\DescribedSniffer;
use Flow\ETL\Tests\Double\RecordingHeartbeat;
use Flow\ETL\Tests\Double\RecordingProgress;
use LogicException;
use PHPUnit\Framework\TestCase;
use RuntimeException;

use function array_map;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\flow_context;
use function Flow\Types\DSL\type_array;

final class SniffTaskTest extends TestCase
{
    public function test_handle_sniffs_unit_zero_whole_and_closes_the_sniffer(): void
    {
        $sniffer = new DescribedSniffer(['id'], [[['id' => 1], ['id' => 2]]]);

        $message = new SniffTask($sniffer)->handle(flow_context(), WorkerContext::readOnly());

        $sample = Sample::fromArray(type_array()->assert($message['sample'] ?? null));

        static::assertSame(2, $sample->columns->rows);
        static::assertTrue($sample->complete);
        static::assertTrue($sniffer->closed);
    }

    public function test_the_task_is_done_after_its_sniff(): void
    {
        $progress = new RecordingProgress();

        new SniffTask(new DescribedSniffer(['id'], [[['id' => 1], ['id' => 2]]]), $progress)->handle(
            flow_context(),
            WorkerContext::readOnly(),
        );

        static::assertSame(1, $progress->doneCalls);
    }

    public function test_the_sniffer_is_closed_when_the_sniff_throws(): void
    {
        $sniffer = new DescribedSniffer(['id'], [[['id' => 1]]], failing: true);

        try {
            new SniffTask($sniffer)->handle(flow_context(), WorkerContext::readOnly());
            static::fail('expected the sniff to fail');
        } catch (RuntimeException $e) {
            static::assertSame('sniff failed', $e->getMessage());
        }

        static::assertTrue($sniffer->closed);
    }

    public function test_it_describes_through_its_sniffer_and_rebuilds_equal(): void
    {
        $unit = new SniffTask(new DescribedSniffer(['id'], [[['id' => 1]]]));
        $description = $unit->describe();

        static::assertNotNull($description);
        static::assertFalse($description->sensitive());
        static::assertEquals($unit, new Rebuild()->object(
            Description::fromArray($description->normalize()),
            SniffTask::class,
        ));
    }

    public function test_a_rebuilt_task_reports_the_sniffed_rows_to_the_infer_stage_and_reads_none(): void
    {
        $recording = new RecordingHeartbeat();
        $heartbeat = config_builder()
            ->heartbeat($recording, everySeconds: 1)
            ->build()
            ->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        $description = new SniffTask(new DescribedSniffer(['id'], [[['id' => 1], ['id' => 2]]]))->describe();
        static::assertNotNull($description);
        $task = new Rebuild($heartbeat)->object(Description::fromArray($description->normalize()), SniffTask::class);

        $task->handle(flow_context(), WorkerContext::readOnly());
        $heartbeat->beatNow();

        $pulse = $recording->pulses()[0] ?? null;
        static::assertSame(
            [[StageName::infer, 2]],
            array_map(static fn(StageProgress $stage): array => [$stage->name, $stage->count], $pulse->stages ?? []),
        );
        static::assertSame(0, $pulse?->rowsRead);
    }

    public function test_a_rebuilt_task_reports_into_the_infer_entry_of_the_progress_it_was_built_with(): void
    {
        [$inference, $parentId] = StageEntries::startedRun()->opened(StageName::infer);
        $workerRecording = new RecordingHeartbeat();
        $worker = config_builder()
            ->heartbeat($workerRecording, everySeconds: 1)
            ->build()
            ->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        $description = new SniffTask(
            new DescribedSniffer(['id'], [[['id' => 1], ['id' => 2]]]),
            $inference,
        )->describe();
        static::assertNotNull($description);
        $task = new Rebuild($worker)->object(Description::fromArray($description->normalize()), SniffTask::class);

        $task->handle(flow_context(), WorkerContext::readOnly());
        $worker->beatNow();

        static::assertSame(
            [[$parentId, StageName::infer, 2]],
            array_map(static fn(StageProgress $stage): array => [
                $stage->id,
                $stage->name,
                $stage->count,
            ], $workerRecording->pulses()[0]->stages),
        );
    }
}
