<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Read;

use ArrayObject;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\ProgressUnit;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\StageProgress;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Filesystem\SaveMode;
use Flow\ETL\IO\Loader;
use Flow\ETL\IO\Loader\File\Part;
use Flow\ETL\Operators\Transformer\RenameColumnTransformer;
use Flow\ETL\Runtime\Read\StagedSteps;
use Flow\ETL\Tests\Context\ReaderRoundTrip;
use Flow\ETL\Tests\Context\StagedWrites;
use Flow\ETL\Tests\Context\WrittenFiles;
use Flow\ETL\Tests\Double\RecordingHeartbeat;
use Flow\ETL\Tests\Double\RecordingProgress;
use Flow\Filesystem\Path;
use Flow\Filesystem\Testing\FilesystemOperation;
use LogicException;
use PHPUnit\Framework\TestCase;
use SplObjectStorage;

use function array_map;
use function count;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\Filesystem\DSL\intercepted_filesystem;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;

final class StagedStepsTest extends TestCase
{
    public Path $root;

    protected function setUp(): void
    {
        $this->root = ReaderRoundTrip::scratch('shipped-steps');
    }

    protected function tearDown(): void
    {
        native_local_filesystem()->rm($this->root);
    }

    public function test_a_task_runs_its_staged_copy_of_each_file_loader_and_keeps_the_other_steps(): void
    {
        $rename = new RenameColumnTransformer('id', 'key');
        $loader = to_floe($this->root->suffix('/out/part-{part}.floe'));
        $after = to_floe($this->root->suffix('/after/part-{part}.floe'));
        $between = new RenameColumnTransformer('key', 'id');
        $task = StagedSteps::admit([$rename, $loader], [$after], 'r1', 2, null)->forTask(1, [$between]);

        static::assertSame($rename, $task->steps[0]);
        static::assertEquals($loader->inTask(new Part(1, 2, 'r1', false)), $task->steps[1]);
        static::assertSame($between, $task->steps[2]);
        static::assertEquals($after->inTask(new Part(1, 2, 'r1', false)), $task->steps[3]);
    }

    public function test_a_loader_whose_save_mode_drops_the_write_leaves_every_task(): void
    {
        native_local_filesystem()->writeTo($this->root->suffix('/out/part-00009.floe'))->append('old')->close();
        $rename = new RenameColumnTransformer('id', 'key');

        $task = StagedSteps::admit(
            [$rename, to_floe($this->root->suffix('/out/part-{part}.floe'))->saveMode(SaveMode::Ignore)],
            [],
            'r1',
            1,
            null,
        )->forTask(0);

        static::assertSame([$rename], $task->steps);
    }

    public function test_a_task_writes_only_into_the_temporary_output(): void
    {
        $shipped = StagedSteps::admit([to_floe($this->root->suffix('/out/part-{part}.floe'))], [], 'r1', 2, null);
        $task = $shipped->forTask(1)->steps[0];
        static::assertInstanceOf(Loader::class, $task);

        StagedWrites::write($task);

        static::assertCount(1, WrittenFiles::temporaryOutputs($this->root->suffix('/out')));
        static::assertMatchesRegularExpression(
            '#^\.flow-tmp-r1-[0-9a-f]{8}/00001/part-00001\.floe$#',
            WrittenFiles::under($this->root->suffix('/out'))[0] ?? '',
        );

        $shipped->discard();

        static::assertSame([], WrittenFiles::under($this->root->suffix('/out')));
    }

    public function test_commit_moves_what_each_task_wrote_and_discard_removes_the_temporary_output(): void
    {
        $shipped = StagedSteps::admit([to_floe($this->root->suffix('/out/part-{part}.floe'))], [], 'r1', 2, null);

        foreach ([0, 1] as $index) {
            $task = $shipped->forTask($index)->steps[0];
            static::assertInstanceOf(Loader::class, $task);
            StagedWrites::write($task);
        }

        $shipped->commit([0, 1], new VoidProgress());

        static::assertSame(['part-00000.floe', 'part-00001.floe'], WrittenFiles::under($this->root->suffix('/out')));

        $shipped->discard();

        static::assertSame([], WrittenFiles::temporaryOutputs($this->root->suffix('/out')));
    }

    public function test_commit_reports_every_file_operation_of_each_commit_and_the_rejects(): void
    {
        $log = new ArrayObject();
        $filesystem = intercepted_filesystem(memory_filesystem())->onCall(static function (
            FilesystemOperation $operation,
            Path $path,
        ) use ($log): void {
            $log->append($operation->name);
        });
        $rejects = to_floe(path('memory://rejects/{part}.floe'), filesystem: $filesystem);
        $staged = StagedSteps::admit(
            [to_floe(path('memory://out/part-{part}.floe'), filesystem: $filesystem)],
            [],
            'r1',
            1,
            null,
        )->withRejects(
            from_floe($this->root->suffix('/orders.floe'))
                ->withSchema(schema(int_schema('id')))
                ->reader()
                ->withCorruptedRecords($rejects),
            'r1',
            1,
        );
        static::assertNotNull($staged);
        $task = $staged->forTask(0)->steps[0];
        static::assertInstanceOf(Loader::class, $task);
        StagedWrites::write($task);
        StagedWrites::write($rejects->inTask(new Part(0, 1, 'r1', false)));
        $log->exchangeArray([]);
        $progress = new RecordingProgress();

        $staged->commit([0], $progress);

        static::assertCount(6, $log);
        static::assertSame([1, 1], $progress->advanced);
        static::assertSame(count($log), count($progress->advanced) + $progress->busyCalls);
        static::assertSame(
            [
                [StageName::commit, ProgressUnit::files, null, 'memory://out/',     null],
                [StageName::commit, ProgressUnit::files, null, 'memory://rejects/', null],
            ],
            $progress->built,
        );
        static::assertSame(2, $progress->doneCalls);
    }

    public function test_each_write_commits_on_its_own_commit_stage(): void
    {
        $recording = new RecordingHeartbeat();
        $throttle = config_builder()
            ->heartbeat($recording, everySeconds: 1)
            ->build()
            ->heartbeat() ?? throw new LogicException('a heartbeat is configured');
        $staged = StagedSteps::admit(
            [
                to_floe(path('memory://a/part-{part}.floe'), filesystem: memory_filesystem()),
                to_floe(path('memory://b/part-{part}.floe'), filesystem: memory_filesystem()),
            ],
            [],
            'r1',
            2,
            null,
        );

        foreach ([0, 1] as $index) {
            foreach ($staged->forTask($index)->steps as $task) {
                static::assertInstanceOf(Loader::class, $task);
                StagedWrites::write($task);
            }
        }

        $staged->commit([0, 1], $throttle);
        $throttle->beatNow();

        static::assertSame(
            [
                [StageName::commit, ProgressUnit::files, 'memory://a/', 2, true],
                [StageName::commit, ProgressUnit::files, 'memory://b/', 2, true],
            ],
            array_map(static fn(StageProgress $stage): array => [
                $stage->name,
                $stage->unit,
                $stage->subject,
                $stage->count,
                $stage->endedAtSeconds !== null,
            ], $recording->pulses()[0]->stages),
        );
    }

    public function test_the_steps_after_a_dropped_loader_stay_in_every_task(): void
    {
        native_local_filesystem()->writeTo($this->root->suffix('/out/part-00009.floe'))->append('old')->close();
        $rename = new RenameColumnTransformer('id', 'key');
        $second = new RenameColumnTransformer('key', 'id');

        $task = StagedSteps::admit(
            [$rename, to_floe($this->root->suffix('/out/part-{part}.floe'))->saveMode(SaveMode::Ignore), $second],
            [],
            'r1',
            1,
            null,
        )->forTask(0);

        static::assertSame([$rename, $second], $task->steps);
    }

    public function test_a_reject_loader_that_was_not_staged_gives_the_task_no_loader_of_its_own(): void
    {
        $reader = from_floe($this->root->suffix('/orders.floe'))
            ->withSchema(schema(int_schema('id')))
            ->reader()
            ->withCorruptedRecords(to_floe($this->root->suffix('/rejects/{part}.floe')));

        static::assertNull(StagedSteps::admit([], [], 'r1', 2, null)->rejectsForTask($reader, 1));
    }

    public function test_a_reader_that_routes_no_records_gives_the_task_no_loader_of_its_own(): void
    {
        $reader = from_floe($this->root->suffix('/in.floe'))->withSchema(schema(int_schema('id')))->reader();

        static::assertNull(StagedSteps::admit([], [], 'r1', 2, null)->rejectsForTask($reader, 1));
    }

    public function test_a_task_gets_its_staged_copy_of_the_reject_loader(): void
    {
        $rejects = to_floe($this->root->suffix('/rejects/{part}.floe'));
        $reader = from_floe($this->root->suffix('/orders.floe'))
            ->withSchema(schema(int_schema('id')))
            ->reader()
            ->withCorruptedRecords($rejects);

        $staged = StagedSteps::admit([], [], 'r1', 2, null)->withRejects($reader, 'r1', 2);

        static::assertEquals($rejects->inTask(new Part(1, 2, 'r1', false)), $staged?->rejectsForTask($reader, 1));
    }

    public function test_a_reject_loader_whose_save_mode_drops_the_write_keeps_the_read_in_this_process(): void
    {
        native_local_filesystem()->writeTo($this->root->suffix('/rejects/00009.floe'))->append('old')->close();

        static::assertNull(StagedSteps::admit([], [], 'r1', 1, null)->withRejects(
            from_floe($this->root->suffix('/orders.floe'))
                ->withSchema(schema(int_schema('id')))
                ->reader()
                ->withCorruptedRecords(
                    to_floe($this->root->suffix('/rejects/{part}.floe'))->saveMode(SaveMode::Ignore),
                ),
            'r1',
            1,
        ));
    }

    public function test_a_reader_without_a_reject_loader_gives_the_task_no_loader_of_its_own(): void
    {
        $reader = from_floe($this->root->suffix('/orders.floe'))->withSchema(schema(int_schema('id')))->reader();
        $staged = StagedSteps::admit([], [], 'r1', 2, null)->withRejects($reader, 'r1', 2);

        static::assertNull($staged?->rejectsForTask($reader, 1));
    }

    public function test_discard_removes_what_a_task_routed(): void
    {
        $rejects = to_floe($this->root->suffix('/rejects/{part}.floe'));
        $staged = StagedSteps::admit([], [], 'r1', 1, null)->withRejects(
            from_floe($this->root->suffix('/orders.floe'))
                ->withSchema(schema(int_schema('id')))
                ->reader()
                ->withCorruptedRecords($rejects),
            'r1',
            1,
        );
        static::assertNotNull($staged);

        StagedWrites::write($rejects->inTask(new Part(0, 1, 'r1', false)));
        $staged->discard();

        static::assertSame([], WrittenFiles::under($this->root->suffix('/rejects')));
    }

    public function test_each_task_keys_the_write_stage_by_its_own_loader(): void
    {
        $loader = to_floe($this->root->suffix('/out/part-{part}.floe'));
        $write = new RecordingProgress();
        /** @var SplObjectStorage<Loader, Progress> $writes */
        $writes = new SplObjectStorage();
        $writes->offsetSet($loader, $write);

        $task = StagedSteps::admit([$loader], [], 'r1', 2, null, $writes)->forTask(1);
        $taskLoader = $task->steps[0];

        static::assertNotSame($loader, $taskLoader);
        static::assertInstanceOf(Loader::class, $taskLoader);
        static::assertSame(
            $write,
            $task->writes?->offsetExists($taskLoader) ? $task->writes->offsetGet($taskLoader) : null,
        );
        static::assertFalse($task->writes?->offsetExists($loader) ?? false);
    }
}
