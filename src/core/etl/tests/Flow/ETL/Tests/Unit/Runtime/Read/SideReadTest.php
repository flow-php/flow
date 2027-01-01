<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Read;

use DOMDocument;
use Flow\ETL\Foundation\Describe\Json;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\IO\Loader\File\Part;
use Flow\ETL\Operators\Transformer\RenameColumnTransformer;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Runtime\Read\SideRead;
use Flow\ETL\Runtime\Read\StagedSteps;
use Flow\ETL\Runtime\Task\HandBack;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\PipelineTasks;
use Flow\ETL\Tests\Context\ReaderRoundTrip;
use Flow\ETL\Tests\Double\FixedSplitsExtractor;
use Flow\ETL\Tests\Double\RecordingSplittableExtractor;
use Flow\ETL\Tests\Double\UndescribedSplit;
use Flow\Filesystem\Path;
use LogicException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;
use function Flow\Types\DSL\type_array;
use function range;
use function sprintf;
use function str_contains;
use function str_replace;

final class SideReadTest extends TestCase
{
    public Path $root;

    public static function floe(Path $file): SideRead
    {
        return (
            SideRead::of(
                from_floe($file),
                new Criteria(),
                new PipelineSteps(),
                new VoidProgress(),
            ) ?? throw new LogicException('A Floe read describes')
        );
    }

    protected function setUp(): void
    {
        $this->root = ReaderRoundTrip::scratch('right-read');
        FloeFilesContext::writeFiles(native_local_filesystem(), [
            $this->root->suffix('/in.floe')->uri() => array_to_rows([
                ['id' => 1],
                ['id' => 2],
            ], schema(int_schema('id'))),
        ]);
    }

    protected function tearDown(): void
    {
        native_local_filesystem()->rm($this->root);
    }

    public function test_a_describable_reader_reads_the_source_through_its_reader(): void
    {
        $extractor = from_floe($this->root->suffix('/in.floe'));

        $read = SideRead::of($extractor, new Criteria(), new PipelineSteps(), new VoidProgress());

        static::assertSame($extractor, $read?->source);
        static::assertEquals($extractor->reader(), $read->reader);
    }

    public function test_a_reader_that_does_not_describe_cannot_cross(): void
    {
        static::assertNull(SideRead::of(
            new RecordingSplittableExtractor(schema(int_schema('id')), []),
            new Criteria(),
            new PipelineSteps(),
            new VoidProgress(),
        ));
    }

    public function test_a_pushed_conjunct_that_does_not_describe_cannot_cross(): void
    {
        $extractor = from_floe($this->root->suffix('/in.floe'));

        static::assertNull(SideRead::of(
            $extractor,
            new Criteria(conjuncts: [ref('id')->equals(lit(new DOMDocument()))]),
            new PipelineSteps(),
            new VoidProgress(),
        ));
        static::assertNotNull(SideRead::of(
            $extractor,
            new Criteria(conjuncts: [ref('id')->equals(lit(1))]),
            new PipelineSteps(),
            new VoidProgress(),
        ));
    }

    public function test_splits_answers_the_file_splits_or_null_when_one_is_not_a_file_split(): void
    {
        $reader = from_floe($this->root->suffix('/in.floe'))->reader();
        $splits = [
            new FileSplit($this->root->suffix('/in.floe'), 0, 4),
            new FileSplit($this->root->suffix('/in.floe'), 4, 4),
        ];

        static::assertSame(
            $splits,
            new SideRead(
                new FixedSplitsExtractor($reader, $splits),
                $reader,
                new Criteria(),
                new PipelineSteps(),
                new VoidProgress(),
            )->splits(4),
        );
        static::assertNull(new SideRead(
            new FixedSplitsExtractor($reader, [$splits[0], new UndescribedSplit()]),
            $reader,
            new Criteria(),
            new PipelineSteps(),
            new VoidProgress(),
        )->splits(4));
    }

    public function test_one_task_per_split_from_the_offset_with_the_loader_writing_as_that_task(): void
    {
        $loader = to_floe($this->root->suffix('/out/part-{part}.floe'));
        $splits = [
            new FileSplit($this->root->suffix('/in.floe'), 0, 4),
            new FileSplit($this->root->suffix('/in.floe'), 4, 2),
        ];

        $tasks = self::floe($this->root->suffix('/in.floe'))
            ->tasks(
                0,
                $splits,
                StagedSteps::admit([new RenameColumnTransformer('id', 'key'), $loader], [], 'r1', 2, null),
                [new HandBack('out-0'), new HandBack('out-1')],
                null,
                new MemoryRowsStorage(),
                5,
            );

        static::assertSame([5, 6], [$tasks[0]->index, $tasks[1]->index]);

        foreach ($tasks as $position => $task) {
            $data = type_array()->assert(
                type_array()->assert(type_array()->assert(Json::decode($task->envelope))['handler'])['data'],
            );
            $steps = type_array()->assert($data['steps']);
            $shipped = type_array()->assert(type_array()->assert($steps[1])['data']);

            static::assertSame(RenameColumnTransformer::class, type_array()->assert($steps[0])['class']);
            static::assertSame($loader->destination()->normalize(), $shipped['path']);
            static::assertSame(new Part($position, 2, 'r1', false)->normalize(), $shipped['task']);
            static::assertCount(2, $steps);
            static::assertSame(
                $splits[$position]->describe()->normalize(),
                type_array()->assert(type_array()->assert($data['input'])['data'])['split'],
            );
            static::assertSame(['bucket' => 'out-' . $position], type_array()->assert($data['output'])['data']);
        }
    }

    #[TestWith([2])]
    #[TestWith([20])]
    public function test_no_task_envelope_carries_a_path_other_than_its_own_splits(int $files): void
    {
        $paths = array_map(
            function (int $file): Path {
                $path = $this->root->suffix(sprintf('/list-%02d.floe', $file));
                FloeFilesContext::writeFiles(native_local_filesystem(), [
                    $path->uri() => array_to_rows([['id' => $file]], schema(int_schema('id'))),
                ]);

                return $path;
            },
            range(1, $files),
        );
        $splits = array_map(static fn(Path $path): FileSplit => new FileSplit($path, 0, null), $paths);

        $tasks = (SideRead::of(
            from_floe($paths),
            new Criteria(),
            new PipelineSteps(),
            new VoidProgress(),
        ) ?? throw new LogicException('A Floe read describes'))->tasks(
            0,
            $splits,
            StagedSteps::admit([], [], 'r1', $files, null),
            array_map(static fn(int $task): HandBack => new HandBack('out-' . $task), range(0, $files - 1)),
            null,
            new MemoryRowsStorage(),
            0,
        );

        foreach ($tasks as $position => $task) {
            $envelope = str_replace('\\/', '/', $task->envelope);

            foreach ($paths as $index => $path) {
                static::assertSame(
                    $index === $position,
                    str_contains($envelope, $path->path()),
                    sprintf('task %d and %s', $position, $path->path()),
                );
            }
        }
    }

    public function test_each_task_reads_the_pushed_columns(): void
    {
        $tasks = (SideRead::of(
            from_floe($this->root->suffix('/in.floe')),
            new Criteria(columns: ['id']),
            new PipelineSteps(),
            new VoidProgress(),
        ) ?? throw new LogicException('A Floe read describes'))->tasks(
            0,
            [new FileSplit($this->root->suffix('/in.floe'), 0, null)],
            StagedSteps::admit([], [], 'r1', 1, null),
            [new HandBack('out-0')],
            null,
            new MemoryRowsStorage(),
            0,
        );

        $data = type_array()->assert(
            type_array()->assert(type_array()->assert(Json::decode($tasks[0]->envelope))['handler'])['data'],
        );

        static::assertSame(['id'], type_array()->assert(type_array()->assert($data['input'])['data'])['columns']);
    }

    public function test_the_map_processors_run_between_the_steps_and_the_swapped_steps_after_them(): void
    {
        $loader = to_floe($this->root->suffix('/out/part-{part}.floe'));
        $shuffle = PipelineTasks::oddShuffle();

        $data = type_array()->assert(
            type_array()->assert(
                type_array()->assert(Json::decode(self::floe($this->root->suffix('/in.floe'))
                    ->tasks(
                        0,
                        [new FileSplit($this->root->suffix('/in.floe'), 0, null)],
                        StagedSteps::admit([new RenameColumnTransformer('id', 'key')], [$loader], 'r1', 1, null),
                        [new HandBack(null)],
                        $shuffle,
                        new MemoryRowsStorage(),
                        0,
                    )[0]->envelope))['handler'],
            )['data'],
        );
        $steps = type_array()->assert($data['steps']);

        static::assertSame([RenameColumnTransformer::class, $shuffle->map[0]::class, $loader::class], [
            type_array()->assert($steps[0])['class'],
            type_array()->assert($steps[1])['class'],
            type_array()->assert($steps[2])['class'],
        ]);
        static::assertSame(
            new Part(0, 1, 'r1', false)->normalize(),
            type_array()->assert(type_array()->assert($steps[2])['data'])['task'],
        );
    }
}
