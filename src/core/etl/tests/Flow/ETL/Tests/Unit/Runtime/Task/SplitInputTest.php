<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\IO\CorruptedRecordsRouter;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Runtime\Task\SplitInput;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Tests\Context\DescribableFixtures;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\ReaderRoundTrip;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Double\FailingReader;
use Flow\Filesystem\Path;
use PHPUnit\Framework\TestCase;
use RuntimeException;

use function array_column;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;
use function Flow\Types\DSL\type_instance_of;
use function range;

final class SplitInputTest extends TestCase
{
    public Path $root;

    protected function setUp(): void
    {
        $this->root = ReaderRoundTrip::scratch('split-input');
        FloeFilesContext::writeSections(native_local_filesystem(), $this->root->uri() . '/a.floe', 4, 5);
    }

    protected function tearDown(): void
    {
        native_local_filesystem()->rm($this->root);
    }

    public function test_the_tasks_of_one_launch_share_its_rebuilt_reader(): void
    {
        $split = new FileSplit($this->root->suffix('/a.floe'), 0, null);
        $launch = DescribeRoundTrip::rebuilt(DescribableFixtures::workerContext()->withReaders([
            from_floe($this->root->suffix('/a.floe'))->reader(),
        ]));

        static::assertSame($launch->reader(0), DescribeRoundTrip::rebuilt(new SplitInput(0, $split))->source($launch));
        static::assertSame(
            DescribeRoundTrip::rebuilt(new SplitInput(0, $split))->source($launch),
            DescribeRoundTrip::rebuilt(new SplitInput(0, $split))->source($launch),
        );
    }

    public function test_a_task_with_its_own_rejects_loader_reads_through_a_copy_of_the_shared_reader(): void
    {
        $rejects = to_floe($this->root->suffix('/rejects-{part}.floe'));
        $launch = DescribeRoundTrip::rebuilt(DescribableFixtures::workerContext()->withReaders([
            from_floe($this->root->suffix('/a.floe'))->reader(),
        ]));
        $own = type_instance_of(CorruptedRecordsRouter::class)->assert(DescribeRoundTrip::rebuilt(
            new SplitInput(0, new FileSplit($this->root->suffix('/a.floe'), 0, null), $rejects),
        )->source($launch));

        static::assertNotSame($launch->reader(0), $own);
        static::assertEquals(
            $rejects->describe()?->normalize(),
            $own->corruptedRecordsLoader()?->describe()?->normalize(),
        );
        static::assertNull(
            type_instance_of(CorruptedRecordsRouter::class)->assert($launch->reader(0))->corruptedRecordsLoader(),
        );
    }

    public function test_a_split_with_its_own_rejects_loader_refuses_a_reader_that_does_not_route_records(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'A split with its own corrupted-records loader needs a reader that routes them',
        );

        new SplitInput(
            0,
            new FileSplit($this->root->suffix('/a.floe'), 0, null),
            to_floe($this->root->suffix('/rejects/{part}.floe')),
        )->source(WorkerContext::readOnly()->withReaders([
            new FailingReader(from_floe($this->root->suffix('/a.floe'))->reader(), 2, 'a.floe'),
        ]));
    }

    public function test_rows_read_the_split_with_the_pushed_limit_and_conjuncts(): void
    {
        $rows = new SplitInput(0, new FileSplit($this->root->suffix('/a.floe'), 0, null), null, 3, [ref(
            'id',
        )->greaterThan(lit(
            10,
        ))])->rows(new MemoryRowsStorage(), flow_context(), WorkerContext::readOnly()->withReaders([from_floe($this->root->suffix('/a.floe'))->reader()]));

        static::assertSame([11, 12, 13], array_column(RowsStorageContext::rows($rows), 'id'));
        static::assertNull($rows->getReturn());
    }

    public function test_a_read_failure_ends_the_rows_with_its_class_and_output(): void
    {
        $rows = new SplitInput(0, new FileSplit($this->root->suffix('/a.floe'), 0, null))->rows(
            new MemoryRowsStorage(),
            flow_context(),
            WorkerContext::readOnly()->withReaders([
                new FailingReader(from_floe($this->root->suffix('/a.floe'))->withBatchSize(5)->reader(), 2, 'a.floe'),
            ]),
        );

        static::assertSame(range(1, 10), array_column(RowsStorageContext::rows($rows), 'id'));
        static::assertSame(RuntimeException::class, $rows->getReturn()['class'] ?? null);
        static::assertStringContainsString('reader failed', $rows->getReturn()['output'] ?? '');
    }

    public function test_a_stop_ends_the_read(): void
    {
        $rows = new SplitInput(0, new FileSplit($this->root->suffix('/a.floe'), 0, null))->rows(
            new MemoryRowsStorage(),
            flow_context(),
            WorkerContext::readOnly()->withReaders([from_floe($this->root->suffix('/a.floe'))
                ->withBatchSize(5)
                ->reader()]),
        );

        $rows->current();
        $rows->send(Signal::STOP);

        static::assertFalse($rows->valid());
        static::assertNull($rows->getReturn());
    }

    public function test_it_reads_no_bucket(): void
    {
        static::assertSame([], new SplitInput(0, new FileSplit($this->root->suffix('/a.floe'), 0, null))->ids());
    }

    public function test_describe_round_trips(): void
    {
        $input = new SplitInput(
            0,
            new FileSplit($this->root->suffix('/a.floe'), 0, null),
            to_floe($this->root->suffix('/rejects/{part}.floe')),
            3,
            [ref('id')->greaterThan(lit(10))],
            ['id'],
        );

        static::assertEquals($input->describe(), DescribeRoundTrip::rebuilt($input)->describe());
        static::assertSame(['id'], $input->describe()?->data['columns'] ?? null);
    }

    public function test_a_rebuilt_input_reads_at_least_one_row_from_the_first_reader_and_lists_its_conjuncts(): void
    {
        $split = new FileSplit($this->root->suffix('/a.floe'), 0, null);
        $conjunct = ref('id')->greaterThan(lit(10));
        $description = new SplitInput(0, $split, null, 3, [$conjunct])->describe()?->normalize();

        static::assertIsArray($description);

        $description['data']['reader'] = -1;
        $description['data']['limit'] = 0;
        $description['data']['conjuncts'] = [2 => $description['data']['conjuncts'][0] ?? null];

        static::assertEquals(
            new SplitInput(0, $split, null, 1, [$conjunct])->describe(),
            new Rebuild()->of($description, SplitInput::class)->describe(),
        );
    }
}
