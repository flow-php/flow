<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Task;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Runtime\Task\HandBack;
use Flow\ETL\Runtime\Task\TaskCounts;
use Flow\ETL\Storage\MemoryRowsStorage;
use Flow\ETL\Tests\Context\GroupByContext;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Values\Column\PhpBackend;
use PHPUnit\Framework\TestCase;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function iterator_to_array;

final class HandBackTest extends TestCase
{
    public function test_the_rows_go_to_the_bucket(): void
    {
        $storage = new MemoryRowsStorage();
        $output = new HandBack('read-r-3');

        static::assertSame(
            [],
            $output->write(
                GroupByContext::batches(
                    array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))),
                    array_to_rows([['id' => 3]], schema(int_schema('id'))),
                ),
                $storage,
                new PhpBackend(),
            ),
        );
        static::assertSame(['read-r-3'], $output->ids());
        static::assertSame(
            [['id' => 1], ['id' => 2], ['id' => 3]],
            RowsStorageContext::rows($storage->get('read-r-3')),
        );
    }

    public function test_no_bucket_hands_nothing_back(): void
    {
        $output = new HandBack(null);

        static::assertSame(
            [],
            $output->write(
                GroupByContext::batches(array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id')))),
                new MemoryRowsStorage(),
                new PhpBackend(),
            ),
        );
        static::assertSame([], $output->ids());
    }

    public function test_describe_round_trips(): void
    {
        $description = new HandBack('read-r-1')->describe();

        static::assertNotNull($description);
        static::assertSame(['read-r-1'], new Rebuild()->of($description->normalize(), HandBack::class)->ids());
    }

    public function test_collect_yields_the_bucket_then_removes_it(): void
    {
        $storage = new MemoryRowsStorage();
        $storage->append('b-0', array_to_rows([['id' => 1]], schema(int_schema('id'))));
        $storage->append('b-0', array_to_rows([['id' => 2]], schema(int_schema('id'))));
        $storage->close('b-0');
        $collected = new HandBack('b-0')->collect(
            [],
            new TaskCounts(2, true, 2, false),
            $storage,
            new PhpBackend(),
            null,
        );

        static::assertSame([['id' => 1], ['id' => 2]], RowsStorageContext::rows($collected));
        static::assertFalse($collected->getReturn());
        static::assertSame([], RowsStorageContext::rows($storage->get('b-0')));
    }

    public function test_collect_without_a_bucket_yields_the_count_alone(): void
    {
        $collected = new HandBack(null)->collect(
            [],
            new TaskCounts(3, true, 3, false),
            new MemoryRowsStorage(),
            new PhpBackend(),
            null,
        );

        static::assertSame(3, $collected->current()?->count());
        static::assertSame([], $collected->current()?->schema()->names());
    }

    public function test_collect_without_a_bucket_and_rows_yields_nothing(): void
    {
        $collected = new HandBack(null)->collect(
            [],
            new TaskCounts(0, true, 0, false),
            new MemoryRowsStorage(),
            new PhpBackend(),
            null,
        );

        static::assertSame([], iterator_to_array($collected));
        static::assertFalse($collected->getReturn());
    }

    public function test_collect_answers_a_stop(): void
    {
        $storage = new MemoryRowsStorage();
        $storage->append('b-0', array_to_rows([['id' => 1]], schema(int_schema('id'))));
        $storage->append('b-0', array_to_rows([['id' => 2]], schema(int_schema('id'))));
        $storage->close('b-0');
        $collected = new HandBack('b-0')->collect(
            [],
            new TaskCounts(2, true, 2, false),
            $storage,
            new PhpBackend(),
            null,
        );

        $collected->current();
        $collected->send(Signal::STOP);

        static::assertTrue($collected->getReturn());
    }

    public function test_collect_without_a_bucket_answers_a_stop(): void
    {
        $collected = new HandBack(null)->collect(
            [],
            new TaskCounts(1, true, 1, false),
            new MemoryRowsStorage(),
            new PhpBackend(),
            null,
        );

        $collected->current();
        $collected->send(Signal::STOP);

        static::assertTrue($collected->getReturn());
    }
}
