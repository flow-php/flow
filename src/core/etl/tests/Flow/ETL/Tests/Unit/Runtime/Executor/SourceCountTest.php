<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Runtime\Executor;

use Flow\ETL\Foundation\Exception\CorruptedRecordException;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Runtime\Executor\SourceCount;
use Flow\ETL\Tests\Context\IdRows;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Rows;
use Generator;

use function iterator_to_array;

final class SourceCountTest extends FlowTestCase
{
    public function test_a_source_never_opened_counts_nothing_and_is_complete(): void
    {
        $read = new SourceCount();

        static::assertSame(0, $read->rows());
        static::assertTrue($read->isComplete());
    }

    public function test_an_open_read_is_not_complete_until_it_closes(): void
    {
        $read = new SourceCount();
        $read->opened(false);
        $read->counted(3);

        static::assertFalse($read->isComplete());

        $read->closed();

        static::assertSame(3, $read->rows());
        static::assertTrue($read->isComplete());
    }

    public function test_every_read_must_close(): void
    {
        $read = new SourceCount();
        $read->opened(false);
        $read->opened(false);
        $read->closed();

        static::assertFalse($read->isComplete());
    }

    public function test_a_narrowed_read_never_makes_the_source_complete(): void
    {
        $read = new SourceCount();
        $read->opened(true);
        $read->closed();
        $read->opened(false);
        $read->closed();

        static::assertFalse($read->isComplete());
    }

    public function test_counts_add_up_across_reads(): void
    {
        $read = new SourceCount();
        $read->counted(2);
        $read->counted(5);

        static::assertSame(7, $read->rows());
    }

    public function test_absorb_takes_over_the_rows_the_open_reads_and_the_narrowing(): void
    {
        $read = new SourceCount();
        $closed = new SourceCount();
        $open = new SourceCount();
        $narrowed = new SourceCount();
        $closed->opened(false);
        $closed->counted(2);
        $closed->closed();
        $open->opened(false);
        $open->counted(3);
        $narrowed->opened(true);
        $narrowed->closed();

        $read->absorb($closed);

        static::assertSame(2, $read->rows());
        static::assertTrue($read->isComplete());

        $read->absorb($open);

        static::assertSame(5, $read->rows());
        static::assertFalse($read->isComplete());

        $read->closed();

        static::assertTrue($read->isComplete());

        $read->absorb($narrowed);

        static::assertFalse($read->isComplete());
    }

    public function test_count_counts_the_batches_and_closes_the_read_once_exhausted(): void
    {
        $read = new SourceCount();
        $read->opened(false);

        static::assertSame([1, 2, 3], IdRows::ids($read->count(IdRows::batches([1, 2], [3]))));
        static::assertSame(3, $read->rows());
        static::assertTrue($read->isComplete());
    }

    public function test_absorbed_open_reads_add_up(): void
    {
        $read = new SourceCount();
        $first = new SourceCount();
        $second = new SourceCount();
        $first->opened(false);
        $second->opened(false);

        $read->absorb($first);
        $read->absorb($second);
        $read->closed();

        static::assertFalse($read->isComplete());
    }

    public function test_a_stop_reaches_the_source(): void
    {
        $signals = [];
        $source = (
            /** @return Generator<int, Rows, null|Signal, void> */
            static function () use (&$signals): Generator {
                foreach (IdRows::batches([1]) as $rows) {
                    $signals[] = yield $rows;
                }
            }
        )();
        $read = new SourceCount();
        $read->opened(false);
        $counted = $read->count($source);

        $counted->current();
        $counted->send(Signal::STOP);

        static::assertSame([Signal::STOP], $signals);
    }

    public function test_a_stop_ends_the_count_and_leaves_the_read_open(): void
    {
        $read = new SourceCount();
        $read->opened(false);
        $counted = $read->count(IdRows::batches([1, 2], [3]));

        $counted->current();
        $counted->send(Signal::STOP);

        static::assertFalse($counted->valid());
        static::assertSame(2, $read->rows());
        static::assertFalse($read->isComplete());
    }

    public function test_a_corrupted_record_passes_through_and_counts_no_rows(): void
    {
        $read = new SourceCount();
        $read->opened(false);
        $corrupted = new CorruptedRecordException('file:///a.csv', 4, 2, 'reason', 'x');
        /** @var Generator<int, CorruptedRecordException|Rows, null|Signal, void> $batches */
        $batches = (static function () use ($corrupted) {
            yield $corrupted;
            yield from IdRows::batches([1, 2]);
        })();

        $counted = iterator_to_array($read->count($batches), false);

        static::assertSame($corrupted, $counted[0]);
        static::assertSame(2, $read->rows());
        static::assertTrue($read->isComplete());
    }
}
