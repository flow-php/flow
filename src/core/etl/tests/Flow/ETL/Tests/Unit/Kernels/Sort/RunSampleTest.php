<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Kernels\Sort;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Kernels\Sort\RunSample;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\PhpBackend;

use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function range;

final class RunSampleTest extends FlowTestCase
{
    public function test_keeps_every_row_below_the_size(): void
    {
        $sample = new RunSample(10, ['k'], new PhpBackend());

        $sample->add(array_to_rows(
            array_map(static fn(int $k): array => ['k' => $k], range(1, 7)),
            schema(int_schema('k')),
        ));

        static::assertSame(7, $sample->count());
        static::assertSame(range(1, 7), $sample->rows()->reduceToArray('k'));
    }

    public function test_an_empty_batch_adds_nothing(): void
    {
        $sample = new RunSample(10, ['k'], new PhpBackend());
        $sample->add(array_to_rows([], schema(int_schema('k'))));

        static::assertSame(0, $sample->count());
        static::assertTrue($sample->rows()->isEmpty());
    }

    public function test_the_stride_doubles_past_twice_the_size(): void
    {
        $sample = new RunSample(4, ['k'], new PhpBackend());

        foreach ([range(1, 10), range(11, 20), range(21, 30)] as $batch) {
            $sample->add(array_to_rows(array_map(static fn(int $k): array => [
                'k' => $k,
            ], $batch), schema(int_schema('k'))));
        }

        static::assertLessThanOrEqual(8, $sample->count());
        static::assertGreaterThanOrEqual(4, $sample->count());
        static::assertSame([1, 5, 9, 13, 17, 21, 25, 29], $sample->rows()->reduceToArray('k'));
    }

    public function test_keeps_only_key_columns(): void
    {
        $sample = new RunSample(10, ['k'], new PhpBackend());

        $sample->add(array_to_rows(
            [['k' => 1, 'v' => 'a'], ['k' => 2, 'v' => 'b']],
            schema(int_schema('k'), str_schema('v')),
        ));

        static::assertSame(['k'], $sample->rows()->schema()->names());
        static::assertSame([['k' => 1], ['k' => 2]], $sample->rows()->toArray());
    }

    public function test_an_empty_sample_is_empty_rows(): void
    {
        static::assertSame(0, new RunSample(3, ['k'], new PhpBackend())->rows()->count());

        $this->expectException(InvalidArgumentException::class);

        // @mago-expect analysis:invalid-argument
        new RunSample(0, ['k'], new PhpBackend());
    }
}
