<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Operators\GroupBy;

use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\PivotedTableMother;
use Flow\ETL\Values\BatchSize;
use Flow\ETL\Values\Rows;
use Flow\Types\Exception\InvalidTypeException;

use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\config;
use function Flow\ETL\DSL\count;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\min;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\sum;
use function iterator_to_array;

final class PivotedTableTest extends FlowTestCase
{
    public function test_a_float_pivot_value_is_refused(): void
    {
        $table = PivotedTableMother::boundTo(PivotedTableMother::floatCountrySchema(), sum(ref('amount')), 'USA');

        $this->expectException(InvalidTypeException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "integer|string", got "float".');

        $table->accumulate(array_to_rows([[
            'product' => 'Banana',
            'country' => 1.5,
            'amount' => 10,
        ]], PivotedTableMother::floatCountrySchema()), flow_context(config())->backend());
    }

    public function test_accumulators_do_not_share_state(): void
    {
        $table = PivotedTableMother::of(count(), 'USA', 'PL');

        $table->accumulate(array_to_rows([
            ['product' => 'Banana', 'country' => 'USA', 'amount' => 10],
            ['product' => 'Banana', 'country' => 'PL', 'amount' => 20],
            ['product' => 'Banana', 'country' => 'USA', 'amount' => 5],
        ], PivotedTableMother::schema()), flow_context(config())->backend());

        /** @var list<Rows> $batches */
        $batches = iterator_to_array($table->flush(new BatchSize(1000), flow_context(config())->backend()));

        static::assertSame([['product' => 'Banana', 'USA' => 2, 'PL' => 1]], $batches[0]->toArray());
    }

    public function test_it_accumulates_rows_of_the_same_key_across_batches(): void
    {
        $table = PivotedTableMother::of(sum(ref('amount')), 'USA', 'PL');

        $table->accumulate(array_to_rows([
            ['product' => 'Banana', 'country' => 'USA', 'amount' => 10],
            ['product' => 'Banana', 'country' => 'PL', 'amount' => 20],
        ], PivotedTableMother::schema()), flow_context(config())->backend());
        $table->accumulate(array_to_rows([[
            'product' => 'Banana',
            'country' => 'USA',
            'amount' => 5,
        ]], PivotedTableMother::schema()), flow_context(config())->backend());

        /** @var list<Rows> $batches */
        $batches = iterator_to_array($table->flush(new BatchSize(1000), flow_context(config())->backend()));

        static::assertCount(1, $batches);
        static::assertSame([['product' => 'Banana', 'USA' => 15.0, 'PL' => 20.0]], $batches[0]->toArray());
    }

    public function test_a_pivot_value_never_seen_becomes_null(): void
    {
        $table = PivotedTableMother::of(sum(ref('amount')), 'USA', 'PL');

        $table->accumulate(array_to_rows([[
            'product' => 'Banana',
            'country' => 'USA',
            'amount' => 10,
        ]], PivotedTableMother::schema()), flow_context(config())->backend());

        /** @var list<Rows> $batches */
        $batches = iterator_to_array($table->flush(new BatchSize(1000), flow_context(config())->backend()));

        static::assertSame([['product' => 'Banana', 'USA' => 10.0, 'PL' => null]], $batches[0]->toArray());
    }

    public function test_a_null_pivot_value_keeps_the_group_row_and_feeds_no_column(): void
    {
        $input = PivotedTableMother::schema(nullableCountry: true);
        $table = PivotedTableMother::boundTo($input, sum(ref('amount')), 'USA');

        $table->accumulate(array_to_rows([[
            'product' => 'Banana',
            'country' => null,
            'amount' => 10,
        ]], $input), flow_context(config())->backend());

        /** @var list<Rows> $batches */
        $batches = iterator_to_array($table->flush(new BatchSize(1000), flow_context(config())->backend()));

        static::assertSame([['product' => 'Banana', 'USA' => null]], $batches[0]->toArray());
    }

    public function test_a_pivot_value_outside_the_declared_values_is_discarded(): void
    {
        $table = PivotedTableMother::of(sum(ref('amount')), 'USA');

        $table->accumulate(array_to_rows([
            ['product' => 'Banana', 'country' => 'USA', 'amount' => 30],
            ['product' => 'Banana', 'country' => 'DE', 'amount' => 99],
        ], PivotedTableMother::schema()), flow_context(config())->backend());

        /** @var list<Rows> $batches */
        $batches = iterator_to_array($table->flush(new BatchSize(1000), flow_context(config())->backend()));

        // the declared pivot values define the output; an undeclared one accumulates and is then dropped
        static::assertSame([['product' => 'Banana', 'USA' => 30.0]], $batches[0]->toArray());
    }

    public function test_it_splits_the_flushed_rows_into_batches_of_the_requested_size(): void
    {
        $table = PivotedTableMother::of(sum(ref('amount')), 'USA');

        $table->accumulate(array_to_rows([
            ['product' => 'Banana', 'country' => 'USA', 'amount' => 10],
            ['product' => 'Apple', 'country' => 'USA', 'amount' => 20],
            ['product' => 'Cherry', 'country' => 'USA', 'amount' => 30],
        ], PivotedTableMother::schema()), flow_context(config())->backend());

        static::assertSame(
            [2, 1],
            array_map(
                static fn(Rows $batch): int => $batch->count(),
                iterator_to_array($table->flush(new BatchSize(2), flow_context(config())->backend())),
            ),
        );
    }

    public function test_flushing_without_accumulating_yields_nothing(): void
    {
        static::assertSame(
            [],
            iterator_to_array(PivotedTableMother::of(sum(ref('amount')), 'USA')->flush(
                new BatchSize(1000),
                flow_context(config())->backend(),
            )),
        );
    }

    public function test_an_argument_typed_aggregate_keeps_its_resolved_column_type(): void
    {
        $table = PivotedTableMother::of(min(ref('amount')), 'USA');

        $table->accumulate(array_to_rows([
            ['product' => 'Banana', 'country' => 'USA', 'amount' => 30],
            ['product' => 'Banana', 'country' => 'USA', 'amount' => 10],
        ], PivotedTableMother::schema()), flow_context(config())->backend());

        /** @var list<Rows> $batches */
        $batches = iterator_to_array($table->flush(new BatchSize(1000), flow_context(config())->backend()));

        static::assertSame([['product' => 'Banana', 'USA' => 10]], $batches[0]->toArray());
        static::assertSame('integer', $batches[0]->schema()->get('USA')->type()->toString());
    }

    public function test_a_key_first_seen_in_a_later_batch_becomes_its_own_group(): void
    {
        $table = PivotedTableMother::of(sum(ref('amount')), 'USA');

        $table->accumulate(array_to_rows([[
            'product' => 'Banana',
            'country' => 'USA',
            'amount' => 10,
        ]], PivotedTableMother::schema()), flow_context(config())->backend());
        $table->accumulate(array_to_rows([[
            'product' => 'Apple',
            'country' => 'USA',
            'amount' => 20,
        ]], PivotedTableMother::schema()), flow_context(config())->backend());

        /** @var list<Rows> $batches */
        $batches = iterator_to_array($table->flush(new BatchSize(1000), flow_context(config())->backend()));

        static::assertSame(
            [['product' => 'Banana', 'USA' => 10.0], ['product' => 'Apple', 'USA' => 20.0]],
            $batches[0]->toArray(),
        );
    }

    public function test_a_null_pivot_value_does_not_stop_the_rows_after_it(): void
    {
        $input = PivotedTableMother::schema(nullableCountry: true);
        $table = PivotedTableMother::boundTo($input, sum(ref('amount')), 'USA');

        $table->accumulate(array_to_rows([
            ['product' => 'Banana', 'country' => null, 'amount' => 5],
            ['product' => 'Banana', 'country' => 'USA', 'amount' => 10],
        ], $input), flow_context(config())->backend());

        /** @var list<Rows> $batches */
        $batches = iterator_to_array($table->flush(new BatchSize(1000), flow_context(config())->backend()));

        static::assertSame([['product' => 'Banana', 'USA' => 10.0]], $batches[0]->toArray());
    }
}
