<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\API\Pipe;

use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\get_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\sum;

final class GetSchemaTest extends FlowTestCase
{
    public function test_get_schema_returns_the_frame_schema(): void
    {
        static::assertEquals(
            schema(int_schema('a', nullable: true)),
            get_schema()(df()->read(from_array([['a' => 1], ['a' => 2]]))),
        );
    }

    public function test_filter_is_not_null_narrows_the_column_to_not_nullable(): void
    {
        static::assertFalse(
            get_schema()(
                df()
                    ->read(from_array(
                        [['id' => 1, 'value' => 10], ['id' => 2, 'value' => null]],
                        schema(int_schema('id'), int_schema('value', nullable: true)),
                    ))
                    ->filter(ref('value')->isNotNull()),
            )->get('value')->isNullable(),
        );
    }

    public function test_filter_not_equals_null_literal_narrows_the_column(): void
    {
        static::assertFalse(
            get_schema()(
                df()
                    ->read(from_array(
                        [['id' => 1, 'value' => 10], ['id' => 2, 'value' => null]],
                        schema(int_schema('id'), int_schema('value', nullable: true)),
                    ))
                    ->filter(ref('value')->notEquals(lit(null))),
            )->get('value')->isNullable(),
        );
    }

    public function test_fetched_rows_schema_equals_the_planned_schema_after_filter(): void
    {
        $filtered = df()
            ->read(from_array(
                [['id' => 1, 'value' => 10], ['id' => 2, 'value' => null], ['id' => 3, 'value' => 30]],
                schema(int_schema('id'), int_schema('value', nullable: true)),
            ))
            ->filter(ref('value')->isNotNull());

        static::assertEquals(schema(int_schema('id'), int_schema('value')), $filtered->schema());
        static::assertEquals(schema(int_schema('id'), int_schema('value')), $filtered->fetch()->schema());
    }

    public function test_grouped_sum_of_a_non_null_column_is_not_nullable(): void
    {
        $grouped = df()
            ->read(from_array(
                [['group' => 'a', 'value' => 10], ['group' => 'a', 'value' => 5], ['group' => 'b', 'value' => 1]],
                schema(str_schema('group'), int_schema('value')),
            ))
            ->groupBy('group')
            ->aggregate(sum(ref('value')));

        static::assertFalse($grouped->schema()->get('value_sum')->isNullable());
        static::assertEquals($grouped->schema(), $grouped->fetch()->schema());
    }

    public function test_grouped_sum_after_is_not_null_filter_is_not_nullable(): void
    {
        $grouped = df()
            ->read(from_array(
                [['group' => 'a', 'value' => 10], ['group' => 'a', 'value' => null], ['group' => 'b', 'value' => 1]],
                schema(str_schema('group'), int_schema('value', nullable: true)),
            ))
            ->filter(ref('value')->isNotNull())
            ->groupBy('group')
            ->aggregate(sum(ref('value')));

        static::assertFalse($grouped->schema()->get('value_sum')->isNullable());
        static::assertEquals($grouped->schema(), $grouped->fetch()->schema());
    }
}
