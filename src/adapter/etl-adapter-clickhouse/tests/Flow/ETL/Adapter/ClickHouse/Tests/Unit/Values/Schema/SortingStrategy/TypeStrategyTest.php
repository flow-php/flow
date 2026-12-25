<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\Values\Schema\SortingStrategy;

use Flow\ClickHouse\Schema\TypesMap;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;
use Flow\Types\Type\Native\IntegerType;
use PHPUnit\Framework\TestCase;

use function array_keys;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_schema_sort_by_type;
use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\definition_from_type;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Types\DSL\type_numeric_string;

final class TypeStrategyTest extends TestCase
{
    public function test_groups_by_type_then_name(): void
    {
        static::assertSame(
            ['active', 'amount', 'count', 'label'],
            array_keys(
                schema(str_schema('label'), int_schema('count'), bool_schema('active'), int_schema('amount'))
                    ->sort(clickhouse_schema_sort_by_type())
                    ->definitions(),
            ),
        );
    }

    public function test_keys_come_first_by_position(): void
    {
        static::assertSame(
            ['z', 'a', 'active'],
            array_keys(
                schema(
                    bool_schema('active'),
                    int_schema('a', metadata: ClickHouseMetadata::sortingKey(1)),
                    str_schema('z', metadata: ClickHouseMetadata::sortingKey(0)),
                )
                    ->sort(clickhouse_schema_sort_by_type())
                    ->definitions(),
            ),
        );
    }

    public function test_keys_without_a_position_keep_their_order(): void
    {
        static::assertSame(
            ['z', 'a', 'active'],
            array_keys(
                schema(
                    bool_schema('active'),
                    str_schema('z', metadata: ClickHouseMetadata::primaryKey()),
                    int_schema('a', metadata: ClickHouseMetadata::primaryKey()),
                )
                    ->sort(clickhouse_schema_sort_by_type())
                    ->definitions(),
            ),
        );
    }

    public function test_type_of_the_metadata(): void
    {
        static::assertSame(
            ['b', 'c', 'a'],
            array_keys(
                schema(
                    int_schema('a', metadata: ClickHouseMetadata::type('UInt64')),
                    definition_from_type('b', type_numeric_string(), metadata: ClickHouseMetadata::precision(18)),
                    int_schema('c'),
                )
                    ->sort(clickhouse_schema_sort_by_type())
                    ->definitions(),
            ),
        );
    }

    public function test_type_of_the_types_map(): void
    {
        static::assertSame(
            ['b', 'a'],
            array_keys(
                schema(int_schema('a'), str_schema('b'))
                    ->sort(clickhouse_schema_sort_by_type(new TypesMap(clickHouseTypes: [
                        IntegerType::class => 'UInt64',
                    ])))
                    ->definitions(),
            ),
        );
    }

    public function test_type_without_a_clickhouse_form_comes_last(): void
    {
        static::assertSame(
            ['b', 'a'],
            array_keys(
                schema(definition_from_type('a', type_numeric_string()), str_schema('b'))
                    ->sort(clickhouse_schema_sort_by_type())
                    ->definitions(),
            ),
        );
    }
}
