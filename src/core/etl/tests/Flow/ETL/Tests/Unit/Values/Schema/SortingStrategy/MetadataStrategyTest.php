<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Values\Schema\SortingStrategy;

use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Schema\Definitions;
use Flow\ETL\Values\Schema\Metadata;
use Flow\ETL\Values\Schema\SortingStrategy\MetadataStrategy;

use function Flow\Types\DSL\type_integer;

final class MetadataStrategyTest extends FlowTestCase
{
    public function test_equal_metadata_values_order_by_name(): void
    {
        static::assertSame(1, (new MetadataStrategy('k'))->compare(
            Definitions::of('b', type_integer(), metadata: Metadata::fromArray(['k' => 1])),
            Definitions::of('a', type_integer(), metadata: Metadata::fromArray(['k' => 1])),
        ));
    }

    public function test_orders_by_the_metadata_value_then_by_name_and_puts_columns_without_it_last(): void
    {
        $strategy = new MetadataStrategy('k');

        static::assertSame([-1, -1, -1, 1], [
            $strategy->compare(
                Definitions::of('b', type_integer(), metadata: Metadata::fromArray(['k' => 1])),
                Definitions::of('a', type_integer(), metadata: Metadata::fromArray(['k' => 2])),
            ),
            $strategy->compare(
                Definitions::of('a', type_integer(), metadata: Metadata::fromArray(['k' => 1])),
                Definitions::of('b', type_integer(), metadata: Metadata::fromArray(['k' => 1])),
            ),
            $strategy->compare(
                Definitions::of('b', type_integer(), metadata: Metadata::fromArray(['k' => 1])),
                Definitions::of('a', type_integer()),
            ),
            $strategy->compare(
                Definitions::of('a', type_integer()),
                Definitions::of('b', type_integer(), metadata: Metadata::fromArray(['k' => 1])),
            ),
        ]);
    }
}
