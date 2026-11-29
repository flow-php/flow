<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Values\Schema\SortingStrategy;

use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Schema\SortingStrategy\TypeStrategy;
use Flow\ETL\Values\Schema\SortingStrategy\TypeStrategy\TypePriorities;
use Flow\ETL\Values\SortOrder;

use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\str_schema;

final class TypeStrategyTest extends FlowTestCase
{
    public function test_descending_order_reverses_the_ascending_one(): void
    {
        $ascending = (new TypeStrategy())->compare(int_schema('a'), str_schema('b'));

        static::assertNotSame(0, $ascending);
        static::assertSame(-$ascending, (new TypeStrategy(new TypePriorities(), SortOrder::DESC))->compare(
            int_schema('a'),
            str_schema('b'),
        ));
    }
}
