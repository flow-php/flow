<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\array_exists;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;

final class ArrayPathExistsTest extends FlowTestCase
{
    public function test_a_null_array_is_null_and_does_not_stop_the_next_row(): void
    {
        static::assertSame(
            [null, true],
            (new FunctionContext(flow_context()))
                ->column(
                    array_exists(ref('array'), 'a'),
                    [['array' => null], ['array' => ['a' => 1]]],
                    schema(map_schema('array', type_map(type_string(), type_integer()), nullable: true)),
                )
                ->values(),
        );
    }
}
