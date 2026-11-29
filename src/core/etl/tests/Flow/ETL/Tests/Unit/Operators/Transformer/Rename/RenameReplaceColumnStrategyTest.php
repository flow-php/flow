<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Operators\Transformer\Rename;

use Flow\ETL\Operators\Transformer\Rename\RenameReplaceColumnStrategy;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;

final class RenameReplaceColumnStrategyTest extends FlowTestCase
{
    public function test_every_column_whose_name_contains_the_search_is_renamed(): void
    {
        static::assertSame(
            ['a_b' => 'a-b', 'c_d' => 'c-d'],
            (new RenameReplaceColumnStrategy('_', '-'))->renames(schema(
                int_schema('a_b'),
                int_schema('id'),
                int_schema('c_d'),
            )),
        );
    }
}
