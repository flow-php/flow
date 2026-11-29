<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;

final class IsNotNumericTest extends FlowTestCase
{
    public function test_a_null_row_does_not_stop_later_rows(): void
    {
        $rows = array_to_rows([['str' => null], ['str' => 'a']], schema(str_schema('str', nullable: true)));

        static::assertSame(
            [null, true],
            (new ReferenceResolver())
                ->resolve(ref('str')->isNotNumeric(), $rows->schema())
                ->eval($rows, flow_context()->backend())
                ->values(),
        );
    }
}
