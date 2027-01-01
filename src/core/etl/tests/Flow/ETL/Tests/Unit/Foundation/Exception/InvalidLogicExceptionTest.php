<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Foundation\Exception;

use Flow\ETL\Foundation\Exception\InvalidLogicException;
use Flow\ETL\Tests\FlowTestCase;

final class InvalidLogicExceptionTest extends FlowTestCase
{
    public function test_named_parameters_fill_the_format_in_order(): void
    {
        static::assertSame(
            'Column "id" has 3 nulls',
            InvalidLogicException::because('Column "%s" has %d nulls', column: 'id', nulls: 3)->getMessage(),
        );
    }

    public function test_cyclic_plan_names_the_operation_and_the_way_out(): void
    {
        static::assertSame(
            'Cannot run this plan: it reads from a DataFrame that reads back from it. A DataFrame is '
            . 'mutable, so join(), select() and withColumn() can add that edge after both frames exist. Break '
            . 'the cycle by reading the nested frame from its own source.',
            InvalidLogicException::cyclicPlanOnRun()->getMessage(),
        );
    }
}
