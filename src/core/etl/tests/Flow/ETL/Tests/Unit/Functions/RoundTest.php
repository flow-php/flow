<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\EvaluationException;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\Round;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;

final class RoundTest extends FlowTestCase
{
    public function test_round_float(): void
    {
        static::assertEquals(10.12, new FunctionContext(flow_context())->eval(
            ref('float')->round(lit(2)),
            ['float' => 10.123],
            schema(float_schema('float')),
        ));

        static::assertIsFloat(new FunctionContext(flow_context())->eval(
            ref('float')->round(lit(2)),
            ['float' => 10.123],
            schema(float_schema('float')),
        ));
    }

    public function test_round_with_precision_0(): void
    {
        static::assertSame(10.0, new FunctionContext(flow_context())->eval(
            ref('float')->round(lit(0)),
            ['float' => 10.123],
            schema(float_schema('float')),
        ));
    }

    public function test_constructor_default_matches_the_dsl_default(): void
    {
        static::assertSame(
            round(10.12345, 2),
            new FunctionContext(flow_context())->eval(
                new Round(ref('float')),
                ['float' => 10.12345],
                schema(float_schema('float')),
            ),
        );
        static::assertSame(
            round(10.12345, 2),
            new FunctionContext(flow_context())->eval(
                ref('float')->round(),
                ['float' => 10.12345],
                schema(float_schema('float')),
            ),
        );
    }

    public function test_half_odd_is_the_last_known_mode(): void
    {
        static::assertSame(3.0, new FunctionContext(flow_context())->eval(
            lit(2.5)->round(lit(0), lit(PHP_ROUND_HALF_ODD)),
            [],
            schema(),
        ));
    }

    public function test_an_unknown_mode_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Round mode 9 is unknown, use PHP_ROUND_HALF_UP (1), PHP_ROUND_HALF_DOWN (2), PHP_ROUND_HALF_EVEN (3) or PHP_ROUND_HALF_ODD (4)',
        );

        new FunctionContext(flow_context())->eval(lit(2.5)->round(lit(0), lit(9)), [], schema());
    }

    public function test_round_on_null(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Round function requires non-null values');

        new FunctionContext(flow_context())->eval(
            ref('float')->round(lit(2)),
            ['float' => null],
            schema(float_schema('float', nullable: true)),
        );
    }

    public function test_a_null_precision_is_refused(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIsOrContains('Round function requires non-null values (row 0)');

        new FunctionContext(flow_context())->eval(
            ref('value')->round(ref('precision')),
            ['value' => 1.25, 'precision' => null],
            schema(float_schema('value'), int_schema('precision', nullable: true)),
        );
    }
}
