<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\EvaluationException;
use Flow\ETL\Tests\Context\BackendsContext;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\Backend;
use Flow\Types\Exception\InvalidTypeException;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\Types\DSL\type_float;

final class MinusTest extends FlowTestCase
{
    public function test_exact_keeps_decimal_arithmetic(): void
    {
        static::assertSame(0.2, new FunctionContext(flow_context())->eval(
            ref('a')->minus(ref('b'), exact: true),
            ['a' => 0.3, 'b' => 0.1],
            schema(float_schema('a'), float_schema('b')),
        ));
    }

    public function test_floats_use_ieee_arithmetic(): void
    {
        static::assertSame(0.19999999999999998, new FunctionContext(flow_context())->eval(
            ref('a')->minus(ref('b')),
            ['a' => 0.3, 'b' => 0.1],
            schema(float_schema('a'), float_schema('b')),
        ));
    }

    public function test_integers_stay_integers(): void
    {
        static::assertSame(2, new FunctionContext(flow_context())->eval(
            ref('a')->minus(ref('b')),
            ['a' => 5, 'b' => 3],
            schema(int_schema('a'), int_schema('b')),
        ));
    }

    public function test_integer_overflow_names_its_row(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIsOrContains('Minus function integer overflow (row 0)');

        new FunctionContext(flow_context())->eval(
            ref('a')->minus(ref('b')),
            ['a' => PHP_INT_MIN, 'b' => 1],
            schema(int_schema('a'), int_schema('b')),
        );
    }

    /**
     * @return Generator<string, array{array<string, ?int>, string}>
     */
    public static function refusals(): Generator
    {
        yield 'integer overflow' => [['a' => PHP_INT_MIN, 'b' => 1], 'Minus function integer overflow (row 0)'];
        yield 'null operand' => [['a' => null, 'b' => 1], 'Minus function requires non-null values (row 0)'];
    }

    /**
     * @return Generator<string, list<mixed>>
     */
    public static function refusalsPerBackend(): Generator
    {
        return BackendsContext::perBackend(self::refusals());
    }

    /**
     * @param array<string, ?int> $row
     */
    #[DataProvider('refusalsPerBackend')]
    public function test_a_refusal_message(Backend $backend, array $row, string $message): void
    {
        try {
            new FunctionContext(flow_context(config_builder()->backend($backend)->build()))->eval(
                ref('a')->minus(ref('b')),
                $row,
                schema(int_schema('a', nullable: true), int_schema('b', nullable: true)),
            );
            static::fail('the operands must be refused');
        } catch (EvaluationException $e) {
            static::assertSame($message, $e->getMessage());
        }
    }

    public function test_exact_refuses_a_null_right_operand(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIsOrContains('Minus function requires non-null values (row 0)');

        new FunctionContext(flow_context())->eval(
            ref('a')->minus(ref('b'), exact: true),
            ['a' => 5, 'b' => null],
            schema(int_schema('a'), int_schema('b', nullable: true)),
        );
    }

    public function test_a_non_numeric_right_operand_refuses_to_declare(): void
    {
        $this->expectException(InvalidTypeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot combine types "integer", "string"');

        lit(1)->minus(lit('a'))->returns();
    }

    public function test_an_integer_minus_a_float_declares_float(): void
    {
        static::assertEquals(type_float(), lit(1)->minus(lit(1.5))->returns());
    }
}
