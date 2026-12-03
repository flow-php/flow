<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\SchemaNotDerivableException;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Functions\ScalarFunction;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\DSL\combine;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;

final class CombineTest extends FlowTestCase
{
    public function test_operands_that_are_not_lists_are_refused_at_bind(): void
    {
        /** @var ScalarFunction $resolved */
        $resolved = new ReferenceResolver()->resolve(
            combine(ref('keys'), ref('values')),
            schema(list_schema('keys', type_list(type_string())), str_schema('values')),
        );

        $this->expectException(SchemaNotDerivableException::class);
        $this->expectExceptionMessageIsOrContains('both operands must declare list types');

        $resolved->returns();
    }

    public function test_array_combine(): void
    {
        static::assertSame(
            ['a' => 1, 'b' => 2, 'c' => 3],
            new FunctionContext(flow_context())->eval(combine(lit(['a', 'b', 'c']), lit([1, 2, 3])), [], schema()),
        );
    }

    public function test_array_combine_when_arrays_are_empty(): void
    {
        static::assertSame([], new FunctionContext(flow_context())->eval(combine(lit([]), lit([])), [], schema()));
    }

    public function test_an_empty_row_keeps_the_rows_after_it(): void
    {
        static::assertSame(
            [[], ['a' => 1]],
            new FunctionContext(flow_context())
                ->column(
                    combine(ref('keys'), ref('values')),
                    [['keys' => [], 'values' => []], ['keys' => ['a'], 'values' => [1]]],
                    schema(
                        list_schema('keys', type_list(type_string())),
                        list_schema('values', type_list(type_integer())),
                    ),
                )
                ->values(),
        );
    }

    public function test_array_combine_when_keys_are_not_array(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "string".');

        new FunctionContext(flow_context())->eval(combine(lit('a'), lit([1, 2, 3])), [], schema());
    }

    public function test_array_combine_when_keys_are_not_unique(): void
    {
        static::assertSame(
            ['a' => 4, 'b' => 2, 'c' => 3],
            new FunctionContext(flow_context())->eval(
                combine(lit(['a', 'b', 'c', 'a']), lit([1, 2, 3, 4])),
                [],
                schema(),
            ),
        );
    }

    public function test_array_combine_when_one_of_arrays_is_empty(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'Combine function requires keys and values arrays to have the same length',
        );

        new FunctionContext(flow_context())->eval(combine(lit(['a', 'b', 'c']), lit([])), [], schema());
    }

    public function test_array_combine_with_a_single_key(): void
    {
        static::assertSame(
            ['a' => 1],
            new FunctionContext(flow_context())->eval(combine(lit(['a']), lit([1])), [], schema()),
        );
    }

    public function test_array_combine_when_keys_are_null(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Combine function requires non-null arrays');

        new FunctionContext(flow_context())->eval(
            combine(ref('keys'), ref('values')),
            ['keys' => null, 'values' => [1]],
            schema(
                list_schema('keys', type_list(type_string()), nullable: true),
                list_schema('values', type_list(type_integer())),
            ),
        );
    }

    public function test_array_combine_when_first_key_is_a_float_and_second_an_integer(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Combine function requires keys to be strings or integers');

        new FunctionContext(flow_context())->eval(combine(lit([1.5, 2]), lit([1, 2])), [], schema());
    }

    public function test_array_combine_when_the_only_key_is_a_float(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Combine function requires keys to be strings or integers');

        new FunctionContext(flow_context())->eval(combine(lit([1.5]), lit([1])), [], schema());
    }

    public function test_array_combine_when_a_later_key_is_a_float(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Combine function requires keys to be strings or integers');

        new FunctionContext(flow_context())->eval(combine(lit(['a', 1.5]), lit([1, 2])), [], schema());
    }

    public function test_array_combine_when_a_later_key_is_a_boolean(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Combine function requires keys to be strings or integers');

        new FunctionContext(flow_context())->eval(combine(lit(['a', true]), lit([1, 2])), [], schema());
    }
}
