<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\EvaluationException;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Types\Value\Json;
use JsonException;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function str_repeat;

final class JsonDecodeTest extends FlowTestCase
{
    public function test_json_decode_expression(): void
    {
        static::assertSame(
            ['value' => 1],
            new FunctionContext(flow_context())->eval(
                ref('value')->jsonDecode(),
                ['value' => '{"value": 1}'],
                schema(str_schema('value')),
            ),
        );
    }

    public function test_null_flags_decode_without_flags(): void
    {
        static::assertSame(
            ['value' => 1],
            new FunctionContext(flow_context())->eval(
                ref('value')->jsonDecode(ref('flags')),
                ['value' => '{"value": 1}', 'flags' => null],
                schema(str_schema('value'), int_schema('flags', nullable: true)),
            ),
        );
    }

    public function test_every_json_row_is_decoded(): void
    {
        static::assertSame(
            [['a' => 1], ['b' => 2]],
            new FunctionContext(flow_context())
                ->column(
                    ref('value')->jsonDecode(),
                    [['value' => new Json('{"a": 1}')], ['value' => new Json('{"b": 2}')]],
                    schema(json_schema('value')),
                )
                ->values(),
        );
    }

    public function test_json_with_511_nested_containers_is_decoded(): void
    {
        static::assertIsArray(new FunctionContext(flow_context())->eval(
            ref('value')->jsonDecode(),
            ['value' => str_repeat('[', 511) . str_repeat(']', 511)],
            schema(str_schema('value')),
        ));
    }

    public function test_json_with_512_nested_containers_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('JsonDecode error: Maximum stack depth exceeded');

        new FunctionContext(flow_context())->eval(
            ref('value')->jsonDecode(),
            ['value' => str_repeat('[', 512) . str_repeat(']', 512)],
            schema(str_schema('value')),
        );
    }

    public function test_json_decode_expression_with_invalid_json(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('JsonDecode error: Syntax error');

        new FunctionContext(flow_context())->eval(
            ref('value')->jsonDecode(),
            ['value' => '{"value": 1'],
            schema(str_schema('value')),
        );
    }

    public function test_invalid_json_keeps_the_decoder_error_as_the_cause(): void
    {
        try {
            new FunctionContext(flow_context())->eval(
                ref('value')->jsonDecode(),
                ['value' => '{"value": 1'],
                schema(str_schema('value')),
            );
            static::fail('Invalid JSON must be refused.');
        } catch (EvaluationException $e) {
            static::assertInstanceOf(JsonException::class, $e->getPrevious()?->getPrevious());
        }
    }

    public function test_json_decode_on_non_json_value(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('JsonDecode function requires string, array, or Json value');

        new FunctionContext(flow_context())->eval(
            ref('value')->jsonDecode(),
            ['value' => 125],
            schema(int_schema('value')),
        );
    }

    public function test_json_decode_on_scalar_json_throws(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains(
            'JsonDecode function requires JSON that decodes to an array, cast scalar JSON instead',
        );

        new FunctionContext(flow_context())->eval(
            ref('value')->jsonDecode(),
            ['value' => '5'],
            schema(str_schema('value')),
        );
    }
}
