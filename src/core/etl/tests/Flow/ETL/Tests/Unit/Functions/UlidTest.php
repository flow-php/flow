<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;
use Symfony\Component\Uid\Ulid;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\ulid;

final class UlidTest extends FlowTestCase
{
    public function test_children_hold_the_value(): void
    {
        static::assertEquals([ref('a')], ulid(ref('a'))->children());
    }

    public function test_ulid_rows_are_all_converted(): void
    {
        $rows = array_to_rows([
            ['value' => '01ARZ3NDEKTSV4RRFFQ69G5FAV'],
            ['value' => '01BX5ZZKBKACTAV9WEVGEMMVRZ'],
        ], schema(str_schema('value')));

        static::assertSame(
            ['01ARZ3NDEKTSV4RRFFQ69G5FAV', '01BX5ZZKBKACTAV9WEVGEMMVRZ'],
            (new ReferenceResolver())
                ->resolve(ulid(ref('value')), $rows->schema())
                ->eval($rows, flow_context()->backend())
                ->values(),
        );
    }

    public function test_ulid_produces_a_string_column(): void
    {
        $expression = ulid();
        // @mago-ignore analysis:mixed-assignment
        $result = (new FunctionContext(flow_context()))->eval($expression, [], schema());

        static::assertIsString($result);
        static::assertTrue(Ulid::isValid($result));
        static::assertNotSame(
            (new FunctionContext(flow_context()))->eval($expression, [], schema()),
            (new FunctionContext(flow_context()))->eval($expression, [], schema()),
        );
    }

    public function test_ulid_is_unique(): void
    {
        $expression = ulid();

        static::assertNotEquals(
            (new FunctionContext(flow_context()))->eval($expression, [], schema()),
            (new FunctionContext(flow_context()))->eval($expression, [], schema()),
        );
    }

    public function test_ulid_with_invalid_value_throws(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('Ulid requires valid ULID string: Invalid ULID');

        (new FunctionContext(flow_context()))->eval(ulid(lit('')), [], schema());
    }
}
