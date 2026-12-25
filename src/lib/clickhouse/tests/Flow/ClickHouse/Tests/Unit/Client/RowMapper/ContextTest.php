<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client\RowMapper;

use Flow\ClickHouse\Client\RowMapper\Context;
use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use Flow\ClickHouse\Tests\Mother\ContextMother;
use Flow\Types\Exception\InvalidTypeException;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\Types\DSL\type_equals;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_json;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final class ContextTest extends TestCase
{
    public function test_accessors(): void
    {
        $client = clickhouse_client(new ScriptedTransport());
        $columns = [['name' => 'id', 'type' => 'UInt8']];
        $context = new Context($client, 'SELECT {id:UInt8} AS id', ['id' => 1], $columns, new TypesMap(), [
            'tenant' => 42,
        ]);

        static::assertSame($client, $context->client());
        static::assertSame('SELECT {id:UInt8} AS id', $context->query());
        static::assertSame(['id' => 1], $context->parameters());
        static::assertSame($columns, $context->columns());
        static::assertSame(['tenant' => 42], $context->all());
        static::assertNull($context->catalog());
    }

    public function test_catalog(): void
    {
        $catalog = clickhouse_catalog([]);

        static::assertSame(
            $catalog,
            new Context(
                clickhouse_client(new ScriptedTransport()),
                'SELECT 1',
                [],
                [],
                new TypesMap(),
                catalog: $catalog,
            )->catalog(),
        );
    }

    public function test_get(): void
    {
        static::assertSame(42, ContextMother::with(data: ['tenant' => 42])->get('tenant', type_integer()));
    }

    public function test_get_a_missing_key(): void
    {
        $this->expectExceptionObject(new InvalidArgumentException('Context has no value for key "missing".'));

        ContextMother::any()->get('missing', type_string());
    }

    public function test_get_a_null(): void
    {
        static::assertNull(ContextMother::with(data: [
            'tenant' => null,
        ])->get('tenant', type_optional(type_integer())));
    }

    public function test_get_with_a_wrong_type(): void
    {
        $this->expectException(InvalidTypeException::class);

        ContextMother::with(data: ['tenant' => 'a'])->get('tenant', type_integer());
    }

    public function test_has(): void
    {
        $context = ContextMother::with(data: ['tenant' => null]);

        static::assertTrue($context->has('tenant'));
        static::assertFalse($context->has('missing'));
    }

    public function test_row_type(): void
    {
        $context = ContextMother::with(
            [['name' => 'id', 'type' => 'UInt8'], ['name' => 'payload', 'type' => 'Nullable(JSON)']],
            typesMap: new TypesMap(['JSON' => type_json()]),
        );

        static::assertTrue(type_equals(type_structure([
            'id' => type_integer(),
            'payload' => type_optional(type_json()),
        ]), $context->rowType()));
        static::assertSame($context->rowType(), $context->rowType());
    }

    #[TestWith(['JSON', 'ClickHouse type "JSON" has no Flow type.'])]
    #[TestWith([
        'Array(DateTime64(9))',
        'ClickHouse type "DateTime64(9)" has more than 6 fractional digits, and Flow keeps at most 6.',
    ])]
    public function test_row_type_of_a_refused_column(string $clickHouseType, string $reason): void
    {
        try {
            ContextMother::with([
                ['name' => 'id', 'type' => 'UInt8'],
                ['name' => 'payload', 'type' => $clickHouseType],
            ])->rowType();
        } catch (TypeMappingException $e) {
            static::assertSame('Column "payload": ' . $reason, $e->getMessage());
            static::assertInstanceOf(TypeMappingException::class, $e->getPrevious());

            return;
        }

        static::fail('The column was not refused.');
    }
}
