<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client\RowMapper;

use DateTimeImmutable;
use Flow\ClickHouse\Exception\MappingException;
use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\ClickHouse\Tests\Double\SpyRowMapper;
use Flow\ClickHouse\Tests\Mother\ContextMother;
use Flow\Types\Exception\CastingException;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_type_mapper;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final class TypeMapperTest extends TestCase
{
    public function test_cast_to_a_type_without_elements_that_fails(): void
    {
        try {
            clickhouse_type_mapper(type_integer())->map(['id' => 'a'], ContextMother::any());
            static::fail('The row was mapped.');
        } catch (MappingException $e) {
            static::assertStringStartsWith('Failed to map database row to type: ', $e->getMessage());
            static::assertInstanceOf(CastingException::class, $e->getPrevious());
        }
    }

    public function test_cast_that_fails(): void
    {
        $next = new SpyRowMapper();

        try {
            clickhouse_type_mapper(type_structure(['id' => type_integer()]), $next)->map([
                'id' => 'a',
            ], ContextMother::any());
        } catch (MappingException $e) {
            static::assertStringStartsWith('Failed to map database row to type: ', $e->getMessage());
            static::assertInstanceOf(CastingException::class, $e->getPrevious());
            static::assertSame([], $next->rows);

            return;
        }

        static::fail('The row was mapped.');
    }

    public function test_map_with_a_next_mapper(): void
    {
        $context = ContextMother::any();
        $next = new SpyRowMapper();

        static::assertSame('mapped', clickhouse_type_mapper(type_structure(['id' => type_integer()]), $next)->map([
            'id' => '7',
        ], $context));
        static::assertSame([['id' => 7]], $next->rows);
        static::assertSame([$context], $next->contexts);
    }

    public function test_map_with_a_type(): void
    {
        static::assertSame(
            ['id' => 7],
            clickhouse_type_mapper(type_structure([
                'id' => type_integer(),
            ]))->map(['id' => '7'], ContextMother::any()),
        );
    }

    public function test_map_without_a_type(): void
    {
        static::assertEquals(
            [
                'id' => '18446744073709551615',
                'at' => new DateTimeImmutable('2026-07-15 19:34:56 Asia/Tokyo'),
                'note' => null,
            ],
            clickhouse_type_mapper()->map(
                [
                    'id' => '18446744073709551615',
                    'at' => '2026-07-15T10:34:56Z',
                    'note' => null,
                ],
                ContextMother::with([
                    ['name' => 'id', 'type' => 'UInt64'],
                    ['name' => 'at', 'type' => "DateTime('Asia/Tokyo')"],
                    ['name' => 'note', 'type' => 'Nullable(String)'],
                ]),
            ),
        );
    }

    public function test_map_keeps_an_integer_key_of_a_text_key_map(): void
    {
        static::assertSame(
            ['id' => 1, 'counts' => ['a' => 5, 1 => 6, -1 => 7]],
            clickhouse_type_mapper()->map(
                ['id' => 1, 'counts' => ['a' => 5, '1' => 6, '-1' => 7]],
                ContextMother::with([
                    ['name' => 'id', 'type' => 'Int64'],
                    ['name' => 'counts', 'type' => 'Map(String, Int64)'],
                ]),
            ),
        );
    }

    public function test_map_with_a_type_of_the_developer_keeps_an_integer_key_of_a_text_key_map(): void
    {
        static::assertSame(
            ['counts' => [1 => 5, -1 => 6]],
            clickhouse_type_mapper(type_structure(['counts' => type_map(type_string(), type_integer())]))->map([
                'counts' => ['1' => 5, '-1' => 6],
            ], ContextMother::any()),
        );
    }

    public function test_map_without_a_type_for_a_refused_column(): void
    {
        $this->expectException(TypeMappingException::class);
        $this->expectExceptionMessageIsOrContains('Column "payload": ClickHouse type "JSON" has no Flow type.');

        clickhouse_type_mapper()->map(['payload' => []], ContextMother::with([[
            'name' => 'payload',
            'type' => 'JSON',
        ]]));
    }
}
