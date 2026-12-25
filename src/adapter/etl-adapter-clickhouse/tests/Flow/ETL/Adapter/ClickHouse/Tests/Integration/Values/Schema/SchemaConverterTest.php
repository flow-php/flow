<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Integration\Values\Schema;

use DateInterval;
use DateTimeImmutable;
use Flow\ClickHouse\Schema\DefaultKind;
use Flow\ETL\Adapter\ClickHouse\Tests\Integration\ClickHouseTestCase;
use Flow\ETL\Adapter\ClickHouse\Values\Schema\ClickHouseMetadata;

use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_table_to_flow_schema;
use function Flow\ETL\Adapter\ClickHouse\from_clickhouse_stream;
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_schema_table;
use function Flow\ETL\Adapter\ClickHouse\to_clickhouse_table;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\date_schema;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\definition_from_type;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\enum_schema;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\from_rows;
use function Flow\ETL\DSL\html_element_schema;
use function Flow\ETL\DSL\html_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\structure_schema;
use function Flow\ETL\DSL\time_schema;
use function Flow\ETL\DSL\time_zone_schema;
use function Flow\ETL\DSL\uuid_schema;
use function Flow\ETL\DSL\xml_element_schema;
use function Flow\ETL\DSL\xml_schema;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function str_replace;

final class SchemaConverterTest extends ClickHouseTestCase
{
    public function test_schema_to_table_and_back(): void
    {
        $decimal = ClickHouseMetadata::precision(18)->merge(ClickHouseMetadata::scale(2));
        $schema = schema(
            int_schema('id', metadata: ClickHouseMetadata::sortingKey(0)->merge(ClickHouseMetadata::primaryKey(0))),
            str_schema('from', metadata: ClickHouseMetadata::sortingKey(1)),
            date_schema('the day', metadata: ClickHouseMetadata::sortingKey(2)),
            int_schema('nullable_integer', true),
            float_schema('float'),
            float_schema('nullable_float', true),
            bool_schema('boolean'),
            bool_schema('nullable_boolean', true),
            str_schema('nullable_string', true),
            definition_from_type('decimal', type_numeric_string(), metadata: $decimal),
            definition_from_type('nullable_decimal', type_numeric_string(), true, $decimal),
            uuid_schema('uuid'),
            uuid_schema('nullable_uuid', true),
            date_schema('nullable_date', true),
            datetime_schema('datetime'),
            datetime_schema('nullable_datetime', true, zone: 'Europe/Warsaw'),
            time_schema('time'),
            time_schema('nullable_time', true),
            list_schema('list', type_list(type_optional(type_string()))),
            map_schema('map', type_map(type_string(), type_list(type_integer()))),
            structure_schema('structure', type_structure([
                'a' => type_integer(),
                'b c' => type_optional(type_string()),
                'from' => type_string(),
            ])),
            list_schema('structures', type_list(type_structure(['a' => type_integer()]))),
        );

        $this->tables[] = 'schema_types';
        $this->client->execute('DROP TABLE IF EXISTS schema_types');
        $this->client->execute(to_clickhouse_schema_table($schema, 'schema_types')->toSql());

        static::assertEquals($schema, clickhouse_table_to_flow_schema($this->client->table('schema_types')));
    }

    public function test_types_stored_as_text_come_back_as_strings(): void
    {
        $this->tables[] = 'schema_text_types';
        $this->client->execute('DROP TABLE IF EXISTS schema_text_types');
        $this->client->execute(
            to_clickhouse_schema_table(
                schema(
                    enum_schema('enum', DefaultKind::class),
                    time_zone_schema('time_zone'),
                    xml_schema('xml', true),
                    xml_element_schema('xml_element'),
                    html_schema('html'),
                    html_element_schema('html_element'),
                    json_schema('json'),
                ),
                'schema_text_types',
            )->toSql(),
        );

        static::assertEquals(
            schema(
                str_schema('enum'),
                str_schema('time_zone'),
                str_schema('xml', true),
                str_schema('xml_element'),
                str_schema('html'),
                str_schema('html_element'),
                str_schema('json'),
            ),
            clickhouse_table_to_flow_schema($this->client->table('schema_text_types')),
        );
    }

    public function test_table_to_schema_to_table(): void
    {
        $this->tables = ['schema_source', 'schema_copy'];
        $this->client->execute('DROP TABLE IF EXISTS schema_source');
        $this->client->execute('DROP TABLE IF EXISTS schema_copy');
        $this->client->execute(<<<'SQL'
            CREATE TABLE schema_source (
                id UInt64,
                created DateTime64(3, 'UTC') CODEC(Delta, ZSTD),
                day Date DEFAULT toDate(created) COMMENT 'the day',
                status LowCardinality(Nullable(String)),
                price Nullable(Decimal(18, 2)),
                raw String EPHEMERAL 'none',
                raw_upper String MATERIALIZED upper(raw),
                next_id UInt64 ALIAS id + 1,
                note String TTL day + INTERVAL 1 DAY
            ) ENGINE = MergeTree PARTITION BY (toYYYYMM(day)) PRIMARY KEY (id) ORDER BY (id, day)
            SQL);

        $source = $this->client->table('schema_source');
        $copy = to_clickhouse_schema_table(
            clickhouse_table_to_flow_schema($source),
            'schema_copy',
            $source->database,
            options: $source->options,
        );
        $this->client->execute($copy->toSql());

        static::assertTrue($copy->isEqual($this->client->table('schema_copy')));
        static::assertSame(
            $this->client->fetchScalarString('SHOW CREATE TABLE schema_source'),
            str_replace(
                'schema_copy',
                'schema_source',
                $this->client->fetchScalarString('SHOW CREATE TABLE schema_copy'),
            ),
        );
    }

    public function test_ephemeral_column_without_an_expression(): void
    {
        $this->tables = ['schema_ephemeral', 'schema_ephemeral_copy'];
        $this->client->execute('DROP TABLE IF EXISTS schema_ephemeral');
        $this->client->execute('DROP TABLE IF EXISTS schema_ephemeral_copy');
        $this->client->execute(
            to_clickhouse_schema_table(
                schema(int_schema('id'), str_schema('raw', metadata: ClickHouseMetadata::ephemeral())),
                'schema_ephemeral',
            )->toSql(),
        );

        $source = $this->client->table('schema_ephemeral');
        $copy = to_clickhouse_schema_table(
            clickhouse_table_to_flow_schema($source),
            'schema_ephemeral_copy',
            $source->database,
            options: $source->options,
        );
        $this->client->execute($copy->toSql());

        static::assertSame(DefaultKind::EPHEMERAL, $source->column('raw')->defaultKind);
        static::assertTrue($copy->isEqual($this->client->table('schema_ephemeral_copy')));
    }

    public function test_rows_of_a_created_table(): void
    {
        $time = new DateInterval('PT23H59M59S');
        $time->f = 0.123456;
        $rows = array_to_rows(
            [
                [
                    'id' => 1,
                    'day' => new DateTimeImmutable('2026-12-24 UTC'),
                    'at' => new DateTimeImmutable('2026-12-24 01:30:00.123456 UTC'),
                    'time' => $time,
                    'price' => '12.34',
                    'tags' => ['a', null],
                    'item' => ['name' => 'book', 'true' => 2],
                ],
                [
                    'id' => 2,
                    'day' => null,
                    'at' => null,
                    'time' => null,
                    'price' => null,
                    'tags' => [],
                    'item' => ['name' => "it's", 'true' => 3],
                ],
            ],
            schema(
                int_schema('id'),
                date_schema('day', true),
                datetime_schema('at', true),
                time_schema('time', true),
                definition_from_type('price', type_numeric_string(), true),
                list_schema('tags', type_list(type_optional(type_string()))),
                structure_schema('item', type_structure(['name' => type_string(), 'true' => type_integer()])),
            ),
        );

        $this->tables[] = 'schema_rows';
        $this->client->execute('DROP TABLE IF EXISTS schema_rows');
        $this->client->execute(
            to_clickhouse_schema_table(
                schema(
                    int_schema('id', metadata: ClickHouseMetadata::sortingKey()),
                    date_schema('day', true),
                    datetime_schema('at', true),
                    time_schema('time', true),
                    definition_from_type(
                        'price',
                        type_numeric_string(),
                        true,
                        ClickHouseMetadata::precision(18)->merge(ClickHouseMetadata::scale(2)),
                    ),
                    list_schema('tags', type_list(type_optional(type_string()))),
                    structure_schema('item', type_structure(['name' => type_string(), 'true' => type_integer()])),
                ),
                'schema_rows',
                options: clickhouse_table_options(partitionBy: 'id % 2'),
            )->toSql(),
        );

        df()->read(from_rows($rows))->write(to_clickhouse_table($this->client, 'schema_rows'))->run();

        static::assertEquals(
            $rows->toArray(),
            df()
                ->read(from_clickhouse_stream($this->client, 'SELECT * FROM schema_rows ORDER BY id'))
                ->fetch()
                ->toArray(),
        );
    }
}
