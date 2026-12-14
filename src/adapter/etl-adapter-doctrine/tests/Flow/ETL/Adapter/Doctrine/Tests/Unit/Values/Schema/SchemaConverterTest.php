<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\Doctrine\Tests\Unit\Values\Schema;

use Doctrine\DBAL\Schema\Column;
use Doctrine\DBAL\Schema\Index;
use Doctrine\DBAL\Schema\PrimaryKeyConstraint;
use Doctrine\DBAL\Schema\Table;
use Doctrine\DBAL\Types\Types;
use Flow\ETL\Adapter\Doctrine\Values\Schema\DbalMetadata;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\ETL\Adapter\Doctrine\table_schema_to_flow_schema;
use function Flow\ETL\Adapter\Doctrine\to_dbal_schema_table;
use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\date_schema;
use function Flow\ETL\DSL\definition_from_type;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_string;

final class SchemaConverterTest extends FlowTestCase
{
    public function test_converting_flow_to_dbal_schema(): void
    {
        $flowSchema = schema(
            int_schema('int', nullable: false, metadata: DbalMetadata::primaryKey('pk_test')),
            str_schema('str', nullable: true, metadata: DbalMetadata::primaryKey('pk_test')),
            int_schema('bigint', nullable: false, metadata: DbalMetadata::type('bigint')),
            str_schema('str_with_length', true, DbalMetadata::length(255)),
            str_schema('str_unique', true, DbalMetadata::indexUnique('idx_str_unique')),
            date_schema('date', nullable: true, metadata: DbalMetadata::index('idx_date')),
            float_schema('float', nullable: true, metadata: DbalMetadata::precision(10)->merge(DbalMetadata::scale(2))),
            float_schema('float_default'),
            bool_schema('bool', nullable: true, metadata: DbalMetadata::default(true)),
            json_schema('json', nullable: true, metadata: DbalMetadata::platformOptions(['jsonb' => true])),
            list_schema('list', type_list(type_integer()), metadata: DbalMetadata::columnDefinition('integer[]')),
            map_schema(
                'map',
                type_map(type_integer(), type_string()),
                metadata: DbalMetadata::comment('test comment!'),
            ),
        );

        $expectedTable = new Table(
            'test',
            [
                new Column('int', Types::INTEGER, ['notnull' => true]),
                new Column('str', Types::STRING, ['notnull' => true]),
                new Column('bigint', Types::BIGINT, ['notnull' => true]),
                new Column('str_with_length', Types::STRING, ['notnull' => false, 'length' => 255]),
                new Column('str_unique', Types::STRING, ['notnull' => false]),
                new Column('float', Types::FLOAT, ['notnull' => false, 'precision' => 10, 'scale' => 2]),
                new Column('float_default', Types::FLOAT, ['notnull' => true]),
                new Column('bool', Types::BOOLEAN, ['notnull' => false, 'default' => true]),
                new Column('json', Types::JSON, [
                    'notnull' => false,
                    'platformOptions' => ['jsonb' => true],
                ]),
                new Column('list', Types::JSON, ['notnull' => true, 'columnDefinition' => 'integer[]']),
                new Column('map', Types::JSON, ['notnull' => true, 'comment' => 'test comment!']),
                new Column('date', Types::DATE_IMMUTABLE, ['notnull' => false]),
            ],
            [
                new Index('idx_date', ['date'], false, false),
                new Index('idx_str_unique', ['str_unique'], true, false),
            ],
        );
        $expectedTable = $expectedTable
            ->edit()
            ->addPrimaryKeyConstraint(
                PrimaryKeyConstraint::editor()
                    ->setUnquotedName('pk_test')
                    ->setUnquotedColumnNames('int', 'str')
                    ->create(),
            )
            ->create();

        static::assertEquals($expectedTable, to_dbal_schema_table($flowSchema, 'test'));
    }

    public function test_a_numeric_string_with_precision_and_scale_becomes_a_decimal_column(): void
    {
        $table = to_dbal_schema_table(
            schema(definition_from_type(
                'amount',
                type_numeric_string(),
                metadata: DbalMetadata::precision(10)->merge(DbalMetadata::scale(2)),
            )),
            'invoices',
        );

        static::assertEquals(new Column('amount', Types::DECIMAL, [
            'notnull' => true,
            'precision' => 10,
            'scale' => 2,
        ]), $table->getColumn('amount'));
    }

    public function test_converting_flow_to_dbal_schema_without_providing_pk_name(): void
    {
        $flowSchema = schema(
            int_schema('int', nullable: false, metadata: DbalMetadata::primaryKey()),
            str_schema('str', nullable: true, metadata: DbalMetadata::primaryKey()),
        );

        $expectedTable = new Table('test', [
            new Column('int', Types::INTEGER, ['notnull' => true]),
            new Column('str', Types::STRING, ['notnull' => true]),
        ]);
        $expectedTable = $expectedTable
            ->edit()
            ->addPrimaryKeyConstraint(PrimaryKeyConstraint::editor()->setUnquotedColumnNames('int', 'str')->create())
            ->create();

        static::assertEquals($expectedTable, to_dbal_schema_table($flowSchema, 'test'));
    }

    public function test_dbal_schema_to_flow_schema(): void
    {
        $inputTable = new Table(
            'test',
            [
                new Column('int', 'integer', ['notnull' => true]),
                new Column('str', 'string', ['notnull' => true]),
                new Column('bigint', 'bigint', ['notnull' => true]),
                new Column('str_with_length', 'string', ['notnull' => false, 'length' => 255]),
                new Column('str_unique', 'string', ['notnull' => false]),
                new Column('float', 'float', [
                    'notnull' => false,
                    'precision' => 10,
                    'scale' => 2,
                ]),
                new Column('float_default', 'float', ['notnull' => true, 'scale' => 6]),
                new Column('bool', 'boolean', ['notnull' => false, 'default' => true]),
                new Column('json', 'json', [
                    'notnull' => false,
                    'platformOptions' => ['jsonb' => true],
                ]),
                new Column('list', 'json', [
                    'notnull' => true,
                    'columnDefinition' => 'integer[]',
                ]),
                new Column('map', 'json', ['notnull' => true, 'comment' => 'test comment!']),
                new Column('date', 'date_immutable', ['notnull' => false]),
            ],
            [
                new Index('idx_date', ['date'], false, false),
                new Index('idx_str_unique', ['str_unique'], true, false),
            ],
        );
        $inputTable = $inputTable
            ->edit()
            ->addPrimaryKeyConstraint(
                PrimaryKeyConstraint::editor()
                    ->setUnquotedName('pk_test')
                    ->setUnquotedColumnNames('int', 'str')
                    ->create(),
            )
            ->create();

        static::assertEquals(
            schema(
                int_schema('int', nullable: false, metadata: DbalMetadata::primaryKey('pk_test')),
                str_schema('str', nullable: false, metadata: DbalMetadata::primaryKey('pk_test')),
                int_schema('bigint', nullable: false),
                str_schema('str_with_length', true, DbalMetadata::length(255)),
                str_schema('str_unique', true, DbalMetadata::indexUnique('idx_str_unique')),
                date_schema('date', nullable: true, metadata: DbalMetadata::index('idx_date')),
                float_schema(
                    'float',
                    nullable: true,
                    metadata: DbalMetadata::precision(10)->merge(DbalMetadata::scale(2)),
                ),
                float_schema('float_default', metadata: DbalMetadata::scale(6)),
                bool_schema('bool', nullable: true, metadata: DbalMetadata::default(true)),
                json_schema('json', nullable: true, metadata: DbalMetadata::platformOptions(['jsonb' => true])),
                json_schema('list', metadata: DbalMetadata::columnDefinition('integer[]')),
                json_schema('map', metadata: DbalMetadata::comment('test comment!')),
            ),
            table_schema_to_flow_schema($inputTable),
        );
    }

    public function test_dbal_schema_to_flow_schema_drops_null_platform_options(): void
    {
        static::assertEquals(schema(int_schema('id', nullable: false)), table_schema_to_flow_schema(new Table('t', [
            new Column('id', 'integer', [
                'notnull' => true,
                'platformOptions' => ['charset' => null, 'collation' => null],
            ]),
        ])));
    }
}
