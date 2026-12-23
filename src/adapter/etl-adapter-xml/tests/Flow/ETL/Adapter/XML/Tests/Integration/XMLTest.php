<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\XML\Tests\Integration;

use DateTimeImmutable;
use Flow\ETL\Tests\FlowIntegrationTestCase;

use function Flow\ETL\Adapter\XML\from_xml;
use function Flow\ETL\DSL\date_schema;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\Filesystem\DSL\path;
use function Flow\Types\DSL\type_integer;

final class XMLTest extends FlowIntegrationTestCase
{
    public function test_xpath_unpack_reads_the_same_values_as_separate_xpath_columns(): void
    {
        static::assertSame(
            [
                [
                    'id' => '1',
                    'absolute' => '1',
                    'missing' => null,
                    'item.id' => '1',
                    'item.absolute' => '1',
                    'item.missing' => null,
                ],
                [
                    'id' => '2',
                    'absolute' => '2',
                    'missing' => null,
                    'item.id' => '2',
                    'item.absolute' => '2',
                    'item.missing' => null,
                ],
                [
                    'id' => '3',
                    'absolute' => '3',
                    'missing' => null,
                    'item.id' => '3',
                    'item.absolute' => '3',
                    'item.missing' => null,
                ],
                [
                    'id' => '4',
                    'absolute' => '4',
                    'missing' => null,
                    'item.id' => '4',
                    'item.absolute' => '4',
                    'item.missing' => null,
                ],
                [
                    'id' => '5',
                    'absolute' => '5',
                    'missing' => null,
                    'item.id' => '5',
                    'item.absolute' => '5',
                    'item.missing' => null,
                ],
            ],
            df()
                ->read(from_xml(path(__DIR__ . '/../Fixtures/simple_items.xml'))->withXMLNodePath('root/items/item'))
                ->withColumn('id', ref('node')->xpath('id')->domElementValue())
                ->withColumn('absolute', ref('node')->xpath('/item/id')->domElementValue())
                ->withColumn('missing', ref('node')->xpath('none')->domElementValue())
                ->withColumn('item', ref('node')->xpathUnpack([
                    'id' => 'id',
                    'absolute' => '/item/id',
                    'missing' => 'none',
                ]))
                ->drop('node')
                ->fetch()
                ->toArray(),
        );
    }

    public function test_transforming_xml_into_a_tabular_dataset(): void
    {
        $rows = df()
            ->read(from_xml(path(__DIR__ . '/../Fixtures/simple_items.xml'))->withXMLNodePath('root/items'))
            ->withColumn(
                'parent_attribute_01',
                ref('node')->domElementAttributeValue('items_attribute_01')->cast(type_integer()),
            )
            ->withColumn(
                'parent_attribute_02',
                ref('node')->domElementAttributeValue('items_attribute_02')->cast(type_integer()),
            )
            ->withColumn('items', ref('node')->xpath('/*/item'))
            ->withColumn('item', ref('items')->expand())
            ->withColumn(
                'item_attribute_01',
                ref('item')->domElementAttributeValue('item_attribute_01')->cast(type_integer()),
            )
            ->withColumn('value', ref('item')->cast(type_integer()))
            ->drop('node', 'items', 'item')
            ->fetch();

        static::assertEquals(
            [
                ['parent_attribute_01' => 1, 'parent_attribute_02' => 2, 'item_attribute_01' => 1, 'value' => 1],
                ['parent_attribute_01' => 1, 'parent_attribute_02' => 2, 'item_attribute_01' => 2, 'value' => 2],
                ['parent_attribute_01' => 1, 'parent_attribute_02' => 2, 'item_attribute_01' => 3, 'value' => 3],
                ['parent_attribute_01' => 1, 'parent_attribute_02' => 2, 'item_attribute_01' => 4, 'value' => 4],
                ['parent_attribute_01' => 1, 'parent_attribute_02' => 2, 'item_attribute_01' => 5, 'value' => 5],
            ],
            $rows->toArray(),
        );

        static::assertEquals(
            schema(
                int_schema('parent_attribute_01'),
                int_schema('parent_attribute_02'),
                int_schema('item_attribute_01'),
                int_schema('value'),
            ),
            $rows->schema(),
        );
    }

    public function test_transforming_xml_into_a_tabular_dataset_from_partitioned_dataset(): void
    {
        $rows = df()
            ->read(from_xml(path(__DIR__ . '/../Fixtures/partitioned/date=*/*.xml'))->withXMLNodePath('root/items'))
            ->withColumn(
                'parent_attribute_01',
                ref('node')->domElementAttributeValue('items_attribute_01')->cast(type_integer()),
            )
            ->withColumn(
                'parent_attribute_02',
                ref('node')->domElementAttributeValue('items_attribute_02')->cast(type_integer()),
            )
            ->withColumn('items', ref('node')->xpath('/*/item'))
            ->withColumn('item', ref('items')->expand())
            ->withColumn(
                'item_attribute_01',
                ref('item')->domElementAttributeValue('item_attribute_01')->cast(type_integer()),
            )
            ->withColumn('value', ref('item')->cast(type_integer()))
            ->withColumn('date', ref('date')->cast('date'))
            ->sortBy([ref('date')->asc()])
            ->drop('node', 'items', 'item')
            ->fetch();

        static::assertEquals(
            [
                [
                    'parent_attribute_01' => 1,
                    'parent_attribute_02' => 2,
                    'item_attribute_01' => 1,
                    'value' => 1,
                    'date' => new DateTimeImmutable('2024-08-01'),
                ],
                [
                    'parent_attribute_01' => 1,
                    'parent_attribute_02' => 2,
                    'item_attribute_01' => 2,
                    'value' => 2,
                    'date' => new DateTimeImmutable('2024-08-01'),
                ],
                [
                    'parent_attribute_01' => 1,
                    'parent_attribute_02' => 2,
                    'item_attribute_01' => 3,
                    'value' => 3,
                    'date' => new DateTimeImmutable('2024-08-01'),
                ],
                [
                    'parent_attribute_01' => 1,
                    'parent_attribute_02' => 2,
                    'item_attribute_01' => 4,
                    'value' => 4,
                    'date' => new DateTimeImmutable('2024-08-01'),
                ],
                [
                    'parent_attribute_01' => 1,
                    'parent_attribute_02' => 2,
                    'item_attribute_01' => 5,
                    'value' => 5,
                    'date' => new DateTimeImmutable('2024-08-01'),
                ],
                [
                    'parent_attribute_01' => 1,
                    'parent_attribute_02' => 2,
                    'item_attribute_01' => 6,
                    'value' => 6,
                    'date' => new DateTimeImmutable('2024-08-02'),
                ],
                [
                    'parent_attribute_01' => 1,
                    'parent_attribute_02' => 2,
                    'item_attribute_01' => 7,
                    'value' => 7,
                    'date' => new DateTimeImmutable('2024-08-03'),
                ],
                [
                    'parent_attribute_01' => 1,
                    'parent_attribute_02' => 2,
                    'item_attribute_01' => 8,
                    'value' => 8,
                    'date' => new DateTimeImmutable('2024-08-03'),
                ],
            ],
            $rows->toArray(),
        );

        static::assertEquals(
            schema(
                int_schema('parent_attribute_01'),
                int_schema('parent_attribute_02'),
                int_schema('item_attribute_01'),
                int_schema('value'),
                date_schema('date'),
            ),
            $rows->schema(),
        );
    }
}
