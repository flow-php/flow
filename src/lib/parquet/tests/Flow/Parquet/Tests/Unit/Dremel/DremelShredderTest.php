<?php

declare(strict_types=1);

namespace Flow\Parquet\Tests\Unit\Dremel;

use Flow\Parquet\Dremel\DremelShredder;
use Flow\Parquet\Dremel\Validator\ColumnDataValidator;
use Flow\Parquet\Dremel\Validator\DisabledValidator;
use Flow\Parquet\Exception\ValidationException;
use Flow\Parquet\Options;
use Flow\Parquet\ParquetFile\Data\DataConverter;
use Flow\Parquet\ParquetFile\Schema;
use Flow\Parquet\ParquetFile\Schema\ConvertedType;
use Flow\Parquet\ParquetFile\Schema\FlatColumn;
use Flow\Parquet\ParquetFile\Schema\ListElement;
use Flow\Parquet\ParquetFile\Schema\LogicalType;
use Flow\Parquet\ParquetFile\Schema\MapKey;
use Flow\Parquet\ParquetFile\Schema\MapValue;
use Flow\Parquet\ParquetFile\Schema\NestedColumn;
use Flow\Parquet\ParquetFile\Schema\Repetition;
use PHPUnit\Framework\TestCase;

use function array_keys;

final class DremelShredderTest extends TestCase
{
    public function test_complex_schema(): void
    {
        $schema = Schema::with(
            FlatColumn::int32('id')->makeRequired(),
            FlatColumn::string('name'),
            FlatColumn::double('score'),
            NestedColumn::structure('address', [
                FlatColumn::string('city'),
                FlatColumn::string('zip'),
            ]),
            NestedColumn::list('tags', ListElement::string()),
            NestedColumn::map('metadata', MapKey::string(), MapValue::int32()),
        );

        $rows = [
            [
                'id' => 1,
                'name' => 'alice',
                'score' => 9.5,
                'address' => ['city' => 'NYC', 'zip' => '10001'],
                'tags' => ['a', 'b'],
                'metadata' => ['k1' => 1],
            ],
            ['id' => 2, 'name' => null, 'score' => null, 'address' => null, 'tags' => null, 'metadata' => null],
            [
                'id' => 3,
                'name' => 'charlie',
                'score' => 7.0,
                'address' => ['city' => 'LA', 'zip' => null],
                'tags' => [],
                'metadata' => [],
            ],
        ];

        $shredder = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()));
        $result = $shredder->shred($schema, $rows, 0);

        static::assertSame(
            [
                'id',
                'name',
                'score',
                'address.city',
                'address.zip',
                'tags.list.element',
                'metadata.key_value.key',
                'metadata.key_value.value',
            ],
            array_keys($result),
        );

        static::assertSame([1, 2, 3], $result['id']->values());
        static::assertSame(['alice', 'charlie'], $result['name']->values());
        static::assertSame([9.5, 7.0], $result['score']->values());
        static::assertSame(['NYC', 'LA'], $result['address.city']->values());
        static::assertSame(['10001'], $result['address.zip']->values());
        static::assertSame(['a', 'b'], $result['tags.list.element']->values());
        static::assertSame(['k1'], $result['metadata.key_value.key']->values());
        static::assertSame([1], $result['metadata.key_value.value']->values());
    }

    public function test_flat_optional_column(): void
    {
        $schema = Schema::with(FlatColumn::int32('id'));
        $rows = [['id' => 1], ['id' => null], ['id' => 3]];

        $shredder = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()));
        $result = $shredder->shred($schema, $rows, 0);

        static::assertSame(['id'], array_keys($result));
        static::assertSame([1, 3], $result['id']->values());
        static::assertSame([0, 0, 0], $result['id']->repetitionLevels());
        static::assertSame([1, 0, 1], $result['id']->definitionLevels());
    }

    public function test_flat_optional_column_all_nulls(): void
    {
        $schema = Schema::with(FlatColumn::int32('id'));
        $rows = [['id' => null], ['id' => null], ['id' => null]];

        $shredder = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()));
        $result = $shredder->shred($schema, $rows, 0);

        static::assertSame(['id'], array_keys($result));
        static::assertSame([], $result['id']->values());
        static::assertSame([0, 0, 0], $result['id']->repetitionLevels());
        static::assertSame([0, 0, 0], $result['id']->definitionLevels());
    }

    public function test_flat_required_column(): void
    {
        $schema = Schema::with(FlatColumn::int32('id')->makeRequired());
        $rows = [['id' => 1], ['id' => 2], ['id' => 3]];

        $shredder = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()));
        $result = $shredder->shred($schema, $rows, 0);

        static::assertSame(['id'], array_keys($result));
        static::assertSame([1, 2, 3], $result['id']->values());
        static::assertSame([0, 0, 0], $result['id']->repetitionLevels());
        static::assertSame([0, 0, 0], $result['id']->definitionLevels());
    }

    public function test_list_of_flat_values(): void
    {
        $schema = Schema::with(NestedColumn::list('tags', ListElement::string()));
        $rows = [
            ['tags' => null],
            ['tags' => []],
            ['tags' => ['a', 'b', 'c']],
            ['tags' => ['d']],
        ];

        $shredder = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()));
        $result = $shredder->shred($schema, $rows, 0);

        static::assertSame(['tags.list.element'], array_keys($result));
        static::assertSame(['a', 'b', 'c', 'd'], $result['tags.list.element']->values());
        static::assertSame([0, 0, 0, 1, 1, 0], $result['tags.list.element']->repetitionLevels());
        static::assertSame([0, 1, 3, 3, 3, 3], $result['tags.list.element']->definitionLevels());
    }

    public function test_list_of_structs(): void
    {
        $schema = Schema::with(NestedColumn::list('items', ListElement::structure([
            FlatColumn::int32('id'),
            FlatColumn::string('name'),
        ])));
        $rows = [
            ['items' => null],
            ['items' => []],
            ['items' => [['id' => 1, 'name' => 'a'], ['id' => 2, 'name' => 'b']]],
            ['items' => [['id' => 3, 'name' => 'c']]],
        ];

        $shredder = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()));
        $result = $shredder->shred($schema, $rows, 0);

        static::assertSame(['items.list.element.id', 'items.list.element.name'], array_keys($result));
        static::assertSame([1, 2, 3], $result['items.list.element.id']->values());
        static::assertSame(['a', 'b', 'c'], $result['items.list.element.name']->values());
    }

    public function test_map_of_flat_values(): void
    {
        $schema = Schema::with(NestedColumn::map('props', MapKey::string(), MapValue::int32()));
        $rows = [
            ['props' => null],
            ['props' => []],
            ['props' => ['a' => 1, 'b' => 2]],
            ['props' => ['c' => 3]],
        ];

        $shredder = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()));
        $result = $shredder->shred($schema, $rows, 0);

        static::assertSame(['props.key_value.key', 'props.key_value.value'], array_keys($result));
        static::assertSame(['a', 'b', 'c'], $result['props.key_value.key']->values());
        static::assertSame([1, 2, 3], $result['props.key_value.value']->values());
    }

    public function test_an_integer_key_of_a_text_key_map_is_written_as_text(): void
    {
        $result = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()))->shred(
            Schema::with(
                NestedColumn::map('flat', MapKey::string(), MapValue::string()),
                NestedColumn::map('list', MapKey::string(), MapValue::list(ListElement::string())),
                NestedColumn::map('map', MapKey::string(), MapValue::map(MapKey::string(), MapValue::string())),
                NestedColumn::map('struct', MapKey::string(), MapValue::structure([FlatColumn::string('s')])),
            ),
            [
                [
                    'flat' => [1 => 'x', 'b' => 'y'],
                    'list' => [1 => ['x'], 'b' => ['y']],
                    'map' => [1 => [-1 => 'a'], 'b' => ['c' => 'y']],
                    'struct' => [1 => ['s' => 'x'], 'b' => ['s' => 'y']],
                ],
            ],
            0,
        );

        static::assertSame(['1', 'b'], $result['flat.key_value.key']->values());
        static::assertSame(['1', 'b'], $result['list.key_value.key']->values());
        static::assertSame(['1', 'b'], $result['map.key_value.key']->values());
        static::assertSame(['-1', 'c'], $result['map.key_value.value.key_value.key']->values());
        static::assertSame(['1', 'b'], $result['struct.key_value.key']->values());
    }

    public function test_an_integer_key_of_a_json_key_map_is_written_as_text(): void
    {
        $result = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()))->shred(
            Schema::with(NestedColumn::map(
                'm',
                new MapKey(FlatColumn::json('key')->makeRequired()),
                MapValue::string(),
            )),
            [['m' => [1 => 'x', '"b"' => 'y']]],
            0,
        );

        static::assertSame(['1', '"b"'], $result['m.key_value.key']->values());
    }

    public function test_an_integer_key_of_a_text_key_map_without_a_value_column_is_written_as_text(): void
    {
        $result = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()))->shred(
            Schema::with(
                new NestedColumn('m', Repetition::OPTIONAL, [new NestedColumn('key_value', Repetition::REPEATED, [
                    MapKey::string()->key,
                ])], ConvertedType::MAP, new LogicalType(LogicalType::MAP)),
            ),
            [['m' => [1 => null, 'b' => null]]],
            0,
        );

        static::assertSame(['1', 'b'], $result['m.key_value.key']->values());
    }

    public function test_an_integer_key_of_an_integer_key_map_stays_an_integer(): void
    {
        $result = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()))->shred(
            Schema::with(NestedColumn::map('m', MapKey::int32(), MapValue::string())),
            [['m' => [1 => 'x', 7 => 'y']]],
            0,
        );

        static::assertSame([1, 7], $result['m.key_value.key']->values());
    }

    public function test_a_fixed_length_key_without_a_logical_type_is_written_as_text(): void
    {
        $result = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()))->shred(
            Schema::with(NestedColumn::map(
                'm',
                new MapKey(FlatColumn::fixedSizeByteArray('key', 4)->makeRequired()),
                MapValue::string(),
            )),
            [['m' => [1234 => 'x', 'abcd' => 'y']]],
            0,
        );

        static::assertSame(['1234', 'abcd'], $result['m.key_value.key']->values());
    }

    public function test_map_with_struct_values(): void
    {
        $schema = Schema::with(NestedColumn::map(
            'data',
            MapKey::string(),
            MapValue::structure([
                FlatColumn::int32('x'),
                FlatColumn::string('y'),
            ]),
        ));
        $rows = [
            ['data' => null],
            ['data' => ['k1' => ['x' => 1, 'y' => 'a']]],
            ['data' => ['k2' => ['x' => 2, 'y' => 'b'], 'k3' => ['x' => 3, 'y' => 'c']]],
        ];

        $shredder = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()));
        $result = $shredder->shred($schema, $rows, 0);

        static::assertSame(
            ['data.key_value.key', 'data.key_value.value.x', 'data.key_value.value.y'],
            array_keys($result),
        );
        static::assertSame(['k1', 'k2', 'k3'], $result['data.key_value.key']->values());
        static::assertSame([1, 2, 3], $result['data.key_value.value.x']->values());
        static::assertSame(['a', 'b', 'c'], $result['data.key_value.value.y']->values());
    }

    public function test_multiple_flat_columns(): void
    {
        $schema = Schema::with(FlatColumn::int32('id'), FlatColumn::string('name'), FlatColumn::boolean('active'));
        $rows = [
            ['id' => 1, 'name' => 'alice', 'active' => true],
            ['id' => null, 'name' => null, 'active' => false],
            ['id' => 3, 'name' => 'charlie', 'active' => null],
        ];

        $shredder = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()));
        $result = $shredder->shred($schema, $rows, 0);

        static::assertSame(['id', 'name', 'active'], array_keys($result));
        static::assertSame([1, 3], $result['id']->values());
        static::assertSame(['alice', 'charlie'], $result['name']->values());
        static::assertSame([true, false], $result['active']->values());
    }

    public function test_nested_list_of_lists(): void
    {
        $schema = Schema::with(NestedColumn::list('matrix', ListElement::list(ListElement::int32())));
        $rows = [
            ['matrix' => null],
            ['matrix' => []],
            ['matrix' => [[1, 2], [3]]],
            ['matrix' => [[4]]],
        ];

        $shredder = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()));
        $result = $shredder->shred($schema, $rows, 0);

        static::assertSame(['matrix.list.element.list.element'], array_keys($result));
        static::assertSame([1, 2, 3, 4], $result['matrix.list.element.list.element']->values());
    }

    public function test_struct_with_flat_children(): void
    {
        $schema = Schema::with(NestedColumn::structure('s', [
            FlatColumn::int32('a'),
            FlatColumn::string('b'),
        ]));
        $rows = [
            ['s' => null],
            ['s' => ['a' => 1, 'b' => 'x']],
            ['s' => ['a' => null, 'b' => 'y']],
        ];

        $shredder = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()));
        $result = $shredder->shred($schema, $rows, 0);

        static::assertSame(['s.a', 's.b'], array_keys($result));
        static::assertSame([1], $result['s.a']->values());
        static::assertSame(['x', 'y'], $result['s.b']->values());
    }

    public function test_shred_columns_equals_shred_of_the_same_rows(): void
    {
        $schema = Schema::with(
            FlatColumn::int32('id')->makeRequired(),
            FlatColumn::string('name'),
            NestedColumn::structure('address', [FlatColumn::string('city'), FlatColumn::string('zip')]),
            NestedColumn::list('tags', ListElement::string()),
            NestedColumn::map('metadata', MapKey::string(), MapValue::int32()),
        );
        $rows = [
            [
                'id' => 1,
                'name' => 'alice',
                'address' => ['city' => 'NYC', 'zip' => '10001'],
                'tags' => ['a', 'b'],
                'metadata' => ['k' => 1],
            ],
            ['id' => 2, 'name' => null, 'address' => null, 'tags' => null, 'metadata' => null],
            [
                'id' => 3,
                'name' => 'charlie',
                'address' => ['city' => 'LA', 'zip' => null],
                'tags' => [],
                'metadata' => [],
            ],
        ];
        $shredder = new DremelShredder(new DisabledValidator(), DataConverter::initialize(Options::default()));

        static::assertEquals(
            $shredder->shred($schema, $rows, 0),
            $shredder->shredColumns(
                $schema,
                [
                    'id' => [1, 2, 3],
                    'name' => ['alice', null, 'charlie'],
                    'address' => [['city' => 'NYC', 'zip' => '10001'], null, ['city' => 'LA', 'zip' => null]],
                    'tags' => [['a', 'b'], null, []],
                    'metadata' => [['k' => 1], null, []],
                ],
                3,
                0,
            ),
        );
    }

    public function test_shred_columns_writes_a_column_the_array_lacks_as_nulls(): void
    {
        $result = new DremelShredder(
            new DisabledValidator(),
            DataConverter::initialize(Options::default()),
        )->shredColumns(
            Schema::with(FlatColumn::int32('id'), FlatColumn::string('name')),
            ['id' => [1, 2], 'unknown' => ['x', 'y']],
            2,
            0,
        );

        static::assertSame(['id', 'name'], array_keys($result));
        static::assertSame([1, 2], $result['id']->values());
        static::assertSame([], $result['name']->values());
        static::assertSame([0, 0], $result['name']->definitionLevels());
    }

    public function test_shred_columns_names_the_writer_row_in_a_refusal(): void
    {
        $this->expectException(ValidationException::class);
        $this->expectExceptionMessageIsOrContains('Column "id" row 12: ');

        new DremelShredder(new ColumnDataValidator(), DataConverter::initialize(Options::default()))->shredColumns(
            Schema::with(FlatColumn::int32('id')),
            ['id' => [1, 2, 4_000_000_000]],
            3,
            10,
        );
    }
}
