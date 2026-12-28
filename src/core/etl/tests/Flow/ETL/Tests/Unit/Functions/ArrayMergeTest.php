<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\SchemaNotDerivableException;
use Flow\ETL\Functions\ArrayMerge;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Schema\Definition;
use Flow\Types\Exception\InvalidTypeException;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\ETL\DSL\config;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\structure_schema;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final class ArrayMergeTest extends FlowTestCase
{
    public function test_array_merge_in_strict_mode(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "integer".');

        new FunctionContext(flow_context(config()))->eval(
            ref('a')->arrayMerge(ref('b')),
            ['a' => 1, 'b' => ['b' => 2]],
            schema(int_schema('a'), map_schema('b', type_map(type_string(), type_integer()))),
        );
    }

    public function test_array_merge_two_array_row_entries(): void
    {
        static::assertSame(
            ['a' => 1, 'b' => 2],
            new FunctionContext(flow_context())->eval(
                ref('a')->arrayMerge(ref('b')),
                ['a' => ['a' => 1], 'b' => ['b' => 2]],
                schema(
                    map_schema('a', type_map(type_string(), type_integer())),
                    map_schema('b', type_map(type_string(), type_integer())),
                ),
            ),
        );
    }

    public function test_array_merge_two_lit_functions(): void
    {
        static::assertSame(
            ['a' => 1, 'b' => 2],
            new FunctionContext(flow_context())->eval(new ArrayMerge(lit(['a' => 1]), lit(['b' => 2])), [], schema()),
        );
    }

    public function test_array_merge_when_left_side_is_not_an_array(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "integer".');

        new FunctionContext(flow_context())->eval(
            ref('a')->arrayMerge(ref('b')),
            ['a' => 1, 'b' => ['b' => 2]],
            schema(int_schema('a'), map_schema('b', type_map(type_string(), type_integer()))),
        );
    }

    public function test_array_merge_when_right_side_is_not_an_array(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected type "array<mixed>", got "integer".');

        new FunctionContext(flow_context())->eval(
            ref('a')->arrayMerge(ref('b')),
            ['a' => ['a' => 1], 'b' => 2],
            schema(map_schema('a', type_map(type_string(), type_integer())), int_schema('b')),
        );
    }

    public function test_lists_without_a_common_element_type_refuse_to_declare(): void
    {
        $this->expectException(InvalidTypeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot combine types "boolean", "datetime"');

        new ReferenceResolver()
            ->resolve(
                ref('a')->arrayMerge(ref('b')),
                schema(list_schema('a', type_list(type_boolean())), list_schema('b', type_list(type_datetime()))),
            )
            ->returns();
    }

    public function test_array_merge_when_left_side_is_null(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('ArrayMerge function requires two non-null arrays');

        new FunctionContext(flow_context())->eval(
            ref('a')->arrayMerge(ref('b')),
            ['a' => null, 'b' => ['b' => 2]],
            schema(
                map_schema('a', type_map(type_string(), type_integer()), nullable: true),
                map_schema('b', type_map(type_string(), type_integer())),
            ),
        );
    }

    /**
     * @return Generator<string, array{array<array-key, string>, array<array-key, string>, array<array-key, string>, bool}>
     */
    public static function maps_to_merge(): Generator
    {
        yield 'integer keys' => [
            [7 => 'x', 1 => 'y', 3 => 'z'],
            [1 => 'q', 9 => 'w'],
            [7 => 'x', 1 => 'q', 3 => 'z', 9 => 'w'],
            false,
        ];
        yield 'text keys' => [
            [1 => 'x', 'b' => 'y'],
            ['b' => 'q', 7 => 'w'],
            [1 => 'x', 'b' => 'q', 7 => 'w'],
            true,
        ];
    }

    /**
     * @param array<array-key, string> $left
     * @param array<array-key, string> $right
     * @param array<array-key, string> $expected
     */
    #[DataProvider('maps_to_merge')]
    public function test_two_maps_merge_by_key(array $left, array $right, array $expected, bool $textKeys): void
    {
        $type = type_map($textKeys ? type_string() : type_integer(), type_string());
        $schema = schema(map_schema('a', $type), map_schema('b', $type));

        static::assertEquals(
            $type,
            new ReferenceResolver()
                ->resolve(ref('a')->arrayMerge(ref('b')), $schema)
                ->returns(),
        );
        static::assertSame($expected, new FunctionContext(flow_context())->eval(
            ref('a')->arrayMerge(ref('b')),
            ['a' => $left, 'b' => $right],
            $schema,
        ));
    }

    public function test_maps_of_different_types_declare_the_widened_map(): void
    {
        static::assertSame(
            'map<string, float>',
            new ReferenceResolver()
                ->resolve(
                    ref('a')->arrayMerge(ref('b')),
                    schema(
                        map_schema('a', type_map(type_integer(), type_integer())),
                        map_schema('b', type_map(type_string(), type_float())),
                    ),
                )
                ->returns()
                ->toString(),
        );
    }

    /**
     * @return Generator<string, array{Definition<mixed>, string}>
     */
    public static function operands_a_map_does_not_merge_with(): Generator
    {
        yield 'a list' => [list_schema('other', type_list(type_string())), 'list<string>'];
        yield 'a structure' => [
            structure_schema('other', type_structure(['q' => type_string()])),
            'structure{q: string}',
        ];
        yield 'a json' => [json_schema('other'), 'json'];
        yield 'a map without a common value type' => [
            map_schema('other', type_map(type_string(), type_boolean())),
            'map<string, boolean>',
        ];
    }

    /**
     * @param Definition<mixed> $other
     */
    #[DataProvider('operands_a_map_does_not_merge_with')]
    public function test_a_map_on_the_left_is_refused(Definition $other, string $declared): void
    {
        $this->expectException(SchemaNotDerivableException::class);
        $this->expectExceptionMessageIsOrContains(
            'one operand declares "map<integer, string>" and the other "'
            . $declared
            . '", a map merges only with a map. Cast the other operand to a map to merge by key, or use arrayValues() on the map to merge it with a list',
        );

        new ReferenceResolver()
            ->resolve(
                ref('map')->arrayMerge(ref('other')),
                schema(map_schema('map', type_map(type_integer(), type_string())), $other),
            )
            ->returns();
    }

    /**
     * @param Definition<mixed> $other
     */
    #[DataProvider('operands_a_map_does_not_merge_with')]
    public function test_a_map_on_the_right_is_refused(Definition $other, string $declared): void
    {
        $this->expectException(SchemaNotDerivableException::class);
        $this->expectExceptionMessageIsOrContains(
            'one operand declares "'
            . $declared
            . '" and the other "map<integer, string>", a map merges only with a map',
        );

        new ReferenceResolver()
            ->resolve(
                ref('other')->arrayMerge(ref('map')),
                schema($other, map_schema('map', type_map(type_integer(), type_string()))),
            )
            ->returns();
    }

    public function test_two_lists_are_appended(): void
    {
        static::assertSame(
            [1, 2, 3],
            new FunctionContext(flow_context())->eval(
                ref('a')->arrayMerge(ref('b')),
                ['a' => [1, 2], 'b' => [3]],
                schema(list_schema('a', type_list(type_integer())), list_schema('b', type_list(type_integer()))),
            ),
        );
    }

    public function test_two_structures_declare_an_array(): void
    {
        $schema = schema(
            structure_schema('a', type_structure(['p' => type_string()])),
            structure_schema('b', type_structure(['q' => type_string()])),
        );

        static::assertEquals(
            type_array(),
            new ReferenceResolver()
                ->resolve(ref('a')->arrayMerge(ref('b')), $schema)
                ->returns(),
        );
        static::assertSame(
            ['p' => 'x', 'q' => 'y'],
            new FunctionContext(flow_context())->eval(
                ref('a')->arrayMerge(ref('b')),
                ['a' => ['p' => 'x'], 'b' => ['q' => 'y']],
                $schema,
            ),
        );
    }
}
