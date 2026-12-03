<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Values\Schema\Definition;

use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Foundation\Exception\UnsupportedUnionTypeException;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Schema\Definition;
use Flow\ETL\Values\Schema\Definition\BooleanDefinition;
use Flow\ETL\Values\Schema\Definition\MapDefinition;
use Flow\ETL\Values\Schema\Metadata;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\null_schema;
use function Flow\ETL\DSL\string_schema;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_empty_array;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function Flow\Types\DSL\type_union;

final class MapDefinitionTest extends FlowTestCase
{
    public function test_is_not_nullable_by_default(): void
    {
        static::assertFalse(new MapDefinition('a', type_map(type_string(), type_integer()))->isNullable());
    }

    public function test_a_map_of_another_name_is_not_compatible(): void
    {
        static::assertFalse(new MapDefinition('a', type_map(type_string(), type_integer()))->isCompatible(
            new MapDefinition('b', type_map(type_string(), type_integer())),
        ));
    }

    public function test_a_map_of_optional_values_is_compatible_with_itself(): void
    {
        static::assertTrue(new MapDefinition('a', type_map(type_string(), type_optional(type_integer())))->isCompatible(
            new MapDefinition('a', type_map(type_string(), type_optional(type_integer()))),
        ));
    }

    public static function provideIsCompatibleCases(): Generator
    {
        yield 'same type and name' => [
            map_schema('data', type_map(type_string(), type_integer())),
            map_schema('data', type_map(type_string(), type_integer())),
            true,
        ];

        yield 'same type different name' => [
            map_schema('data', type_map(type_string(), type_integer())),
            map_schema('other', type_map(type_string(), type_integer())),
            false,
        ];

        yield 'not nullable with nullable' => [
            map_schema('data', type_map(type_string(), type_integer()), false),
            map_schema('data', type_map(type_string(), type_integer()), true),
            false,
        ];

        yield 'nullable with not nullable' => [
            map_schema('data', type_map(type_string(), type_integer()), true),
            map_schema('data', type_map(type_string(), type_integer()), false),
            true,
        ];

        yield 'different key type' => [
            map_schema('data', type_map(type_string(), type_integer())),
            map_schema('data', type_map(type_integer(), type_integer())),
            false,
        ];

        yield 'different value type' => [
            map_schema('data', type_map(type_string(), type_integer())),
            map_schema('data', type_map(type_string(), type_string())),
            false,
        ];
    }

    public static function provideMergeCases(): Generator
    {
        yield 'same type' => [
            map_schema('data', type_map(type_string(), type_integer())),
            map_schema('data', type_map(type_string(), type_integer())),
            map_schema('data', type_map(type_string(), type_integer())),
        ];

        yield 'makes nullable when other is nullable' => [
            map_schema('data', type_map(type_string(), type_integer()), false),
            map_schema('data', type_map(type_string(), type_integer()), true),
            map_schema('data', type_map(type_string(), type_integer()), true),
        ];

        yield 'with string produces string' => [
            map_schema('col', type_map(type_string(), type_integer())),
            string_schema('col'),
            string_schema('col'),
        ];

        yield 'different value type widens the value, staying a map' => [
            map_schema('col', type_map(type_string(), type_integer())),
            map_schema('col', type_map(type_string(), type_string())),
            map_schema('col', type_map(type_string(), type_string())),
        ];

        yield 'numeric value types promote to float' => [
            map_schema('col', type_map(type_string(), type_integer())),
            map_schema('col', type_map(type_string(), type_float())),
            map_schema('col', type_map(type_string(), type_float())),
        ];

        yield 'different key type widens the key to string' => [
            map_schema('col', type_map(type_integer(), type_integer())),
            map_schema('col', type_map(type_string(), type_integer())),
            map_schema('col', type_map(type_string(), type_integer())),
        ];
    }

    public function test_add_metadata(): void
    {
        $def = map_schema('data', type_map(type_string(), type_integer()));

        $withMeta = $def->addMetadata('key', 'value');

        static::assertTrue($withMeta->metadata()->has('key'));
        static::assertSame('value', $withMeta->metadata()->get('key'));
        static::assertFalse($def->metadata()->has('key'));
    }

    public function test_does_not_match_a_null_entry_when_not_nullable(): void
    {
        static::assertFalse(map_schema('col', type_map(type_string(), type_integer()))->matches(null));
    }

    public function test_does_not_match_an_entry_of_a_different_map_instantiation(): void
    {
        static::assertFalse(map_schema('col', type_map(type_string(), type_integer()))->matches(['a' => 'x']));
    }

    public function test_does_not_match_entry_with_different_type(): void
    {
        static::assertFalse(map_schema('col', type_map(type_string(), type_integer()))->matches(1));
    }

    public function test_array_value_is_projected_to_json(): void
    {
        static::assertSame(
            'map<string, json>',
            map_schema('data', type_map(type_string(), type_array()))->type()->toString(),
        );
    }

    public function test_empty_array_value_is_projected_to_json(): void
    {
        static::assertSame(
            'map<string, json>',
            map_schema('data', type_map(type_string(), type_empty_array()))->type()->toString(),
        );
    }

    /**
     * @param Definition<mixed> $definition
     * @param Definition<mixed> $other
     */
    #[DataProvider('provideIsCompatibleCases')]
    public function test_is_compatible(Definition $definition, Definition $other, bool $expected): void
    {
        static::assertSame($expected, $definition->isCompatible($other));
    }

    public function test_is_same_with_different_metadata(): void
    {
        static::assertFalse(map_schema(
            'data',
            type_map(type_string(), type_integer()),
            false,
            Metadata::with('key', 'value1'),
        )->isSame(map_schema('data', type_map(type_string(), type_integer()), false, Metadata::with('key', 'value2'))));
    }

    public function test_is_same_with_different_nullability(): void
    {
        static::assertFalse(map_schema('data', type_map(type_string(), type_integer()), true)->isSame(map_schema(
            'data',
            type_map(type_string(), type_integer()),
            false,
        )));
    }

    public function test_is_same_with_different_type(): void
    {
        static::assertFalse(map_schema('data', type_map(type_string(), type_integer()))->isSame(string_schema('data')));
    }

    public function test_is_same_with_identical_definition(): void
    {
        static::assertTrue(map_schema(
            'data',
            type_map(type_string(), type_integer()),
            true,
            Metadata::with('key', 'value'),
        )->isSame(map_schema('data', type_map(type_string(), type_integer()), true, Metadata::with('key', 'value'))));
    }

    public function test_is_same_is_field_order_sensitive_for_nested_structures(): void
    {
        static::assertFalse(map_schema('data', type_map(type_string(), type_structure([
            'a' => type_integer(),
            'b' => type_string(),
        ])))->isSame(map_schema('data', type_map(type_string(), type_structure([
            'b' => type_string(),
            'a' => type_integer(),
        ])))));
    }

    public function test_make_nullable(): void
    {
        $def = map_schema('data', type_map(type_string(), type_integer()), false);

        static::assertTrue($def->makeNullable()->isNullable());
        static::assertFalse($def->isNullable());
    }

    public function test_matches_an_empty_map_entry_of_a_different_instantiation(): void
    {
        static::assertTrue(map_schema('col', type_map(type_string(), type_integer()))->matches([]));
    }

    public function test_matches_and_is_compatible_agree_on_a_different_instantiation(): void
    {
        $def = map_schema('col', type_map(type_string(), type_integer()));

        static::assertFalse($def->matches(['a' => 'x']));
        static::assertFalse($def->isCompatible(map_schema('col', type_map(type_string(), type_string()))));
    }

    public function test_matches_entry_with_same_name_and_type(): void
    {
        static::assertTrue(map_schema('data', type_map(type_string(), type_integer()))->matches(['a' => 1, 'b' => 2]));
    }

    /**
     * @param Definition<mixed> $definition
     * @param Definition<mixed> $other
     * @param Definition<mixed> $expected
     */
    #[DataProvider('provideMergeCases')]
    public function test_merge(Definition $definition, Definition $other, Definition $expected): void
    {
        static::assertEquals($expected, $definition->merge($other));
    }

    public function test_merge_with_null_definition_keeps_original_type(): void
    {
        $merged = map_schema('col', type_map(type_string(), type_integer()), false)->merge(null_schema('col'));

        static::assertInstanceOf(MapDefinition::class, $merged);
        static::assertTrue($merged->isNullable());
    }

    public function test_merge_when_this_is_null_definition(): void
    {
        $merged = null_schema('col')->merge(map_schema('col', type_map(type_string(), type_integer()), false));

        static::assertInstanceOf(MapDefinition::class, $merged);
        static::assertTrue($merged->isNullable());
    }

    public function test_merge_with_different_entry_name_throws_exception(): void
    {
        $def = map_schema('data', type_map(type_string(), type_integer()));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot merge different definitions, data and other');

        $def->merge(map_schema('other', type_map(type_string(), type_integer())));
    }

    public function test_merge_with_incompatible_type_falls_back_to_string(): void
    {
        static::assertSame(
            'string',
            map_schema('col', type_map(type_string(), type_integer()))
                ->merge(new BooleanDefinition('col'))
                ->type()
                ->toString(),
        );
    }

    public function test_normalize(): void
    {
        $normalized = map_schema(
            'data',
            type_map(type_string(), type_integer()),
            true,
            Metadata::with('key', 'value'),
        )->normalize();

        static::assertSame('data', $normalized['ref']);
        static::assertTrue($normalized['nullable']);
        static::assertArrayHasKey('type', $normalized);
        static::assertArrayHasKey('metadata', $normalized);
    }

    public function test_nullable_does_not_match_an_entry_of_a_different_type(): void
    {
        static::assertFalse(map_schema('col', type_map(type_string(), type_integer()), true)->matches(1));
    }

    public function test_nullable_matches_null(): void
    {
        static::assertTrue(map_schema('col', type_map(type_string(), type_integer()), true)->matches(null));
    }

    public function test_nullable_matches_an_entry_with_a_non_null_value_of_its_type(): void
    {
        static::assertTrue(map_schema('col', type_map(type_string(), type_integer()), true)->matches(['a' => 1]));
    }

    public function test_rename(): void
    {
        $def = map_schema('data', type_map(type_string(), type_integer()));

        static::assertSame('new_data', $def->rename('new_data')->name());
        static::assertSame('data', $def->name());
    }

    public function test_set_metadata(): void
    {
        $def = map_schema('data', type_map(type_string(), type_integer()));
        $metadata = Metadata::with('key', 'value');

        static::assertTrue($def->setMetadata($metadata)->metadata()->isEqual($metadata));
        static::assertTrue($def->metadata()->isEmpty());
    }

    public function test_type_returns_map_type(): void
    {
        static::assertStringContainsString(
            'map',
            map_schema('data', type_map(type_string(), type_integer()))->type()->toString(),
        );
    }

    public function test_merge_with_an_unrelated_type_falls_back_to_common_type(): void
    {
        static::assertSame(
            'string',
            map_schema('col', type_map(type_string(), type_integer()))->merge(bool_schema('col'))->type()->toString(),
        );
    }

    public function test_a_union_value_is_refused_naming_the_column(): void
    {
        $this->expectException(UnsupportedUnionTypeException::class);
        $this->expectExceptionMessageIsOrContains('Column "tags" cannot hold elements of type "integer|string"');

        map_schema('tags', type_map(type_string(), type_union(type_integer(), type_string())));
    }
}
