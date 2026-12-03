<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Values\Schema\Definition;

use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Foundation\Exception\UnsupportedUnionTypeException;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Schema\Definition;
use Flow\ETL\Values\Schema\Definition\BooleanDefinition;
use Flow\ETL\Values\Schema\Definition\StructureDefinition;
use Flow\ETL\Values\Schema\Metadata;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\null_schema;
use function Flow\ETL\DSL\string_schema;
use function Flow\ETL\DSL\structure_schema;
use function Flow\Types\DSL\structure_element;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_empty_array;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_null;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function Flow\Types\DSL\type_union;

final class StructureDefinitionTest extends FlowTestCase
{
    public function test_is_not_nullable_by_default(): void
    {
        static::assertFalse(new StructureDefinition('a', type_structure(['id' => type_integer()]))->isNullable());
    }

    public function test_an_absent_optional_element_does_not_skip_the_elements_after_it(): void
    {
        static::assertFalse(new StructureDefinition('s', type_structure([
            'a' => structure_element('a', type_integer(), optional: true),
            'b' => type_integer(),
        ]))->isCompatible(new StructureDefinition('s', type_structure(['b' => type_string()]))));
    }

    public static function provideIsCompatibleCases(): Generator
    {
        yield 'same type and name' => [
            structure_schema('data', type_structure(['name' => type_string(), 'age' => type_integer()])),
            structure_schema('data', type_structure(['name' => type_string(), 'age' => type_integer()])),
            true,
        ];

        yield 'same type different name' => [
            structure_schema('data', type_structure(['name' => type_string()])),
            structure_schema('other', type_structure(['name' => type_string()])),
            false,
        ];

        yield 'not nullable with nullable' => [
            structure_schema('data', type_structure(['name' => type_string()]), false),
            structure_schema('data', type_structure(['name' => type_string()]), true),
            false,
        ];

        yield 'nullable with not nullable' => [
            structure_schema('data', type_structure(['name' => type_string()]), true),
            structure_schema('data', type_structure(['name' => type_string()]), false),
            true,
        ];

        yield 'different element types' => [
            structure_schema('data', type_structure(['name' => type_string()])),
            structure_schema('data', type_structure(['name' => type_integer()])),
            false,
        ];

        yield 'different element count' => [
            structure_schema('data', type_structure(['name' => type_string()])),
            structure_schema('data', type_structure(['name' => type_string(), 'age' => type_integer()])),
            false,
        ];

        yield 'declared optional, given present as required' => [
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'nickname' => structure_element('nickname', type_string(), optional: true),
            ])),
            structure_schema('data', type_structure(['id' => type_integer(), 'nickname' => type_string()])),
            true,
        ];

        yield 'declared optional, given present as optional' => [
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'nickname' => structure_element('nickname', type_string(), optional: true),
            ])),
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'nickname' => structure_element('nickname', type_string(), optional: true),
            ])),
            true,
        ];

        yield 'declared optional, given absent' => [
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'nickname' => structure_element('nickname', type_string(), optional: true),
            ])),
            structure_schema('data', type_structure(['id' => type_integer()])),
            true,
        ];

        yield 'declared optional, given present with a different type' => [
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'nickname' => structure_element('nickname', type_string(), optional: true),
            ])),
            structure_schema('data', type_structure(['id' => type_integer(), 'nickname' => type_boolean()])),
            false,
        ];

        yield 'declared required, given optional so it may be absent' => [
            structure_schema('data', type_structure(['id' => type_integer(), 'nickname' => type_string()])),
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'nickname' => structure_element('nickname', type_string(), optional: true),
            ])),
            false,
        ];

        yield 'declared required, given absent' => [
            structure_schema('data', type_structure(['id' => type_integer(), 'nickname' => type_string()])),
            structure_schema('data', type_structure(['id' => type_integer()])),
            false,
        ];

        yield 'an undeclared key is rejected' => [
            structure_schema('data', type_structure(['id' => type_integer()])),
            structure_schema('data', type_structure(['id' => type_integer(), 'nickname' => type_string()])),
            false,
        ];

        yield 'an undeclared optional key is rejected' => [
            structure_schema('data', type_structure(['id' => type_integer()])),
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'nickname' => structure_element('nickname', type_string(), optional: true),
            ])),
            false,
        ];

        yield 'declared optional element accepts a null value' => [
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'nickname' => type_optional(type_string()),
            ])),
            structure_schema('data', type_structure(['id' => type_integer(), 'nickname' => type_null()])),
            true,
        ];

        yield 'declared required element rejects a null value' => [
            structure_schema('data', type_structure(['id' => type_integer(), 'nickname' => type_string()])),
            structure_schema('data', type_structure(['id' => type_integer(), 'nickname' => type_null()])),
            false,
        ];

        yield 'nested structure element compatibility recurses' => [
            structure_schema('data', type_structure([
                'user' => type_structure([
                    'id' => type_integer(),
                    'nickname' => structure_element('nickname', type_string(), optional: true),
                ]),
            ])),
            structure_schema('data', type_structure([
                'user' => type_structure(['id' => type_integer(), 'nickname' => type_string()]),
            ])),
            true,
        ];
    }

    public static function provideMergeCases(): Generator
    {
        yield 'same type' => [
            structure_schema('data', type_structure(['name' => type_string()])),
            structure_schema('data', type_structure(['name' => type_string()])),
            structure_schema('data', type_structure(['name' => type_string()])),
        ];

        yield 'makes nullable when other is nullable' => [
            structure_schema('data', type_structure(['name' => type_string()]), false),
            structure_schema('data', type_structure(['name' => type_string()]), true),
            structure_schema('data', type_structure(['name' => type_string()]), true),
        ];

        yield 'with string produces string' => [
            structure_schema('col', type_structure(['name' => type_string()])),
            string_schema('col'),
            string_schema('col'),
        ];

        yield 'key missing on one side becomes optional' => [
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'email' => type_string(),
                'nickname' => type_string(),
            ])),
            structure_schema('data', type_structure(['id' => type_integer(), 'email' => type_string()])),
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'email' => type_string(),
                'nickname' => structure_element('nickname', type_string(), optional: true),
            ])),
        ];

        yield 'null and a type become optional of that type' => [
            structure_schema('data', type_structure(['id' => type_integer(), 'name' => type_string()])),
            structure_schema('data', type_structure(['id' => type_integer(), 'name' => type_null()])),
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'name' => type_optional(type_string()),
            ])),
        ];

        yield 'null on the left and a type on the right' => [
            structure_schema('data', type_structure(['id' => type_integer(), 'name' => type_null()])),
            structure_schema('data', type_structure(['id' => type_integer(), 'name' => type_string()])),
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'name' => type_optional(type_string()),
            ])),
        ];

        yield 'null on both sides stays null' => [
            structure_schema('data', type_structure(['name' => type_null()])),
            structure_schema('data', type_structure(['name' => type_null()])),
            structure_schema('data', type_structure(['name' => type_null()])),
        ];

        yield 'null and an already optional type does not double wrap' => [
            structure_schema('data', type_structure(['name' => type_null()])),
            structure_schema('data', type_structure(['name' => type_optional(type_string())])),
            structure_schema('data', type_structure(['name' => type_optional(type_string())])),
        ];

        yield 'a type and its optional collapse to the optional' => [
            structure_schema('data', type_structure(['name' => type_string()])),
            structure_schema('data', type_structure(['name' => type_optional(type_string())])),
            structure_schema('data', type_structure(['name' => type_optional(type_string())])),
        ];

        yield 'optional on the left and a bare type on the right' => [
            structure_schema('data', type_structure(['name' => type_optional(type_string())])),
            structure_schema('data', type_structure(['name' => type_string()])),
            structure_schema('data', type_structure(['name' => type_optional(type_string())])),
        ];

        yield 'optional element on either side stays optional' => [
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'name' => structure_element('name', type_string(), optional: true),
            ])),
            structure_schema('data', type_structure(['id' => type_integer(), 'name' => type_string()])),
            structure_schema('data', type_structure([
                'id' => type_integer(),
                'name' => structure_element('name', type_string(), optional: true),
            ])),
        ];

        yield 'identical structures merge to themselves' => [
            structure_schema('data', type_structure(['id' => type_integer()])),
            structure_schema('data', type_structure(['id' => type_integer()])),
            structure_schema('data', type_structure(['id' => type_integer()])),
        ];

        yield 'disjoint keys stay a structure, both optional' => [
            structure_schema('col', type_structure(['name' => type_string()])),
            structure_schema('col', type_structure(['age' => type_integer()])),
            structure_schema('col', type_structure([
                'name' => structure_element('name', type_string(), optional: true),
                'age' => structure_element('age', type_integer(), optional: true),
            ])),
        ];

        yield 'conflicting element widens to string instead of collapsing to json' => [
            structure_schema('col', type_structure(['name' => type_string()])),
            structure_schema('col', type_structure(['name' => type_integer()])),
            structure_schema('col', type_structure(['name' => type_string()])),
        ];

        yield 'one conflicting element does not discard the others' => [
            structure_schema('col', type_structure(['id' => type_integer(), 'name' => type_string()])),
            structure_schema('col', type_structure(['id' => type_integer(), 'name' => type_boolean()])),
            structure_schema('col', type_structure(['id' => type_integer(), 'name' => type_string()])),
        ];
    }

    public function test_add_metadata(): void
    {
        $def = structure_schema('data', type_structure(['name' => type_string()]));

        $withMeta = $def->addMetadata('key', 'value');

        static::assertTrue($withMeta->metadata()->has('key'));
        static::assertSame('value', $withMeta->metadata()->get('key'));
        static::assertFalse($def->metadata()->has('key'));
    }

    public function test_does_not_match_a_null_entry_when_not_nullable(): void
    {
        static::assertFalse(structure_schema('col', type_structure(['name' => type_string()]))->matches(null));
    }

    public function test_does_not_match_an_entry_of_a_different_structure_instantiation(): void
    {
        static::assertFalse(structure_schema('col', type_structure(['a' => type_integer()]))->matches(['b' => 'x']));
    }

    public function test_does_not_match_an_entry_with_undeclared_elements(): void
    {
        static::assertFalse(structure_schema('col', type_structure(['a' => type_integer()]))->matches([
            'a' => 1,
            'b' => 'x',
        ]));
    }

    public function test_does_not_match_entry_with_different_type(): void
    {
        static::assertFalse(structure_schema('col', type_structure(['name' => type_string()]))->matches(1));
    }

    public function test_array_element_is_projected_to_json(): void
    {
        static::assertSame(
            'structure{data: json, nested: structure{items: list<json>}}',
            structure_schema('body', type_structure([
                'data' => type_array(),
                'nested' => type_structure(['items' => type_list(type_array())]),
            ]))
                ->type()
                ->toString(),
        );
    }

    public function test_empty_array_element_is_projected_to_json(): void
    {
        static::assertSame(
            'structure{data: json, nested: structure{items: list<json>}}',
            structure_schema('body', type_structure([
                'data' => type_empty_array(),
                'nested' => type_structure(['items' => type_list(type_empty_array())]),
            ]))
                ->type()
                ->toString(),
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
        static::assertFalse(structure_schema(
            'data',
            type_structure(['name' => type_string()]),
            false,
            Metadata::with('key', 'value1'),
        )->isSame(structure_schema(
            'data',
            type_structure(['name' => type_string()]),
            false,
            Metadata::with('key', 'value2'),
        )));
    }

    public function test_is_same_with_different_nullability(): void
    {
        static::assertFalse(structure_schema(
            'data',
            type_structure(['name' => type_string()]),
            true,
        )->isSame(structure_schema('data', type_structure(['name' => type_string()]), false)));
    }

    public function test_is_same_with_different_type(): void
    {
        static::assertFalse(structure_schema('data', type_structure(['name' => type_string()]))->isSame(string_schema(
            'data',
        )));
    }

    public function test_is_same_with_identical_definition(): void
    {
        static::assertTrue(structure_schema(
            'data',
            type_structure(['name' => type_string()]),
            true,
            Metadata::with('key', 'value'),
        )->isSame(structure_schema(
            'data',
            type_structure(['name' => type_string()]),
            true,
            Metadata::with('key', 'value'),
        )));
    }

    public function test_make_nullable(): void
    {
        $def = structure_schema('data', type_structure(['name' => type_string()]), false);

        static::assertTrue($def->makeNullable()->isNullable());
        static::assertFalse($def->isNullable());
    }

    public function test_matches_and_is_compatible_agree_on_a_different_instantiation(): void
    {
        $def = structure_schema('col', type_structure(['a' => type_integer()]));

        static::assertFalse($def->matches(['b' => 'x']));
        static::assertFalse($def->isCompatible(structure_schema('col', type_structure(['b' => type_string()]))));
    }

    public function test_matches_entry_with_same_name_and_type(): void
    {
        static::assertTrue(structure_schema('data', type_structure(['name' => type_string()]))->matches([
            'name' => 'John',
        ]));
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
        $merged = structure_schema('col', type_structure(['name' => type_string()]), false)->merge(null_schema('col'));

        static::assertInstanceOf(StructureDefinition::class, $merged);
        static::assertTrue($merged->isNullable());
    }

    public function test_merge_when_this_is_null_definition(): void
    {
        $merged = null_schema('col')->merge(structure_schema('col', type_structure(['name' => type_string()]), false));

        static::assertInstanceOf(StructureDefinition::class, $merged);
        static::assertTrue($merged->isNullable());
    }

    public function test_merge_with_different_entry_name_throws_exception(): void
    {
        $def = structure_schema('data', type_structure(['name' => type_string()]));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot merge different definitions, data and other');

        $def->merge(structure_schema('other', type_structure(['name' => type_string()])));
    }

    public function test_merge_with_incompatible_type_falls_back_to_string(): void
    {
        static::assertSame(
            'string',
            structure_schema('col', type_structure(['name' => type_string()]))
                ->merge(new BooleanDefinition('col'))
                ->type()
                ->toString(),
        );
    }

    public function test_normalize(): void
    {
        $normalized = structure_schema(
            'data',
            type_structure(['name' => type_string()]),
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
        static::assertFalse(structure_schema('col', type_structure(['name' => type_string()]), true)->matches(1));
    }

    public function test_nullable_matches_null(): void
    {
        static::assertTrue(structure_schema('col', type_structure(['name' => type_string()]), true)->matches(null));
    }

    public function test_nullable_matches_an_entry_with_a_non_null_value_of_its_type(): void
    {
        static::assertTrue(structure_schema('col', type_structure(['name' => type_string()]), true)->matches([
            'name' => 'John',
        ]));
    }

    public function test_rename(): void
    {
        $def = structure_schema('data', type_structure(['name' => type_string()]));

        static::assertSame('new_data', $def->rename('new_data')->name());
        static::assertSame('data', $def->name());
    }

    public function test_set_metadata(): void
    {
        $def = structure_schema('data', type_structure(['name' => type_string()]));
        $metadata = Metadata::with('key', 'value');

        static::assertTrue($def->setMetadata($metadata)->metadata()->isEqual($metadata));
        static::assertTrue($def->metadata()->isEmpty());
    }

    public function test_type_returns_structure_type(): void
    {
        static::assertStringContainsString(
            'structure',
            structure_schema('data', type_structure(['name' => type_string()]))->type()->toString(),
        );
    }

    public function test_merge_with_an_unrelated_type_falls_back_to_common_type(): void
    {
        static::assertSame(
            'string',
            structure_schema('col', type_structure(['a' => type_integer()]))
                ->merge(bool_schema('col'))
                ->type()
                ->toString(),
        );
    }

    public function test_a_union_element_is_refused_naming_the_column(): void
    {
        $this->expectException(UnsupportedUnionTypeException::class);
        $this->expectExceptionMessageIsOrContains('Column "tags" cannot hold elements of type "integer|string"');

        structure_schema('tags', type_structure(['x' => type_union(type_integer(), type_string())]));
    }
}
