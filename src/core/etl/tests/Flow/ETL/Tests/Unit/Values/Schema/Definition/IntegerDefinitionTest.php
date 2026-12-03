<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Values\Schema\Definition;

use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Schema\Definition;
use Flow\ETL\Values\Schema\Definition\BooleanDefinition;
use Flow\ETL\Values\Schema\Definition\FloatDefinition;
use Flow\ETL\Values\Schema\Definition\IntegerDefinition;
use Flow\ETL\Values\Schema\Metadata;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\null_schema;
use function Flow\ETL\DSL\string_schema;

final class IntegerDefinitionTest extends FlowTestCase
{
    public static function provideIsCompatibleCases(): Generator
    {
        yield 'same type and name' => [
            int_schema('id'),
            int_schema('id'),
            true,
        ];

        yield 'same type different name' => [
            int_schema('id'),
            int_schema('other'),
            false,
        ];

        yield 'not nullable with nullable' => [
            int_schema('id', false),
            int_schema('id', true),
            false,
        ];

        yield 'nullable with not nullable' => [
            int_schema('id', true),
            int_schema('id', false),
            true,
        ];
    }

    public static function provideMergeCases(): Generator
    {
        yield 'same type' => [
            int_schema('id'),
            int_schema('id'),
            int_schema('id'),
        ];

        yield 'makes nullable when other is nullable' => [
            int_schema('id', false),
            int_schema('id', true),
            int_schema('id', true),
        ];

        yield 'with string produces string' => [
            int_schema('col'),
            string_schema('col'),
            string_schema('col'),
        ];
    }

    public static function provideMergeWithExpectedTypeCases(): Generator
    {
        yield 'with float produces float' => [
            int_schema('col'),
            float_schema('col'),
            FloatDefinition::class,
        ];
    }

    public function test_add_metadata(): void
    {
        $def = int_schema('id');

        $withMeta = $def->addMetadata('key', 'value');

        static::assertTrue($withMeta->metadata()->has('key'));
        static::assertSame('value', $withMeta->metadata()->get('key'));
        static::assertFalse($def->metadata()->has('key'));
    }

    public function test_does_not_match_a_null_entry_when_not_nullable(): void
    {
        static::assertFalse(int_schema('col')->matches(null));
    }

    public function test_does_not_match_entry_with_different_type(): void
    {
        static::assertFalse(int_schema('col')->matches('value'));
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
        static::assertFalse(int_schema('id', false, Metadata::with('key', 'value1'))->isSame(int_schema(
            'id',
            false,
            Metadata::with('key', 'value2'),
        )));
    }

    public function test_is_same_with_different_nullability(): void
    {
        static::assertFalse(int_schema('id', true)->isSame(int_schema('id', false)));
    }

    public function test_is_same_with_different_type(): void
    {
        static::assertFalse(int_schema('id')->isSame(string_schema('id')));
    }

    public function test_is_same_with_identical_definition(): void
    {
        static::assertTrue(int_schema('id', true, Metadata::with('key', 'value'))->isSame(int_schema(
            'id',
            true,
            Metadata::with('key', 'value'),
        )));
    }

    public function test_make_nullable(): void
    {
        $def = int_schema('id', false);

        static::assertTrue($def->makeNullable()->isNullable());
        static::assertFalse($def->isNullable());
    }

    public function test_matches_entry_with_same_name_and_type(): void
    {
        static::assertTrue(int_schema('id')->matches(1));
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

    /**
     * @param Definition<mixed> $definition
     * @param Definition<mixed> $other
     * @param class-string $expectedClass
     */
    #[DataProvider('provideMergeWithExpectedTypeCases')]
    public function test_merge_produces_expected_type(
        Definition $definition,
        Definition $other,
        string $expectedClass,
    ): void {
        static::assertInstanceOf($expectedClass, $definition->merge($other));
    }

    public function test_merge_with_null_definition_keeps_original_type(): void
    {
        $merged = int_schema('col', false)->merge(null_schema('col'));

        static::assertInstanceOf(IntegerDefinition::class, $merged);
        static::assertTrue($merged->isNullable());
    }

    public function test_merge_when_this_is_null_definition(): void
    {
        $merged = null_schema('col')->merge(int_schema('col', false));

        static::assertInstanceOf(IntegerDefinition::class, $merged);
        static::assertTrue($merged->isNullable());
    }

    public function test_merge_with_different_entry_name_throws_exception(): void
    {
        $def = int_schema('id');

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Cannot merge different definitions, id and other');

        $def->merge(int_schema('other'));
    }

    public function test_merge_with_incompatible_type_falls_back_to_string(): void
    {
        static::assertSame('string', int_schema('col')->merge(new BooleanDefinition('col'))->type()->toString());
    }

    public function test_normalize(): void
    {
        $normalized = int_schema('id', true, Metadata::with('key', 'value'))->normalize();

        static::assertSame('id', $normalized['ref']);
        static::assertTrue($normalized['nullable']);
        static::assertArrayHasKey('type', $normalized);
        static::assertArrayHasKey('metadata', $normalized);
    }

    public function test_nullable_does_not_match_an_entry_of_a_different_type(): void
    {
        static::assertFalse(int_schema('col', true)->matches('value'));
    }

    public function test_nullable_matches_null(): void
    {
        static::assertTrue(int_schema('col', true)->matches(null));
    }

    public function test_nullable_matches_an_entry_with_a_non_null_value_of_its_type(): void
    {
        static::assertTrue(int_schema('col', true)->matches(1));
    }

    public function test_rename(): void
    {
        $def = int_schema('id');

        static::assertSame('new_id', $def->rename('new_id')->name());
        static::assertSame('id', $def->name());
    }

    public function test_set_metadata(): void
    {
        $def = int_schema('id');
        $metadata = Metadata::with('key', 'value');

        static::assertTrue($def->setMetadata($metadata)->metadata()->isEqual($metadata));
        static::assertTrue($def->metadata()->isEmpty());
    }

    public function test_type_returns_integer_type(): void
    {
        static::assertSame('integer', int_schema('id')->type()->toString());
    }

    public function test_merge_with_an_unrelated_type_falls_back_to_common_type(): void
    {
        static::assertSame('string', int_schema('col')->merge(bool_schema('col'))->type()->toString());
    }

    public function test_matches_refuses_null_unless_nullable(): void
    {
        static::assertFalse(int_schema('id')->matches(null));
        static::assertTrue(int_schema('id', nullable: true)->matches(null));
    }

    public function test_matches_a_value_of_its_type_only(): void
    {
        static::assertTrue(int_schema('id')->matches(1));
        static::assertFalse(int_schema('id')->matches('one'));
    }
}
