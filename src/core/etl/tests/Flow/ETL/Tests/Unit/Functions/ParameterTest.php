<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use DateTimeImmutable;
use DateTimeInterface;
use DOMAttr;
use DOMDocument;
use DOMElement;
use Flow\Doctrine\Bulk\SQLParametersStyle;
use Flow\ETL\Foundation\Exception\EvaluationException;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\Parameter;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Functions\String\StringStyles;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\RowsMother;
use Flow\ETL\Tests\Mother\XmlMother;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use stdClass;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\json_schema;
use function Flow\ETL\DSL\list_schema;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\map_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;

final class ParameterTest extends FlowTestCase
{
    public static function boolean_data_provider(): Generator
    {
        yield 'string true' => ['true', true];
        yield 'string false' => ['false', true];
        yield 'string empty' => ['', false];
        yield 'string zero' => ['0', false];
        yield 'string one' => ['1', true];
        yield 'integer zero' => [0, false];
        yield 'integer one' => [1, true];
        yield 'integer negative' => [-1, true];
        yield 'float zero' => [0.0, false];
        yield 'float positive' => [1.5, true];
        yield 'boolean true' => [true, true];
        yield 'boolean false' => [false, false];
        yield 'null propagates' => [null, null];
    }

    public static function int_data_provider(): Generator
    {
        yield 'valid integer' => [42, null, 42];
        yield 'zero integer' => [0, null, 0];
        yield 'negative integer' => [-123, null, -123];
        yield 'null with default' => [null, 99, 99];
        yield 'null without default' => [null, null, null];
    }

    public static function number_data_provider(): Generator
    {
        yield 'integer' => [42, null, 42];
        yield 'float' => [3.14, null, 3.14];
        yield 'zero' => [0, null, 0];
        yield 'negative integer' => [-42, null, -42];
        yield 'negative float' => [-3.14, null, -3.14];
        yield 'integer as string' => ['99', null, 99];
        yield 'float as string' => ['99.5', null, 99.5];
        yield 'negative integer as string' => ['-42', null, -42];
        yield 'negative float as string' => ['-3.14', null, -3.14];
        yield 'null with default' => [null, 99, 99];
        yield 'null without default' => [null, null, null];
    }

    public static function string_data_provider(): Generator
    {
        yield 'valid string' => ['hello', null, 'hello'];
        yield 'empty string' => ['', null, ''];
        yield 'numeric string' => ['123', null, '123'];
        yield 'null with default' => [null, 'default', 'default'];
        yield 'null without default' => [null, null, null];
    }

    public function test_as_array_with_empty_array(): void
    {
        static::assertSame(
            [[]],
            new Parameter(lit([]))->asArrays(RowsMother::sequentialIds(1), flow_context()->backend()),
        );
    }

    public function test_as_array_with_valid_array(): void
    {
        static::assertSame(
            [['key' => 'value', 'number' => 42]],
            new Parameter(lit(['key' => 'value', 'number' => 42]))->asArrays(
                RowsMother::sequentialIds(1),
                flow_context()->backend(),
            ),
        );
    }

    public function test_as_arrays_reads_a_json_column_as_arrays(): void
    {
        static::assertSame(
            [['a' => 1], null],
            new Parameter(new ReferenceResolver()->resolve(
                ref('j'),
                array_to_rows([
                    ['j' => '{"a":1}'],
                    ['j' => null],
                ], schema(json_schema('j', nullable: true)))->schema(),
            ))->asArrays(array_to_rows([
                ['j' => '{"a":1}'],
                ['j' => null],
            ], schema(json_schema('j', nullable: true))), flow_context()->backend()),
        );
    }

    public function test_as_integer_column_reads_an_integer_column_as_is_and_nulls_as_integer_nulls(): void
    {
        $rows = array_to_rows([['i' => 1], ['i' => 2]], schema(int_schema('i')));
        $integers = new Parameter(new ReferenceResolver()->resolve(ref('i'), $rows->schema()))->asIntegerColumn(
            $rows,
            flow_context()->backend(),
        );
        $nulls = new Parameter(lit(null))->asIntegerColumn(RowsMother::sequentialIds(2), flow_context()->backend());

        static::assertSame([[1, 2], 'integer'], [$integers->values(), $integers->type()->toString()]);
        static::assertSame([[null, null], 'integer'], [$nulls->values(), $nulls->type()->toString()]);
    }

    public function test_as_integer_column_throws_on_a_non_integer_value(): void
    {
        $rows = array_to_rows([['s' => 'a']], schema(str_schema('s')));

        $this->expectException(EvaluationException::class);

        new Parameter(new ReferenceResolver()->resolve(ref('s'), $rows->schema()))->asIntegerColumn(
            $rows,
            flow_context()->backend(),
        );
    }

    public function test_as_string_column_returns_a_string_column_as_it_is(): void
    {
        $rows = array_to_rows([['s' => 'a'], ['s' => 'b']], schema(str_schema('s')));

        static::assertSame(
            $rows->column('s'),
            new Parameter(new ReferenceResolver()->resolve(ref('s'), $rows->schema()))->asStringColumn(
                $rows,
                flow_context()->backend(),
            ),
        );
    }

    public function test_as_string_column_builds_a_string_column_from_untyped_strings(): void
    {
        $rows = array_to_rows([
            ['m' => ['k' => 'a']],
            ['m' => ['k' => 'b']],
        ], schema(map_schema('m', type_map(type_string(), type_string()))));
        $strings = new Parameter(new ReferenceResolver()->resolve(
            ref('m')->arrayGet('k'),
            $rows->schema(),
        ))->asStringColumn($rows, flow_context()->backend());

        static::assertSame([['a', 'b'], 'string'], [$strings->values(), $strings->type()->toString()]);
    }

    public function test_as_string_column_refuses_an_integer_with_its_row(): void
    {
        $rows = array_to_rows([['i' => null], ['i' => 12]], schema(int_schema('i', nullable: true)));

        try {
            new Parameter(new ReferenceResolver()->resolve(ref('i'), $rows->schema()))->asStringColumn(
                $rows,
                flow_context()->backend(),
            );
            static::fail('an integer was read as a string');
        } catch (EvaluationException $e) {
            static::assertSame(1, $e->rowIndex);
            static::assertSame('Expected type "string", got "integer".', $e->getPrevious()?->getMessage());
        }
    }

    public function test_as_number_column_takes_an_integer_or_a_float_column(): void
    {
        $rows = array_to_rows([['i' => 1, 'f' => 1.5]], schema(int_schema('i'), float_schema('f')));
        $resolver = new ReferenceResolver();

        static::assertSame([[1], [1.5]], [
            new Parameter($resolver->resolve(ref('i'), $rows->schema()))
                ->asNumberColumn($rows, flow_context()->backend())
                ->values(),
            new Parameter($resolver->resolve(ref('f'), $rows->schema()))
                ->asNumberColumn($rows, flow_context()->backend())
                ->values(),
        ]);
    }

    public function test_as_number_column_refuses_another_column_type(): void
    {
        $rows = array_to_rows([['s' => 'a']], schema(str_schema('s')));

        $this->expectExceptionObject(new InvalidArgumentException('Expected an integer or float column, got "string"'));

        new Parameter(new ReferenceResolver()->resolve(ref('s'), $rows->schema()))->asNumberColumn(
            $rows,
            flow_context()->backend(),
        );
    }

    public function test_as_array_throws_on_a_malformed_value(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new Parameter(lit('not an array'))->asArrays(RowsMother::sequentialIds(1), flow_context()->backend());
    }

    public function test_as_array_propagates_null(): void
    {
        static::assertSame(
            [null],
            new Parameter(lit(null))->asArrays(RowsMother::sequentialIds(1), flow_context()->backend()),
        );
    }

    /**
     * @param null|bool $expected
     */
    #[DataProvider('boolean_data_provider')]
    public function test_as_boolean(mixed $input, ?bool $expected): void
    {
        static::assertSame(
            [$expected],
            new Parameter(lit($input))->asBooleans(RowsMother::sequentialIds(1), flow_context()->backend()),
        );
    }

    public function test_as_booleans_reads_a_boolean_column_as_is(): void
    {
        static::assertSame(
            [true, null, false],
            new Parameter(new ReferenceResolver()->resolve(
                ref('b'),
                array_to_rows([
                    ['b' => true],
                    ['b' => null],
                    ['b' => false],
                ], schema(bool_schema('b', nullable: true)))->schema(),
            ))->asBooleans(array_to_rows([
                ['b' => true],
                ['b' => null],
                ['b' => false],
            ], schema(bool_schema('b', nullable: true))), flow_context()->backend()),
        );
    }

    public function test_as_booleans_reads_every_row_of_an_integer_column(): void
    {
        $rows = array_to_rows([['i' => null], ['i' => 1], ['i' => 0]], schema(int_schema('i', nullable: true)));

        static::assertSame(
            [null, true, false],
            new Parameter(new ReferenceResolver()->resolve(ref('i'), $rows->schema()))->asBooleans(
                $rows,
                flow_context()->backend(),
            ),
        );
    }

    public function test_as_arrays_reads_every_row_after_a_null(): void
    {
        $rows = array_to_rows([
            ['m' => null],
            ['m' => ['k' => 'a']],
        ], schema(map_schema('m', type_map(type_string(), type_string()), nullable: true)));

        static::assertSame(
            [null, ['k' => 'a']],
            new Parameter(new ReferenceResolver()->resolve(ref('m'), $rows->schema()))->asArrays(
                $rows,
                flow_context()->backend(),
            ),
        );
    }

    public function test_as_numbers_reads_every_row_of_a_string_column(): void
    {
        $rows = array_to_rows([['s' => null], ['s' => '2'], ['s' => '3']], schema(str_schema('s', nullable: true)));

        static::assertSame(
            [7, 2, 3],
            new Parameter(new ReferenceResolver()->resolve(ref('s'), $rows->schema()))->asNumbers(
                $rows,
                flow_context()->backend(),
                7,
            ),
        );
    }

    public function test_as_boolean_throws_on_a_malformed_value(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new Parameter(lit(['value']))->asBooleans(RowsMother::sequentialIds(1), flow_context()->backend());
    }

    public function test_as_enum_propagates_null(): void
    {
        static::assertSame(
            [null],
            new Parameter(lit(null))->asEnums(
                RowsMother::sequentialIds(1),
                flow_context()->backend(),
                SQLParametersStyle::class,
            ),
        );
    }

    public function test_as_enum_throws_on_a_malformed_value(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new Parameter(lit('not an enum'))->asEnums(
            RowsMother::sequentialIds(1),
            flow_context()->backend(),
            SQLParametersStyle::class,
        );
    }

    public function test_as_enum_with_valid_enum(): void
    {
        static::assertSame(
            [SQLParametersStyle::NAMED],
            new Parameter(lit(SQLParametersStyle::NAMED))->asEnums(
                RowsMother::sequentialIds(1),
                flow_context()->backend(),
                SQLParametersStyle::class,
            ),
        );
    }

    public function test_as_enum_with_wrong_enum_class(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new Parameter(lit(SQLParametersStyle::NAMED))->asEnums(
            RowsMother::sequentialIds(1),
            flow_context()->backend(),
            StringStyles::class,
        );
    }

    public function test_as_documents_propagates_null(): void
    {
        static::assertSame(
            [null],
            new Parameter(lit(null))->asDocuments(RowsMother::sequentialIds(1), flow_context()->backend()),
        );
    }

    public function test_as_documents_returns_a_document_as_it_is(): void
    {
        $document = XmlMother::document('<item><a>1</a></item>');

        static::assertSame(
            [$document],
            new Parameter($document)->asDocuments(RowsMother::sequentialIds(1), flow_context()->backend()),
        );
    }

    public function test_as_documents_returns_the_owner_document_of_an_attached_node(): void
    {
        $document = XmlMother::document('<item id="7"/>');
        $element = type_instance_of(DOMElement::class)->assert($document->documentElement);

        static::assertSame(
            [$document],
            new Parameter($element)->asDocuments(RowsMother::sequentialIds(1), flow_context()->backend()),
        );
        static::assertSame(
            [$document],
            new Parameter($element->getAttributeNode('id'))->asDocuments(
                RowsMother::sequentialIds(1),
                flow_context()->backend(),
            ),
        );
    }

    public function test_as_documents_reads_every_row_after_an_attached_node(): void
    {
        $document = XmlMother::document('<item/>');

        static::assertSame(
            [$document, $document],
            new Parameter($document->documentElement)->asDocuments(
                RowsMother::sequentialIds(2),
                flow_context()->backend(),
            ),
        );
    }

    public function test_as_documents_copies_an_element_without_a_parent_into_a_new_document(): void
    {
        $owner = XmlMother::document('<item><c>1</c></item>');
        $detached = type_instance_of(DOMElement::class)->assert($owner->createElement('c', 'new'));
        $before = $owner->saveXML();

        $document = type_instance_of(DOMDocument::class)->assert(
            new Parameter($detached)->asDocuments(RowsMother::sequentialIds(1), flow_context()->backend())[0],
        );

        static::assertNotSame($owner, $document);
        static::assertSame('<c>new</c>', $document->saveXML($document->documentElement));
        static::assertSame($before, $owner->saveXML());
        static::assertNull($detached->parentNode);
    }

    public function test_as_documents_copies_an_element_without_an_owner_document(): void
    {
        $document = type_instance_of(DOMDocument::class)->assert(
            new Parameter(new DOMElement('solo', 'v'))->asDocuments(
                RowsMother::sequentialIds(1),
                flow_context()->backend(),
            )[0],
        );

        static::assertSame('<solo>v</solo>', $document->saveXML($document->documentElement));
    }

    public function test_as_documents_copies_the_children_of_an_element_without_a_parent(): void
    {
        $owner = XmlMother::document('<item/>');
        $detached = type_instance_of(DOMElement::class)->assert($owner->createElement('c'));
        $detached->appendChild(type_instance_of(DOMElement::class)->assert($owner->createElement('d', 'deep')));

        $document = type_instance_of(DOMDocument::class)->assert(
            new Parameter($detached)->asDocuments(RowsMother::sequentialIds(1), flow_context()->backend())[0],
        );

        static::assertSame('<c><d>deep</d></c>', $document->saveXML($document->documentElement));
    }

    public function test_as_documents_throws_on_a_detached_attribute_with_its_row(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIs('Hierarchy Request Error (row 0)');

        new Parameter(new DOMAttr('id', '7'))->asDocuments(RowsMother::sequentialIds(1), flow_context()->backend());
    }

    public function test_as_documents_throws_on_a_value_that_is_not_a_node(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIs('Expected type "object<DOMNode>", got "string". (row 0)');

        new Parameter(lit('not a node'))->asDocuments(RowsMother::sequentialIds(1), flow_context()->backend());
    }

    public function test_as_instance_of_propagates_null(): void
    {
        static::assertSame(
            [null],
            new Parameter(lit(null))->asInstancesOf(
                RowsMother::sequentialIds(1),
                flow_context()->backend(),
                DateTimeImmutable::class,
            ),
        );
    }

    public function test_as_instance_of_throws_on_a_malformed_value(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new Parameter(lit('not an object'))->asInstancesOf(
            RowsMother::sequentialIds(1),
            flow_context()->backend(),
            DateTimeImmutable::class,
        );
    }

    public function test_as_instance_of_with_valid_object(): void
    {
        $dateTime = new DateTimeImmutable('2023-01-01');
        $rows = array_to_rows([['at' => $dateTime]], schema(datetime_schema('at')));

        static::assertEquals(
            [$dateTime],
            new Parameter(new ReferenceResolver()->resolve(ref('at'), $rows->schema()))->asInstancesOf(
                $rows,
                flow_context()->backend(),
                DateTimeImmutable::class,
            ),
        );
        static::assertEquals(
            [$dateTime],
            new Parameter(new ReferenceResolver()->resolve(ref('at'), $rows->schema()))->asInstancesOf(
                $rows,
                flow_context()->backend(),
                DateTimeInterface::class,
            ),
        );
    }

    #[DataProvider('int_data_provider')]
    public function test_as_int(mixed $input, ?int $default, ?int $expected): void
    {
        static::assertSame(
            [$expected],
            new Parameter(lit($input))->asInts(RowsMother::sequentialIds(1), flow_context()->backend(), $default),
        );
    }

    public function test_as_ints_reads_an_integer_column_as_is_and_defaults_its_nulls(): void
    {
        $rows = array_to_rows([['n' => 1], ['n' => null]], schema(int_schema('n', nullable: true)));

        static::assertSame(
            [1, null],
            new Parameter(new ReferenceResolver()->resolve(ref('n'), $rows->schema()))->asInts(
                $rows,
                flow_context()->backend(),
            ),
        );
        static::assertSame(
            [1, 7],
            new Parameter(new ReferenceResolver()->resolve(ref('n'), $rows->schema()))->asInts(
                $rows,
                flow_context()->backend(),
                7,
            ),
        );
    }

    public function test_as_int_throws_on_a_malformed_value(): void
    {
        // A default never applies to a malformed value - only to a NULL input.
        $this->expectException(InvalidArgumentException::class);

        new Parameter(lit(3.14))->asInts(RowsMother::sequentialIds(1), flow_context()->backend(), 99);
    }

    public function test_as_list_of_objects_propagates_null(): void
    {
        static::assertSame(
            [null],
            new Parameter(lit(null))->asListsOfObjects(
                RowsMother::sequentialIds(1),
                flow_context()->backend(),
                DateTimeImmutable::class,
            ),
        );
    }

    public function test_as_list_of_objects_reads_every_row_after_a_null(): void
    {
        $rows = array_to_rows([
            ['l' => null],
            ['l' => [new DateTimeImmutable('2023-01-01')]],
            ['l' => [new DateTimeImmutable('2023-01-02')]],
        ], schema(list_schema('l', type_list(type_datetime()), nullable: true)));

        static::assertEquals(
            [null, [new DateTimeImmutable('2023-01-01')], [new DateTimeImmutable('2023-01-02')]],
            new Parameter(new ReferenceResolver()->resolve(ref('l'), $rows->schema()))->asListsOfObjects(
                $rows,
                flow_context()->backend(),
                DateTimeImmutable::class,
            ),
        );
    }

    public function test_as_list_of_objects_throws_on_a_malformed_element(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new Parameter(lit([new DateTimeImmutable('2023-01-01'), 'not an object']))->asListsOfObjects(
            RowsMother::sequentialIds(1),
            flow_context()->backend(),
            DateTimeImmutable::class,
        );
    }

    public function test_as_list_of_objects_throws_on_a_non_array(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new Parameter(lit('not an array'))->asListsOfObjects(
            RowsMother::sequentialIds(1),
            flow_context()->backend(),
            DateTimeImmutable::class,
        );
    }

    public function test_as_list_of_objects_with_empty_array(): void
    {
        static::assertSame(
            [[]],
            new Parameter(lit([]))->asListsOfObjects(
                RowsMother::sequentialIds(1),
                flow_context()->backend(),
                DateTimeImmutable::class,
            ),
        );
    }

    public function test_as_list_of_objects_with_valid_array(): void
    {
        $date1 = new DateTimeImmutable('2023-01-01');
        $date2 = new DateTimeImmutable('2023-01-02');

        static::assertEquals(
            [[$date1, $date2]],
            new Parameter(lit([$date1, $date2]))->asListsOfObjects(
                RowsMother::sequentialIds(1),
                flow_context()->backend(),
                DateTimeImmutable::class,
            ),
        );
    }

    public function test_as_list_of_objects_with_wrong_object_type(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new Parameter(lit([new DateTimeImmutable('2023-01-01'), new stdClass()]))->asListsOfObjects(
            RowsMother::sequentialIds(1),
            flow_context()->backend(),
            DateTimeImmutable::class,
        );
    }

    #[DataProvider('number_data_provider')]
    public function test_as_number(mixed $input, int|float|null $default, int|float|null $expected): void
    {
        static::assertSame(
            [$expected],
            new Parameter(lit($input))->asNumbers(RowsMother::sequentialIds(1), flow_context()->backend(), $default),
        );
    }

    public function test_as_numbers_reads_numeric_columns_as_is_and_defaults_their_nulls(): void
    {
        $rows = array_to_rows([['f' => 1.5], ['f' => null]], schema(float_schema('f', nullable: true)));

        static::assertSame(
            [1.5, null],
            new Parameter(new ReferenceResolver()->resolve(ref('f'), $rows->schema()))->asNumbers(
                $rows,
                flow_context()->backend(),
            ),
        );
        static::assertSame(
            [1.5, 0],
            new Parameter(new ReferenceResolver()->resolve(ref('f'), $rows->schema()))->asNumbers(
                $rows,
                flow_context()->backend(),
                0,
            ),
        );
    }

    public function test_as_number_throws_on_a_malformed_value(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new Parameter(lit('not numeric'))->asNumbers(RowsMother::sequentialIds(1), flow_context()->backend(), 99);
    }

    #[DataProvider('string_data_provider')]
    public function test_as_string(mixed $input, ?string $default, ?string $expected): void
    {
        static::assertSame(
            [$expected],
            new Parameter(lit($input))->asStrings(RowsMother::sequentialIds(1), flow_context()->backend(), $default),
        );
    }

    public function test_as_strings_reads_a_string_column_as_is_and_defaults_its_nulls(): void
    {
        $rows = array_to_rows([['s' => 'a'], ['s' => null]], schema(str_schema('s', nullable: true)));

        static::assertSame(
            ['a', null],
            new Parameter(new ReferenceResolver()->resolve(ref('s'), $rows->schema()))->asStrings(
                $rows,
                flow_context()->backend(),
            ),
        );
        static::assertSame(
            ['a', 'x'],
            new Parameter(new ReferenceResolver()->resolve(ref('s'), $rows->schema()))->asStrings(
                $rows,
                flow_context()->backend(),
                'x',
            ),
        );
    }

    public function test_as_string_throws_on_a_malformed_value(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new Parameter(lit(42))->asStrings(RowsMother::sequentialIds(1), flow_context()->backend(), 'default');
    }

    public function test_as_types_accepts_the_first_type_that_matches(): void
    {
        static::assertSame(
            ['42'],
            new Parameter(new ReferenceResolver()->resolve(
                ref('value'),
                array_to_rows([['value' => '42']], schema(str_schema('value')))->schema(),
            ))->asTypes(
                array_to_rows([['value' => '42']], schema(str_schema('value'))),
                flow_context()->backend(),
                type_string(),
                type_integer(),
            ),
        );
    }

    public function test_as_types_propagates_null(): void
    {
        static::assertSame(
            [null],
            new Parameter(lit(null))->asTypes(RowsMother::sequentialIds(1), flow_context()->backend(), type_integer()),
        );
    }

    public function test_as_types_throws_when_no_type_matches(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Expected one of "integer", "boolean", got "string". (row 0)');

        new Parameter(new ReferenceResolver()->resolve(
            ref('value'),
            array_to_rows([['value' => '42']], schema(str_schema('value')))->schema(),
        ))->asTypes(
            array_to_rows([['value' => '42']], schema(str_schema('value'))),
            flow_context()->backend(),
            type_integer(),
            type_boolean(),
        );
    }

    public function test_a_refused_value_names_its_row(): void
    {
        try {
            new Parameter(new ReferenceResolver()->resolve(
                ref('value'),
                array_to_rows([
                    ['value' => '1'],
                    ['value' => '2'],
                    ['value' => 'x'],
                ], schema(str_schema('value')))->schema(),
            ))->asInts(array_to_rows([
                ['value' => '1'],
                ['value' => '2'],
                ['value' => 'x'],
            ], schema(str_schema('value'))), flow_context()->backend());
            static::fail('expected an EvaluationException');
        } catch (EvaluationException $e) {
            static::assertSame(0, $e->rowIndex);
            static::assertInstanceOf(InvalidArgumentException::class, $e->getPrevious());
        }
    }

    public function test_constructor_with_mixed_value(): void
    {
        static::assertSame(
            ['direct_string'],
            new Parameter('direct_string')->values(RowsMother::sequentialIds(1), flow_context()->backend()),
        );
        static::assertSame([123], new Parameter(123)->values(RowsMother::sequentialIds(1), flow_context()->backend()));
        static::assertSame(
            [true],
            new Parameter(true)->values(RowsMother::sequentialIds(1), flow_context()->backend()),
        );
    }

    public function test_values_read_an_array_result_back_as_arrays(): void
    {
        static::assertSame(
            [['name' => 'a']],
            new Parameter(new ReferenceResolver()->resolve(
                ref('j')->jsonDecode(),
                array_to_rows([[
                    'j' => '{"name":"a"}',
                ]], schema(json_schema('j')))->schema(),
            ))->values(array_to_rows([[
                'j' => '{"name":"a"}',
            ]], schema(json_schema('j'))), flow_context()->backend()),
        );
    }
}
