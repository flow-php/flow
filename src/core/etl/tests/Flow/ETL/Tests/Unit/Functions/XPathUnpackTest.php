<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use DOMElement;
use Flow\ETL\Foundation\Exception\EvaluationException;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\XPathUnpack;
use Flow\ETL\Tests\Context\DescribeRoundTrip;
use Flow\ETL\Tests\Context\FunctionContext;
use Flow\ETL\Tests\Context\ScalarFunctionFixtures;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\XmlMother;
use Flow\ETL\Values\Column\PhpBackend;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\xml_schema;
use function Flow\Types\DSL\structure_element;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final class XPathUnpackTest extends FlowTestCase
{
    public static function path_data_provider(): Generator
    {
        yield 'element, relative' => ['<item><a>1</a></item>', 'a', '1'];
        yield 'element, absolute' => ['<item><a>1</a></item>', '/item/a', '1'];
        yield 'several matches' => ['<item><a>1</a><a>2</a></item>', 'a', '1'];
        yield 'attribute' => ['<item id="7"/>', '@id', '7'];
        yield 'text node' => ['<item><t>text</t></item>', 't/text()', 'text'];
        yield 'element with children' => ['<item><b>x<c>y</c>z</b></item>', 'b', 'xyz'];
        yield 'empty element' => ['<item><e/></item>', 'e', ''];
        yield 'no match' => ['<item/>', 'none', null];
    }

    public static function unnamed_paths_data_provider(): Generator
    {
        yield 'no paths' => [[]];
        yield 'a list of paths' => [['id', 'name']];
    }

    #[DataProvider('path_data_provider')]
    public function test_it_reads_the_text_of_the_first_match(string $node, string $path, ?string $expected): void
    {
        static::assertSame(
            ['value' => $expected],
            new FunctionContext(flow_context())->eval(
                ref('node')->xpathUnpack(['value' => $path]),
                ['node' => $node],
                schema(xml_schema('node')),
            ),
        );
    }

    public function test_an_invalid_path_is_null_and_a_valid_path_keeps_its_value(): void
    {
        static::assertSame(
            ['invalid' => null, 'valid' => '1'],
            @new FunctionContext(flow_context())->eval(
                ref('node')->xpathUnpack(['invalid' => '/item[', 'valid' => 'a']),
                ['node' => '<item><a>1</a></item>'],
                schema(xml_schema('node')),
            ),
        );
    }

    public function test_every_row_of_a_batch_has_its_own_values(): void
    {
        static::assertSame(
            [
                ['id' => '1', 'name' => 'first'],
                ['id' => '2', 'name' => null],
                ['id' => null, 'name' => 'third'],
            ],
            new FunctionContext(flow_context())
                ->column(
                    ref('node')->xpathUnpack(['id' => '@id', 'name' => 'name']),
                    [
                        ['node' => '<item id="1"><name>first</name></item>'],
                        ['node' => '<item id="2"/>'],
                        ['node' => '<item><name>third</name></item>'],
                    ],
                    schema(xml_schema('node')),
                )
                ->values(),
        );
    }

    public function test_a_null_node_fails_with_its_row(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIs('xpathUnpack() requires non-null DOMNode value (row 1)');

        new FunctionContext(flow_context())->column(
            ref('node')->xpathUnpack(['a' => 'a']),
            [['node' => '<item/>'], ['node' => null]],
            schema(xml_schema('node', nullable: true)),
        );
    }

    public function test_a_value_that_is_not_a_node_fails_with_its_row(): void
    {
        $this->expectException(EvaluationException::class);
        $this->expectExceptionMessageIs('Expected type "object<DOMNode>", got "string". (row 1)');

        new FunctionContext(flow_context())->column(
            ref('node')->xpathUnpack(['a' => 'a']),
            [['node' => null], ['node' => 'not a node']],
            schema(str_schema('node', nullable: true)),
        );
    }

    /**
     * @param array<string, string> $paths
     */
    #[DataProvider('unnamed_paths_data_provider')]
    public function test_it_refuses_paths_without_column_names(array $paths): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs('xpathUnpack() requires at least one path, keyed by its column name');

        ref('node')->xpathUnpack($paths);
    }

    public function test_an_element_without_a_parent_leaves_its_owner_document_unchanged(): void
    {
        $document = XmlMother::document('<item><c>1</c></item>');
        $detached = type_instance_of(DOMElement::class)->assert($document->createElement('c', 'new'));
        $before = $document->saveXML();

        static::assertSame(['c' => 'new'], new FunctionContext(flow_context())->eval(new XPathUnpack(lit($detached), [
            'c' => '//c',
        ]), [], schema()));
        static::assertSame($before, $document->saveXML());
        static::assertNull($detached->parentNode);
    }

    public function test_returns_a_structure_with_one_nullable_string_per_path(): void
    {
        static::assertEquals(
            type_structure([
                'id' => structure_element('id', type_optional(type_string())),
                'name' => structure_element('name', type_optional(type_string())),
            ]),
            ref('node')->xpathUnpack(['id' => '@id', 'name' => 'name'])->returns(),
        );
    }

    public function test_describe_round_trips(): void
    {
        $context = new FunctionContext();
        $function = ref('xml')->xpathUnpack(['a' => '//a']);
        $rebuilt = DescribeRoundTrip::rebuilt($function);
        $rows = ScalarFunctionFixtures::rows(new PhpBackend());
        $schema = ScalarFunctionFixtures::schema();

        static::assertSame($context->exported($function, $rows, $schema), $context->exported($rebuilt, $rows, $schema));
    }
}
