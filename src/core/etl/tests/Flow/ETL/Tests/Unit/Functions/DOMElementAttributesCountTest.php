<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Dom\HTMLDocument;
use Dom\HTMLElement;
use DOMDocument;
use DOMElement;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Tests\Context\FunctionContext;
use PHPUnit\Framework\Attributes\RequiresPhp;
use PHPUnit\Framework\TestCase;

use function Flow\ETL\DSL\flow_context;
use function Flow\ETL\DSL\html_element_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\xml_element_schema;

use const LIBXML_HTML_NOIMPLIED;
use const LIBXML_NOERROR;

final class DOMElementAttributesCountTest extends TestCase
{
    #[RequiresPhp('>= 8.4.0')]
    public function test_html_attributes_count_on_element_with_multiple_attributes(): void
    {
        // @mago-ignore analysis:unavailable-method
        $element = HTMLDocument::createFromString(
            '<span data-attr="1" data-foo="2" data-bar="3">foobar</span>',
            LIBXML_HTML_NOIMPLIED | LIBXML_NOERROR,
        );

        static::assertInstanceOf(HTMLElement::class, $element->documentElement);
        static::assertSame(3, (new FunctionContext(flow_context()))->eval(
            ref('value')->domElementAttributesCount(),
            [
                'value' => $element->documentElement,
            ],
            schema(html_element_schema('value')),
        ));
    }

    #[RequiresPhp('>= 8.4.0')]
    public function test_html_attributes_count_on_element_with_one_attribute(): void
    {
        // @mago-ignore analysis:unavailable-method
        $element = HTMLDocument::createFromString(
            '<span data-attr="1">foobar</span>',
            LIBXML_HTML_NOIMPLIED | LIBXML_NOERROR,
        );

        static::assertInstanceOf(HTMLElement::class, $element->documentElement);
        static::assertSame(1, (new FunctionContext(flow_context()))->eval(
            ref('value')->domElementAttributesCount(),
            [
                'value' => $element->documentElement,
            ],
            schema(html_element_schema('value')),
        ));
    }

    #[RequiresPhp('>= 8.4.0')]
    public function test_html_attributes_count_on_element_with_zero_attributes(): void
    {
        // @mago-ignore analysis:unavailable-method
        $element = HTMLDocument::createFromString('<span>foobar</span>', LIBXML_HTML_NOIMPLIED | LIBXML_NOERROR);

        static::assertInstanceOf(HTMLElement::class, $element->documentElement);
        static::assertSame(0, (new FunctionContext(flow_context()))->eval(
            ref('value')->domElementAttributesCount(),
            [
                'value' => $element->documentElement,
            ],
            schema(html_element_schema('value')),
        ));
    }

    public function test_xml_attributes_count_on_element_with_multiple_attributes(): void
    {
        $xml = new DOMDocument();
        $xml->loadXML('<root><foo atr-01="1" atr-02="2" atr-03="3">bar</foo></root>');

        static::assertInstanceOf(DOMElement::class, $xml->documentElement);
        static::assertSame(3, (new FunctionContext(flow_context()))->eval(
            ref('value')->domElementAttributesCount(),
            [
                'value' => $xml->documentElement->firstChild,
            ],
            schema(xml_element_schema('value')),
        ));
    }

    public function test_xml_attributes_count_on_element_with_one_attribute(): void
    {
        $xml = new DOMDocument();
        $xml->loadXML('<root><foo baz="buz">bar</foo></root>');

        static::assertInstanceOf(DOMElement::class, $xml->documentElement);
        static::assertSame(1, (new FunctionContext(flow_context()))->eval(
            ref('value')->domElementAttributesCount(),
            [
                'value' => $xml->documentElement->firstChild,
            ],
            schema(xml_element_schema('value')),
        ));
    }

    public function test_xml_attributes_count_on_element_with_zero_attributes(): void
    {
        $xml = new DOMDocument();
        $xml->loadXML('<root><foo>bar</foo></root>');

        static::assertInstanceOf(DOMElement::class, $xml->documentElement);
        static::assertSame(0, (new FunctionContext(flow_context()))->eval(
            ref('value')->domElementAttributesCount(),
            [
                'value' => $xml->documentElement->firstChild,
            ],
            schema(xml_element_schema('value')),
        ));
    }

    public function test_xml_attributes_count_on_null_entry(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('DOMElementAttributesCount requires non-null DOMElement');

        (new FunctionContext(flow_context()))->eval(
            ref('value')->domElementAttributesCount(),
            ['value' => null],
            schema(xml_element_schema('value', nullable: true)),
        );
    }
}
