<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Types\Converter;

use Flow\PostgreSql\Client\Types\Converter\XmlConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\PostgreSql\Tests\Fixtures\Converter\MarkedTextConverter;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\Types\DSL\type_xml;

final class XmlConverterTest extends TestCase
{
    #[TestWith(['<a>1</a>', '<a>1</a>'])]
    #[TestWith([5, '5'])]
    #[TestWith([null, null])]
    public function test_it_writes_a_value_as_a_text_column_does(mixed $value, ?string $text): void
    {
        static::assertSame($text, new XmlConverter(ValueConverters::create())->toDatabase($value));
    }

    public function test_it_writes_with_the_registered_text_converter(): void
    {
        $converters = ValueConverters::create();
        $converter = new XmlConverter($converters);
        $converters->register(new MarkedTextConverter($converters));

        static::assertSame('<x>', $converter->toDatabase('x'));
    }

    public function test_it_keeps_the_text_on_a_read(): void
    {
        $converter = new XmlConverter(ValueConverters::create());

        static::assertTrue($converter->keepsText());
        static::assertSame('<a>1</a>', $converter->fromDatabase('<a>1</a>'));
    }

    public function test_its_type_name_and_flow_type(): void
    {
        $converter = new XmlConverter(ValueConverters::create());

        static::assertSame(['xml'], $converter->supportedTypeNames());
        static::assertEquals(type_xml(), $converter->flowType());
    }
}
