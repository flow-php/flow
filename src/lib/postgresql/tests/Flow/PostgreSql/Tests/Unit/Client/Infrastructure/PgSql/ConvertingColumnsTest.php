<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Infrastructure\PgSql;

use Flow\PostgreSql\Client\Infrastructure\PgSql\ConvertingColumns;
use Flow\PostgreSql\Client\Types\Converter\HstoreConverter;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Flow\PostgreSql\Tests\Fixtures\Converter\KeptTextConverter;
use Flow\PostgreSql\Tests\Fixtures\Converter\MarkedTextConverter;
use PHPUnit\Framework\TestCase;

final class ConvertingColumnsTest extends TestCase
{
    public function test_column_missing_from_row_is_not_added(): void
    {
        static::assertSame(
            ['id' => 1],
            new ConvertingColumns(['id' => 'int4', 'total' => 'int8'], ValueConverters::create())->convert([
                'id' => '1',
            ]),
        );
    }

    public function test_converts_int_array_and_text_array(): void
    {
        static::assertSame(
            ['ids' => [1, 2], 'tags' => ['a', 'b']],
            new ConvertingColumns(['ids' => '_int4', 'tags' => '_text'], ValueConverters::create())->convert([
                'ids' => '{1,2}',
                'tags' => '{a,b}',
            ]),
        );
    }

    public function test_converts_only_types_whose_converter_changes_the_text(): void
    {
        static::assertSame(
            ['id' => 1, 'name' => 'x', 'other' => '7'],
            new ConvertingColumns([
                'id' => 'int4',
                'name' => 'text',
                'other' => 'flow_unknown_type',
            ], ValueConverters::create())->convert(['id' => '1', 'name' => 'x', 'other' => '7']),
        );
    }

    public function test_converts_a_column_of_a_registered_type(): void
    {
        static::assertSame(
            ['tags' => ['a' => '1'], 'other' => '7'],
            new ConvertingColumns(
                ['tags' => 'hstore', 'other' => 'flow_unknown_type'],
                new ValueConverters([new HstoreConverter()]),
            )->convert(['tags' => '"a"=>"1"', 'other' => '7']),
        );
    }

    public function test_a_replaced_text_converter_does_not_read_an_unregistered_type(): void
    {
        $converters = ValueConverters::create();
        $converters->register(new MarkedTextConverter($converters));

        static::assertSame(
            ['label' => '<x>', 'id' => 'y', 'mood' => 'happy', 'unknown' => 'z'],
            new ConvertingColumns([
                'label' => 'text',
                'id' => 'uuid',
                'mood' => 'mood',
                'unknown' => '',
            ], $converters)->convert(['label' => 'x', 'id' => 'y', 'mood' => 'happy', 'unknown' => 'z']),
        );
    }

    public function test_a_converter_that_keeps_the_text_leaves_the_value_as_it_is(): void
    {
        static::assertSame(
            ['mood' => 'happy'],
            new ConvertingColumns(['mood' => 'mood'], new ValueConverters([new KeptTextConverter()]))->convert([
                'mood' => 'happy',
            ]),
        );
    }

    public function test_empty_type_name_is_not_converted(): void
    {
        static::assertSame(
            ['id' => '1'],
            new ConvertingColumns(['id' => ''], ValueConverters::create())->convert(['id' => '1']),
        );
    }

    public function test_null_value_stays_null(): void
    {
        static::assertSame(
            ['id' => null],
            new ConvertingColumns(['id' => 'int4'], ValueConverters::create())->convert([
                'id' => null,
            ]),
        );
    }
}
