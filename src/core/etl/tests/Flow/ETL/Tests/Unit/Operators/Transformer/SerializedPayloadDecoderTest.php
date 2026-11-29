<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Operators\Transformer;

use Flow\ETL\Operators\Transformer\SerializedPayloadDecoder;
use Flow\ETL\Storage\Floe\FloeSerializer;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\AdaptiveBackend;

use function base64_encode;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Serializer\DSL\serialize_to_string;

final class SerializedPayloadDecoderTest extends FlowTestCase
{
    public function test_a_multi_row_payload_gives_up(): void
    {
        static::assertSame(
            [[]],
            SerializedPayloadDecoderTest::decoder()
                ->decode(array_to_rows([['serialized' => base64_encode(serialize_to_string(
                    new FloeSerializer(new AdaptiveBackend()),
                    array_to_rows([
                        ['id' => 1],
                        ['id' => 2],
                    ], schema(int_schema('id'))),
                ))]], schema(str_schema('serialized'))), 0)
                ->toArray(),
        );
    }

    public function test_a_non_string_value_gives_up(): void
    {
        static::assertSame(
            [[]],
            SerializedPayloadDecoderTest::decoder()
                ->decode(array_to_rows([['serialized' => 123]], schema(int_schema('serialized'))), 0)
                ->toArray(),
        );
    }

    public function test_a_payload_that_does_not_deserialize_gives_up(): void
    {
        static::assertSame(
            [[]],
            SerializedPayloadDecoderTest::decoder()
                ->decode(array_to_rows([['serialized' => 'not-serialized']], schema(str_schema('serialized'))), 0)
                ->toArray(),
        );
    }

    public function test_a_row_without_the_source_column_gives_up(): void
    {
        static::assertSame(
            [[]],
            SerializedPayloadDecoderTest::decoder()
                ->decode(array_to_rows([['other' => 1]], schema(int_schema('other'))), 0)
                ->toArray(),
        );
    }

    public function test_it_reads_the_declared_columns_out_of_the_payload(): void
    {
        static::assertSame(
            [['id' => 7]],
            SerializedPayloadDecoderTest::decoder()
                ->decode(array_to_rows([
                    ['serialized' => 'not-serialized'],
                    ['serialized' => base64_encode(serialize_to_string(
                        new FloeSerializer(new AdaptiveBackend()),
                        array_to_rows([[
                            'id' => 7,
                        ]], schema(int_schema('id'))),
                    ))],
                ], schema(str_schema('serialized'))), 1)
                ->toArray(),
        );
    }

    public function test_a_column_the_payload_lacks_does_not_drop_the_next_one(): void
    {
        static::assertSame(
            [['id' => 7]],
            SerializedPayloadDecoder::of(
                ref('serialized'),
                new FloeSerializer(new AdaptiveBackend()),
                ['missing', 'id'],
            )->decode(array_to_rows([
                ['serialized' => base64_encode(serialize_to_string(
                    new FloeSerializer(new AdaptiveBackend()),
                    array_to_rows([['id' => 7]], schema(int_schema('id'))),
                ))],
            ], schema(str_schema('serialized'))), 0)->toArray(),
        );
    }

    public static function decoder(): SerializedPayloadDecoder
    {
        return SerializedPayloadDecoder::of(ref('serialized'), new FloeSerializer(new AdaptiveBackend()), ['id']);
    }
}
