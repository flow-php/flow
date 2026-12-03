<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Storage\Floe;

use Flow\ETL\Storage\Floe\FloeFiles;
use Flow\ETL\Storage\Floe\Footer;
use Flow\ETL\Storage\Floe\Section;
use Flow\ETL\Tests\Context\FloeStreamReaderContext;
use Flow\ETL\Tests\Mother\FooterMother;
use Flow\ETL\Values\Column\AdaptiveBackend;
use Flow\ETL\Values\Column\Frame\FloeException;
use PHPUnit\Framework\TestCase;

use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\rows;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Types\DSL\type_integer;
use function json_decode;
use function json_encode;
use function str_repeat;
use function substr;

use const JSON_THROW_ON_ERROR;

final class FooterTest extends TestCase
{
    public function test_empty_footer_encodes_maps_as_json_objects(): void
    {
        $json = FooterMother::footer()->toJson();

        static::assertStringContainsString('"metadata":{}', $json);
        static::assertStringContainsString('"schema":[]', $json);
        static::assertStringContainsString('"sections":[]', $json);
    }

    public function test_file_schema_round_trips_through_schema_object(): void
    {
        $schema = schema(int_schema('id'), str_schema('name', nullable: true));

        static::assertTrue(
            $schema->isSame(Footer::fromJson(FooterMother::footer(schema: $schema->normalize())->toJson())->schema()),
        );
    }

    public function test_from_json_requires_all_fields(): void
    {
        $this->expectException(FloeException::class);

        Footer::fromJson('{"version":1,"writer":"x","schema":[],"partitions":{},"totalRows":0,"metadata":{}}');
    }

    public function test_from_json_with_malformed_json_throws(): void
    {
        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('failed to decode footer JSON');

        Footer::fromJson('{broken');
    }

    public function test_from_json_with_non_integer_version_throws(): void
    {
        $this->expectException(FloeException::class);

        Footer::fromJson('{"version":"1"}');
    }

    public function test_a_footer_without_a_statistics_block_is_rejected(): void
    {
        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('Floe footer is malformed');

        Footer::fromJson('{"version":2,"writer":"x","schema":[],"sections":[],"totalRows":0,"metadata":{}}');
    }

    public function test_malformed_statistics_are_rejected(): void
    {
        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('Floe footer statistics are malformed');

        Footer::fromJson(
            '{"version":2,"writer":"x","schema":[],"sections":[],"statistics":{"rows":"0","byteSize":0},"metadata":{}}',
        );
    }

    public function test_the_footer_carries_a_statistics_block(): void
    {
        static::assertSame(
            ['rows' => 5, 'byteSize' => 240],
            Footer::fromJson(FooterMother::footer(rows: 5, byteSize: 240)->toJson())->normalize()['statistics'],
        );
    }

    public function test_from_json_with_non_object_footer_throws(): void
    {
        $this->expectException(FloeException::class);

        Footer::fromJson('"scalar"');
    }

    public function test_from_json_with_non_object_section_throws(): void
    {
        /** @var array<string, mixed> $footer */
        $footer = json_decode(FooterMother::footer()->toJson(), true, 512, JSON_THROW_ON_ERROR);
        $footer['sections'] = [1];

        $this->expectException(FloeException::class);

        Footer::fromJson(json_encode($footer, JSON_THROW_ON_ERROR));
    }

    public function test_from_json_with_non_string_writer_throws(): void
    {
        $this->expectException(FloeException::class);

        Footer::fromJson('{"version":1,"statistics":{"rows":0,"byteSize":0},"writer":42}');
    }

    public function test_from_json_round_trips_typed_metadata(): void
    {
        $footer = FooterMother::footer(metadata: [
            'row_count' => 42,
            'ratio' => 1.5,
            'sorted' => true,
            'source' => 'bucket-7',
            'id_stats' => ['min' => 1, 'max' => 1000],
        ]);

        $decoded = Footer::fromJson($footer->toJson());

        static::assertEquals($footer, $decoded);
        static::assertSame(42, $decoded->metadata->getAs('row_count', type_integer()));
        static::assertSame(['max' => 1000, 'min' => 1], $decoded->metadata->get('id_stats'));
    }

    public function test_from_json_with_non_scalar_metadata_value_throws(): void
    {
        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('metadata is malformed');

        Footer::fromJson(
            '{"version":1,"writer":"x","schema":[],"sections":[],"statistics":{"rows":0,"byteSize":0},"metadata":{"bad":null}}',
        );
    }

    public function test_schema_body_re_encodes_stored_schema(): void
    {
        $schema = schema(int_schema('id'));
        $footer = FooterMother::footer(schema: $schema->normalize());

        static::assertJsonStringEqualsJsonString(
            json_encode($schema->normalize(), JSON_THROW_ON_ERROR),
            Footer::fromJson($footer->toJson())->schemaBody(),
        );
    }

    public function test_to_json_round_trips_every_field(): void
    {
        $footer = FooterMother::footer(
            schema: schema(int_schema('id'))->normalize(),
            sections: [new Section(6, 2), new Section(120, 3)],
            rows: 5,
            byteSize: 240,
            metadata: ['source' => 'test'],
        );

        static::assertEquals($footer, Footer::fromJson($footer->toJson()));
    }

    public function test_normalize_round_trips_through_from_array(): void
    {
        $footer = FooterMother::footer(
            schema: schema(int_schema('id'))->normalize(),
            sections: [new Section(6, 2), new Section(120, 3)],
            rows: 5,
            byteSize: 240,
            metadata: ['source' => 'test'],
        );

        static::assertEquals($footer, Footer::fromArray($footer->normalize()));
    }

    public function test_an_unknown_footer_key_is_ignored(): void
    {
        static::assertEquals(
            FooterMother::footer(rows: 5),
            Footer::fromArray([...FooterMother::footer(rows: 5)->normalize(), 'partitions' => []]),
        );
    }

    public function test_reconstruct_rows_round_trips_unpartitioned_rows(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://footer-rows.floe');
        $value = array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id')));

        $writer = new FloeFiles($filesystem, new AdaptiveBackend())->create($path, $value->schema());
        $writer->write($value);
        $writer->close();

        static::assertEquals($value, FloeStreamReaderContext::reconstruct($filesystem, $path));
    }

    public function test_reconstruct_rows_round_trips_empty_rows(): void
    {
        $filesystem = memory_filesystem();
        $path = path('memory://footer-empty.floe');
        $value = rows(schema());

        $writer = new FloeFiles($filesystem, new AdaptiveBackend())->create($path, $value->schema());
        $writer->write($value);
        $writer->close();

        static::assertEquals($value, FloeStreamReaderContext::reconstruct($filesystem, $path));
    }

    public function test_footer_json_with_511_nested_containers_decodes(): void
    {
        static::assertSame(
            'test-writer',
            Footer::fromJson(
                '{"x":' . str_repeat('[', 510) . str_repeat(']', 510) . ','
                    . substr(FooterMother::footer()->toJson(), 1),
            )->writer,
        );
    }

    public function test_footer_json_with_512_nested_containers_is_refused(): void
    {
        $this->expectException(FloeException::class);
        $this->expectExceptionMessageIsOrContains('Floe failed to decode footer JSON: Maximum stack depth exceeded');

        Footer::fromJson(
            '{"x":' . str_repeat('[', 511) . str_repeat(']', 511) . ',' . substr(FooterMother::footer()->toJson(), 1),
        );
    }
}
