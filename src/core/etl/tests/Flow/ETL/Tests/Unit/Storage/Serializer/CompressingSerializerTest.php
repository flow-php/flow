<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Storage\Serializer;

use DateTimeImmutable;
use Flow\ETL\Storage\Floe\FloeSerializer;
use Flow\ETL\Storage\Serializer\CompressingSerializer;
use Flow\ETL\Tests\Double\ClosingSpySourceStream;
use Flow\ETL\Tests\Double\RecordingFilesystem;
use Flow\ETL\Values\Column\AdaptiveBackend;
use PHPUnit\Framework\TestCase;

use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\bool_schema;
use function Flow\ETL\DSL\datetime_schema;
use function Flow\ETL\DSL\float_schema;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\structure_schema;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Serializer\DSL\serialize_to_string;
use function Flow\Serializer\DSL\unserialize_from_string;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function function_exists;
use function range;

final class CompressingSerializerTest extends TestCase
{
    protected function setUp(): void
    {
        if (!function_exists('gzcompress')) {
            self::markTestSkipped('gzcompress unavailable.');
        }
    }

    public function test_serializing_rows(): void
    {
        $rows = array_to_rows(
            array_map(
                static fn(): array => [
                    'integer' => 1,
                    'string' => 'string',
                    'boolean' => true,
                    'datetime' => new DateTimeImmutable('2022-01-01 00:00:00'),
                    'null' => null,
                    'float' => 0.12,
                    'struct' => ['integer' => 1, 'string' => 'string'],
                ],
                range(0, 100),
            ),
            schema(
                int_schema('integer'),
                str_schema('string'),
                bool_schema('boolean'),
                datetime_schema('datetime'),
                str_schema('null', nullable: true),
                float_schema('float'),
                structure_schema('struct', type_structure(['integer' => type_integer(), 'string' => type_string()])),
            ),
        );

        $serializer = new CompressingSerializer(new FloeSerializer(new AdaptiveBackend()));

        static::assertEquals($rows, unserialize_from_string($serializer, serialize_to_string($serializer, $rows)));
    }

    public function test_serialize_and_unserialize_close_their_streams(): void
    {
        $memory = memory_filesystem();
        $filesystem = new RecordingFilesystem($memory);
        $serializer = new CompressingSerializer(new FloeSerializer(new AdaptiveBackend()));
        $serializer->serialize(array_to_rows([[
            'id' => 1,
        ]], schema(int_schema('id'))), $filesystem->writeTo(path('memory://rows')));
        $source = new ClosingSpySourceStream($memory->readFrom(path('memory://rows')));

        $serializer->unserialize($source);

        static::assertSame(['writeTo', 'append', 'close'], $filesystem->calls);
        static::assertSame(1, $source->closeCount);
    }
}
