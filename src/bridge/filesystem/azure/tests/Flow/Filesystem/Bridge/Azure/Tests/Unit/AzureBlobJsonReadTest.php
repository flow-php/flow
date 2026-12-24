<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure\Tests\Unit;

use Flow\ETL\Tests\FlowTestCase;
use Flow\Filesystem\Bridge\Azure\Tests\Double\InMemoryBlobService;

use function Flow\ETL\Adapter\JSON\from_json;
use function Flow\ETL\Adapter\JSON\from_json_lines;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\Filesystem\Bridge\Azure\DSL\azure_filesystem;
use function Flow\Filesystem\DSL\path;
use function str_repeat;

final class AzureBlobJsonReadTest extends FlowTestCase
{
    public function test_json_lines_are_read_with_one_request(): void
    {
        $filesystem = azure_filesystem(new InMemoryBlobService(str_repeat("{\"id\":1}\n", 10_000), maxReads: 1));

        static::assertSame(
            10_000,
            data_frame()
                ->read(from_json_lines(
                    path('azure-blob://f.txt'),
                    filesystem: $filesystem,
                )->withSchema(schema(int_schema('id'))))
                ->count(),
        );
    }

    public function test_a_json_array_is_read_with_one_request(): void
    {
        $filesystem = azure_filesystem(
            new InMemoryBlobService('[' . str_repeat('{"id":1},', 9_999) . '{"id":1}]', maxReads: 1),
        );

        static::assertSame(
            10_000,
            data_frame()
                ->read(from_json(path('azure-blob://f.txt'), filesystem: $filesystem)->withSchema(schema(int_schema(
                    'id',
                ))))
                ->count(),
        );
    }

    public function test_a_json_document_with_a_pointer_is_read_with_one_request(): void
    {
        $filesystem = azure_filesystem(
            new InMemoryBlobService('{"items":[' . str_repeat('{"id":1},', 9_999) . '{"id":1}]}', maxReads: 1),
        );

        static::assertSame(
            10_000,
            data_frame()
                ->read(from_json(
                    path('azure-blob://f.txt'),
                    pointer: '/items',
                    filesystem: $filesystem,
                )->withSchema(schema(int_schema('id'))))
                ->count(),
        );
    }
}
