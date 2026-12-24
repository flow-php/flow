<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure\Tests\Unit;

use Flow\ETL\Tests\FlowTestCase;
use Flow\Filesystem\Bridge\Azure\Tests\Double\InMemoryBlobService;

use function Flow\ETL\Adapter\XML\from_xml;
use function Flow\ETL\DSL\data_frame;
use function Flow\Filesystem\Bridge\Azure\DSL\azure_filesystem;
use function Flow\Filesystem\DSL\path;
use function str_repeat;

final class AzureBlobXmlReadTest extends FlowTestCase
{
    public function test_an_xml_file_is_read_with_one_request(): void
    {
        $filesystem = azure_filesystem(
            new InMemoryBlobService('<rows>' . str_repeat('<row><id>1</id></row>', 2_000) . '</rows>', maxReads: 1),
        );

        static::assertSame(
            2_000,
            data_frame()->read(from_xml(path('azure-blob://f.txt'), 'rows/row', $filesystem))->count(),
        );
    }
}
