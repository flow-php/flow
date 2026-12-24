<?php

declare(strict_types=1);

namespace Flow\Filesystem\Bridge\Azure\Tests\Unit;

use Flow\ETL\Storage\Floe\FloeFiles;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Column\PhpBackend;
use Flow\Filesystem\Bridge\Azure\Tests\Double\InMemoryBlobService;

use function array_sum;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Filesystem\Bridge\Azure\DSL\azure_filesystem;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Floe\DSL\from_floe;
use function str_repeat;

final class AzureBlobFloeReadTest extends FlowTestCase
{
    public function test_a_floe_file_is_read_with_one_request_after_its_footers(): void
    {
        $memory = memory_filesystem();
        $rows = array_to_rows([['s' => str_repeat('x', 40_000)]], schema(str_schema('s')));
        $writer = new FloeFiles($memory, new PhpBackend())->create(path('memory://f.floe'), $rows->schema());

        for ($frame = 0; $frame < 4; $frame++) {
            $writer->write($rows);
        }

        $writer->close();

        $counts = [];

        foreach (data_frame()->read(from_floe(
            path('azure-blob://f.txt'),
            filesystem: azure_filesystem(
                new InMemoryBlobService($memory->readFrom(path('memory://f.floe'))->content(), maxReads: 7),
            ),
        ))->get() as $batch) {
            $counts[] = $batch->count();
        }

        static::assertSame(4, array_sum($counts));
    }
}
