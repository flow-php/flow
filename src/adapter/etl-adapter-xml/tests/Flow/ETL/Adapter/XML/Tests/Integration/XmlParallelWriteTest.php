<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\XML\Tests\Integration;

use DOMDocument;
use Flow\ETL\Tests\Context\ExtractedRows;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\WrittenFiles;
use Flow\ETL\Tests\FlowIntegrationTestCase;

use function array_map;
use function count;
use function Flow\ETL\Adapter\XML\from_xml;
use function Flow\ETL\Adapter\XML\to_xml;
use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\process_launcher;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Floe\DSL\from_floe;
use function Flow\Types\DSL\type_instance_of;
use function glob;

final class XmlParallelWriteTest extends FlowIntegrationTestCase
{
    public function test_parts_read_back_equal_the_serial_write(): void
    {
        foreach (['a', 'b', 'c'] as $name) {
            FloeFilesContext::writeSections(native_local_filesystem(), $this->cacheDir->uri() . "/{$name}.floe", 2, 10);
        }

        $launcher = process_launcher(
            capacity(slots: 2, split_bytes: 200, threshold_bytes: 1),
            exchange_root: $this->cacheDir,
        );

        data_frame()
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->write(to_xml($this->cacheDir->suffix('/serial/part-{part}.xml')))
            ->run();
        data_frame(config_builder()->launcher($launcher)->build())
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->write(to_xml($this->cacheDir->suffix('/parallel/part-{part}.xml')))
            ->run();

        $parts = WrittenFiles::under($this->cacheDir->suffix('/parallel'));

        static::assertSame(['part-00000.xml'], WrittenFiles::under($this->cacheDir->suffix('/serial')));
        static::assertGreaterThan(1, count($parts));
        $xml = static fn(array $row): string => (
            type_instance_of(DOMDocument::class)->assert($row['node'])->saveXML() ?: ''
        );

        static::assertSame(
            array_map(
                $xml,
                ExtractedRows::of(from_xml($this->cacheDir->suffix('/serial/part-00000.xml'), 'rows/row'))->toArray(),
            ),
            array_map(
                $xml,
                ExtractedRows::of(from_xml($this->cacheDir->suffix('/parallel/part-*.xml'), 'rows/row'))->toArray(),
            ),
        );
        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
        static::assertSame([], glob($this->cacheDir->path() . '/flow-php-launch/flow-php-rows/*') ?: []);
    }
}
