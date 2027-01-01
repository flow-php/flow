<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\Parquet\Tests\Integration;

use Flow\ETL\Tests\Context\ExtractedRows;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\WrittenFiles;
use Flow\ETL\Tests\FlowIntegrationTestCase;

use function count;
use function Flow\ETL\Adapter\Parquet\from_parquet;
use function Flow\ETL\Adapter\Parquet\to_parquet;
use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\process_launcher;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Floe\DSL\from_floe;
use function glob;

final class ParquetParallelWriteTest extends FlowIntegrationTestCase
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
            ->write(to_parquet($this->cacheDir->suffix('/serial/part-{part}.parquet')))
            ->run();
        data_frame(config_builder()->launcher($launcher)->build())
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->write(to_parquet($this->cacheDir->suffix('/parallel/part-{part}.parquet')))
            ->run();

        $parts = WrittenFiles::under($this->cacheDir->suffix('/parallel'));

        static::assertSame(['part-00000.parquet'], WrittenFiles::under($this->cacheDir->suffix('/serial')));
        static::assertGreaterThan(1, count($parts));
        static::assertSame(
            ExtractedRows::of(from_parquet($this->cacheDir->suffix('/serial/part-00000.parquet')))->toArray(),
            ExtractedRows::of(from_parquet($this->cacheDir->suffix('/parallel/part-*.parquet')))->toArray(),
        );
        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
        static::assertSame([], glob($this->cacheDir->path() . '/flow-php-launch/flow-php-rows/*') ?: []);
    }
}
