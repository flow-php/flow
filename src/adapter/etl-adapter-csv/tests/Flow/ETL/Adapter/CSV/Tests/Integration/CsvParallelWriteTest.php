<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\CSV\Tests\Integration;

use Flow\ETL\API\DataFrame;
use Flow\ETL\Tests\Context\ExtractedRows;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Context\SortedRows;
use Flow\ETL\Tests\Context\WrittenFiles;
use Flow\ETL\Tests\FlowIntegrationTestCase;

use function count;
use function Flow\ETL\Adapter\CSV\from_csv;
use function Flow\ETL\Adapter\CSV\to_csv;
use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\overwrite;
use function Flow\ETL\DSL\process_launcher;
use function Flow\ETL\DSL\ref;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;
use function Flow\Floe\DSL\from_floe;
use function glob;

final class CsvParallelWriteTest extends FlowIntegrationTestCase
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
            ->write(to_csv($this->cacheDir->suffix('/serial/part-{part}.csv')))
            ->run();
        data_frame(config_builder()->launcher($launcher)->build())
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->write(to_csv($this->cacheDir->suffix('/parallel/part-{part}.csv')))
            ->run();

        $parts = WrittenFiles::under($this->cacheDir->suffix('/parallel'));

        static::assertSame(['part-00000.csv'], WrittenFiles::under($this->cacheDir->suffix('/serial')));
        static::assertGreaterThan(1, count($parts));
        static::assertSame(
            ExtractedRows::of(from_csv($this->cacheDir->suffix('/serial/part-00000.csv')))->toArray(),
            ExtractedRows::of(from_csv($this->cacheDir->suffix('/parallel/part-*.csv')))->toArray(),
        );

        foreach ($parts as $part) {
            static::assertStringStartsWith(
                "id\n",
                native_local_filesystem()->readFrom($this->cacheDir->suffix('/parallel/' . $part))->content(),
            );
        }

        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
        static::assertSame([], glob($this->cacheDir->path() . '/flow-php-launch/flow-php-rows/*') ?: []);
    }

    public function test_two_overwrites_under_one_root_commit_their_own_parts(): void
    {
        foreach (['a', 'b', 'c'] as $name) {
            FloeFilesContext::writeSections(native_local_filesystem(), $this->cacheDir->uri() . "/{$name}.floe", 2, 10);
        }

        $write = static fn(DataFrame $frame, string $out): DataFrame => $frame
            ->write(to_csv(path($out . '/high-{part}.csv'))->saveMode(overwrite()))
            ->write(to_csv(path($out . '/all-{part}.csv'))->saveMode(overwrite()));

        foreach (['serial', 'parallel'] as $lane) {
            foreach (['high', 'all'] as $name) {
                native_local_filesystem()
                    ->writeTo($this->cacheDir->suffix("/{$lane}/{$name}-00099.csv"))
                    ->append("id\n0\n")
                    ->close();
            }
        }

        $write(
            data_frame()->read(from_floe($this->cacheDir->suffix('/*.floe'))),
            $this->cacheDir->path() . '/serial',
        )->run();
        $write(
            data_frame(
                config_builder()
                    ->launcher(process_launcher(
                        capacity(slots: 2, split_bytes: 200, threshold_bytes: 1),
                        exchange_root: $this->cacheDir,
                    ))
                    ->build(),
            )
                ->read(from_floe($this->cacheDir->suffix('/*.floe'))),
            $this->cacheDir->path() . '/parallel',
        )->run();

        static::assertGreaterThan(1, count(glob($this->cacheDir->path() . '/parallel/all-*.csv') ?: []));
        static::assertGreaterThan(1, count(glob($this->cacheDir->path() . '/parallel/high-*.csv') ?: []));
        static::assertSame([], glob($this->cacheDir->path() . '/*/*-00099.csv') ?: []);

        foreach (['all', 'high'] as $name) {
            static::assertEquals(
                SortedRows::of(
                    ExtractedRows::of(from_csv($this->cacheDir->suffix("/serial/{$name}-*.csv"))),
                    ref('id'),
                )->toArray(),
                SortedRows::of(
                    ExtractedRows::of(from_csv($this->cacheDir->suffix("/parallel/{$name}-*.csv"))),
                    ref('id'),
                )->toArray(),
            );
        }

        static::assertSame([], WrittenFiles::temporaryOutputs($this->cacheDir));
    }

    public function test_an_overwrite_on_a_memory_filesystem_writes_in_the_parent_and_replaces_the_parts(): void
    {
        foreach (['a', 'b', 'c'] as $name) {
            FloeFilesContext::writeSections(native_local_filesystem(), $this->cacheDir->uri() . "/{$name}.floe", 2, 10);
        }

        $memory = memory_filesystem();
        $memory->writeTo(path('memory://out/part-00099.csv'))->append("id\n0\n")->close();

        data_frame(
            config_builder()
                ->launcher(process_launcher(
                    capacity(slots: 2, split_bytes: 200, threshold_bytes: 1),
                    exchange_root: $this->cacheDir,
                ))
                ->build(),
        )
            ->read(from_floe($this->cacheDir->suffix('/*.floe')))
            ->write(to_csv(path('memory://out/part-{part}.csv'), filesystem: $memory)->saveMode(overwrite()))
            ->run();

        $parts = [];

        foreach ($memory->list(path('memory://out/**/*')) as $status) {
            $parts[] = $status->path->uri();
        }

        // a memory filesystem does not reach a worker process, so the write stays in the parent: one part
        static::assertSame(['memory://out/part-00000.csv'], $parts);
        static::assertSame(
            ExtractedRows::of(from_floe($this->cacheDir->suffix('/*.floe')))->count(),
            ExtractedRows::of(from_csv(path('memory://out/part-00000.csv'), filesystem: $memory))->count(),
        );
    }
}
