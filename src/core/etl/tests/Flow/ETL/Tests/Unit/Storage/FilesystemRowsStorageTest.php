<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Storage;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Storage\FilesystemRowsStorage;
use Flow\ETL\Tests\Context\DescribableFixtures;
use Flow\ETL\Tests\Context\RowsStorageContext;
use Flow\ETL\Tests\Double\CountingFilesystem;
use Flow\ETL\Tests\Double\FixedTmpDirFilesystem;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Tests\Mother\FilesystemRowsStorageMother;
use Flow\ETL\Values\Column\PhpBackend;
use PHPUnit\Framework\Attributes\TestWith;

use function array_column;
use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\Filesystem\DSL\memory_filesystem;
use function Flow\Filesystem\DSL\path;
use function iterator_to_array;
use function range;

final class FilesystemRowsStorageTest extends FlowTestCase
{
    /**
     * @param int<1, max> $batchSize
     * @param list<int> $appends
     * @param list<int> $batches
     */
    #[TestWith([3, [1, 1, 1, 1], [3, 1]])]
    #[TestWith([3, [2, 2], [2, 2]])]
    #[TestWith([3, [2, 1], [3]])]
    #[TestWith([2, [2, 1, 1, 1], [2, 2, 1]])]
    #[TestWith([3, [2, 2, 2], [2, 2, 2]])]
    public function test_get_coalesces_small_appends_into_batches(int $batchSize, array $appends, array $batches): void
    {
        $storage = FilesystemRowsStorageMother::inMemoryWithBatchSize($batchSize);
        $id = 0;

        foreach ($appends as $size) {
            $storage->append('bucket', array_to_rows(
                array_map(
                    static function () use (&$id): array {
                        return ['id' => ++$id];
                    },
                    range(1, $size),
                ),
                schema(int_schema('id')),
            ));
        }

        static::assertSame($batches, array_map(
            static fn($rows): int => $rows->count(),
            iterator_to_array($storage->get('bucket'), false),
        ));
    }

    public function test_a_closed_key_is_readable_by_another_storage_on_the_same_filesystem(): void
    {
        $filesystem = memory_filesystem();
        $storage = FilesystemRowsStorageMother::on($filesystem);
        $storage->append('bucket', array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))));
        $storage->close('bucket');

        static::assertSame(2, FilesystemRowsStorageMother::on($filesystem)->rows('bucket')->exactly());
    }

    public function test_schema_sections_and_slice_close_the_open_writer_first(): void
    {
        $rows = array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id')));

        $schema = FilesystemRowsStorageMother::inMemory();
        $schema->append('bucket', $rows);
        $sections = FilesystemRowsStorageMother::inMemory();
        $sections->append('bucket', $rows);
        $slice = FilesystemRowsStorageMother::inMemory();
        $slice->append('bucket', $rows);

        static::assertEquals(schema(int_schema('id')), $schema->schema('bucket'));
        static::assertSame([0], $sections->sections('bucket'));
        static::assertSame([2], array_column(RowsStorageContext::rows($slice->slice('bucket', 1)), 'id'));
    }

    public function test_sections_start_at_the_row_offset_of_each_write_session(): void
    {
        $storage = FilesystemRowsStorageMother::inMemory();
        $storage->append('bucket', array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))));
        $storage->close('bucket');
        $storage->append('bucket', array_to_rows([['id' => 3]], schema(int_schema('id'))));
        $storage->close('bucket');
        $storage->append('bucket', array_to_rows([['id' => 4]], schema(int_schema('id'))));

        static::assertSame([0, 2, 3], $storage->sections('bucket'));
    }

    public function test_a_batch_size_of_zero_is_refused(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Batch size must be at least 1');

        // @mago-ignore analysis:invalid-argument
        new FilesystemRowsStorage(memory_filesystem(), path('memory://cache'), new PhpBackend(), 0);
    }

    public function test_a_batch_size_of_one_yields_one_row_per_batch(): void
    {
        $storage = FilesystemRowsStorageMother::inMemoryWithBatchSize(1);
        $storage->append('bucket', array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))));

        static::assertSame(
            [1, 1],
            array_map(static fn($rows): int => $rows->count(), iterator_to_array($storage->get('bucket'), false)),
        );
    }

    public function test_a_null_cache_dir_falls_back_to_the_system_tmp_dir(): void
    {
        $memory = memory_filesystem();
        $storage = new FilesystemRowsStorage(
            new FixedTmpDirFilesystem($memory, path('memory://tmp')),
            null,
            new PhpBackend(),
        );
        $storage->append('bucket', array_to_rows([['id' => 1]], schema(int_schema('id'))));
        $storage->close('bucket');

        static::assertCount(1, iterator_to_array(
            $memory->list(path('memory://tmp/flow-php-rows/*/bucket.floe')),
            false,
        ));
    }

    public function test_append_then_get_returns_rows_in_order_across_appends(): void
    {
        $storage = FilesystemRowsStorageMother::inMemoryWithBatchSize(2);
        $storage->append('bucket', array_to_rows([['id' => 1], ['id' => 2], ['id' => 3]], schema(int_schema('id'))));
        $storage->append('bucket', array_to_rows([['id' => 4]], schema(int_schema('id'))));

        static::assertSame([1, 2, 3, 4], array_column(RowsStorageContext::rows($storage->get('bucket')), 'id'));
    }

    public function test_the_default_batch_size_is_2048_rows(): void
    {
        $storage = FilesystemRowsStorageMother::inMemory();
        $storage->append('bucket', array_to_rows(
            array_map(static fn(int $id): array => ['id' => $id], range(1, 2049)),
            schema(int_schema('id')),
        ));

        static::assertSame(
            [2048, 1],
            array_map(static fn($rows): int => $rows->count(), iterator_to_array($storage->get('bucket'), false)),
        );
    }

    public function test_remove_deletes_what_get_reads(): void
    {
        $storage = FilesystemRowsStorageMother::inMemory();
        $storage->append('bucket', array_to_rows([['id' => 1]], schema(int_schema('id'))));
        $storage->remove('bucket');

        static::assertFalse($storage->has('bucket'));
        static::assertSame([], RowsStorageContext::rows($storage->get('bucket')));
    }

    public function test_a_missing_key_has_no_rows_no_schema_and_no_sections(): void
    {
        $storage = FilesystemRowsStorageMother::inMemory();

        static::assertFalse($storage->has('missing'));
        static::assertSame(0, $storage->rows('missing')->exactly());
        static::assertNull($storage->schema('missing'));
        static::assertSame([], $storage->sections('missing'));
        static::assertSame([], RowsStorageContext::rows($storage->get('missing')));
        static::assertSame([], iterator_to_array($storage->slice('missing', 0), false));
    }

    public function test_rows_and_sections_describe_two_appends(): void
    {
        $storage = FilesystemRowsStorageMother::inMemory();
        $storage->append('bucket', array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))));
        $storage->append('bucket', array_to_rows([['id' => 3]], schema(int_schema('id'))));

        static::assertTrue($storage->has('bucket'));
        static::assertSame(3, $storage->rows('bucket')->exactly());
        static::assertSame([0], $storage->sections('bucket'));
        static::assertSame([3], array_column(RowsStorageContext::rows($storage->slice('bucket', 2)), 'id'));
    }

    #[TestWith([0, 1])]
    #[TestWith([1, 1])]
    #[TestWith([5, 5])]
    public function test_a_rebuilt_batch_size_is_at_least_one(int $described, int $rebuilt): void
    {
        $data = DescribableFixtures::filesystemBuckets()->describe()?->normalize()['data'] ?? [];
        $data['batch_size'] = $described;

        static::assertSame(
            $rebuilt,
            FilesystemRowsStorage::fromDescription($data, new Rebuild())
                ->describe()
                ?->normalize()['data']['batch_size'],
        );
    }

    public function test_an_abandoned_get_closes_its_stream(): void
    {
        $filesystem = new CountingFilesystem(memory_filesystem());
        $storage = FilesystemRowsStorageMother::onWithBatchSize($filesystem, 1);
        $storage->append('bucket', array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))));
        $batches = $storage->get('bucket');
        $batches->current();
        unset($batches);

        static::assertSame(1, $filesystem->readFromCalls);
        static::assertSame(1, $filesystem->closedStreams());
    }

    public function test_an_abandoned_slice_closes_its_stream(): void
    {
        $filesystem = new CountingFilesystem(memory_filesystem());
        $storage = FilesystemRowsStorageMother::onWithBatchSize($filesystem, 1);
        $storage->append('bucket', array_to_rows([['id' => 1], ['id' => 2]], schema(int_schema('id'))));
        $batches = $storage->slice('bucket', 0);
        $batches->current();
        unset($batches);

        static::assertSame(1, $filesystem->readFromCalls);
        static::assertSame(1, $filesystem->closedStreams());
    }

    public function test_reading_the_footer_closes_its_stream(): void
    {
        $filesystem = new CountingFilesystem(memory_filesystem());
        $storage = FilesystemRowsStorageMother::on($filesystem);
        $storage->append('bucket', array_to_rows([['id' => 1]], schema(int_schema('id'))));
        $storage->close('bucket');

        static::assertTrue($storage->has('bucket'));
        static::assertSame(1, $filesystem->readFromCalls);
        static::assertSame(1, $filesystem->closedStreams());
    }
}
