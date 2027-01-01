<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Integration\Runtime\Read;

use Flow\ETL\API\DataFrame;
use Flow\ETL\Operators\Processor\TopNProcessor;
use Flow\ETL\Runtime\Launcher\Launcher;
use Flow\ETL\Runtime\Launcher\ProcessLauncher;
use Flow\ETL\Runtime\Shuffle\ColumnsRouting;
use Flow\ETL\Runtime\Shuffle\RangeRouting;
use Flow\ETL\Runtime\Shuffle\ShuffleLaunch;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Double\RecordingLauncher;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use Flow\ETL\Values\NullsOrder;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;

use function array_chunk;
use function array_column;
use function array_map;
use function array_unique;
use function count;
use function filesize;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\process_launcher;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;
use function Flow\Types\DSL\type_instance_of;
use function glob;
use function intdiv;
use function max;
use function range;
use function sort;
use function var_export;

final class ShuffleSortTest extends FlowIntegrationTestCase
{
    public int $fileBytes = 0;

    protected function setUp(): void
    {
        parent::setUp();

        foreach (['a', 'b', 'c'] as $file => $name) {
            $rows = [];

            foreach (range(1, 1000) as $row) {
                $id = ($file * 1000) + $row;
                $rows[] = [
                    'id' => $id,
                    'k' => ($id % 11) === 0 ? null : ($id * 7919) % 1000,
                    'v' => $id % 50,
                    's' => 's' . ($id % 7),
                ];
            }

            $uri = $this->cacheDir->path() . "/src/{$name}.floe";
            FloeFilesContext::writeSectioned(
                native_local_filesystem(),
                $uri,
                ...array_map(
                    static fn(array $section): Rows => array_to_rows($section, self::schema()),
                    array_chunk($rows, 500),
                ),
            );
            $this->fileBytes = (int) filesize($uri);
        }
    }

    public static function schema(): Schema
    {
        return schema(int_schema('id'), int_schema('k', true), int_schema('v'), str_schema('s'));
    }

    public function frame(?Launcher $launcher): DataFrame
    {
        return data_frame($launcher === null ? config_builder() : config_builder()->launcher($launcher))
            ->read(from_floe($this->cacheDir->suffix('/src/*.floe')));
    }

    public function launcher(): ProcessLauncher
    {
        return process_launcher(
            capacity(slots: 2, split_bytes: max(1, intdiv($this->fileBytes, 2)), threshold_bytes: 1),
            exchange_root: $this->cacheDir,
        );
    }

    public function assertNoLeftover(): void
    {
        static::assertDirectoryExists($this->cacheDir->path() . '/flow-php-launch');
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
        static::assertSame([], glob($this->cacheDir->path() . '/flow-php-launch/flow-php-rows/*') ?: []);
    }

    public function test_a_sort_equals_the_serial_sequence(): void
    {
        $sorts = [
            'asc' => static fn(DataFrame $frame): DataFrame => $frame->sortBy(ref('k')),
            'desc' => static fn(DataFrame $frame): DataFrame => $frame->sortBy(ref('k')->desc()),
            'nulls last' => static fn(DataFrame $frame): DataFrame => $frame->sortBy(ref('k')->asc(NullsOrder::LAST)),
            'two keys' => static fn(DataFrame $frame): DataFrame => $frame->sortBy([ref('v'), ref('id')->desc()]),
            'equal keys across splits' => static fn(DataFrame $frame): DataFrame => $frame->sortBy([
                ref('s'),
                ref('id'),
            ]),
        ];

        foreach ($sorts as $name => $sort) {
            $launcher = new RecordingLauncher($this->launcher());

            static::assertSame(
                var_export($sort($this->frame(null))->fetch()->toArray(), true),
                var_export($sort($this->frame($launcher))->fetch()->toArray(), true),
                $name,
            );
            static::assertInstanceOf(
                RangeRouting::class,
                type_instance_of(ShuffleLaunch::class)->assert(Launchers::cut($launcher, 0)->stage)->shuffle?->routing,
                $name,
            );
        }

        $this->assertNoLeftover();
    }

    public function test_a_hot_key_lands_in_one_range(): void
    {
        static::assertSame(
            range(1, 3000),
            array_column(
                $this
                    ->frame($this->launcher())
                    ->withColumn('hot', ref('id')->mod(ref('id')))
                    ->sortBy([ref('hot'), ref('id')])
                    ->fetch()
                    ->toArray(),
                'id',
            ),
        );
        $this->assertNoLeftover();
    }

    public function test_a_sort_written_to_parts_reads_back_in_part_order_as_the_serial_sequence(): void
    {
        $this
            ->frame($this->launcher())
            ->sortBy([ref('k')->desc(), ref('id')])
            ->write(to_floe($this->cacheDir->suffix('/out/part-{part}.floe')))
            ->run();

        $parts = glob($this->cacheDir->path() . '/out/part-*.floe') ?: [];
        sort($parts);
        $sequence = [];

        foreach ($parts as $part) {
            $sequence = [...$sequence, ...data_frame()->read(from_floe($part))->fetch()->toArray()];
        }

        static::assertGreaterThan(1, count($parts));
        static::assertSame(
            var_export(
                $this
                    ->frame(null)
                    ->sortBy([ref('k')->desc(), ref('id')])
                    ->fetch()
                    ->toArray(),
                true,
            ),
            var_export($sequence, true),
        );
        $this->assertNoLeftover();
    }

    public function test_a_top_n_equals_the_serial_rows_as_a_set(): void
    {
        $top = static fn(DataFrame $frame): DataFrame => $frame->sortBy([ref('v')->desc(), ref('id')])->limit(5);
        $launcher = new RecordingLauncher($this->launcher());
        $parallel = $top($this->frame($launcher));

        static::assertSame(
            var_export($top($this->frame(null))->fetch()->toArray(), true),
            var_export($parallel->fetch()->toArray(), true),
        );

        static::assertSame(
            [ColumnsRouting::class, [TopNProcessor::class], [TopNProcessor::class]],
            Launchers::shape(type_instance_of(ShuffleLaunch::class)->assert(Launchers::cut(
                $launcher,
                0,
            )->stage)->shuffle),
        );
        $this->assertNoLeftover();
    }

    public function test_no_run_bucket_is_left(): void
    {
        $rows = $this->frame($this->launcher())->sortBy(ref('id')->desc())->limit(10)->fetch()->toArray();

        static::assertCount(10, $rows);
        static::assertCount(10, array_unique(array_column($rows, 'id')));
        $this->assertNoLeftover();
    }
}
