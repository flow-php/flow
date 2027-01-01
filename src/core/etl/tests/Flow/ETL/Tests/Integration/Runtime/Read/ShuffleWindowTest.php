<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Integration\Runtime\Read;

use Flow\ETL\API\DataFrame;
use Flow\ETL\Operators\Processor\RepartitionProcessor;
use Flow\ETL\Operators\Processor\WindowProcessor;
use Flow\ETL\Runtime\Launcher\CutReason;
use Flow\ETL\Runtime\Launcher\Launcher;
use Flow\ETL\Runtime\Launcher\ProcessLauncher;
use Flow\ETL\Runtime\Shuffle\HashRouting;
use Flow\ETL\Runtime\Shuffle\ShuffleLaunch;
use Flow\ETL\Tests\Context\FloeFilesContext;
use Flow\ETL\Tests\Context\Launchers;
use Flow\ETL\Tests\Double\RecordingLauncher;
use Flow\ETL\Tests\FlowIntegrationTestCase;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;

use function array_chunk;
use function array_map;
use function filesize;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\capacity;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\process_launcher;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\row_number;
use function Flow\ETL\DSL\schema;
use function Flow\ETL\DSL\str_schema;
use function Flow\ETL\DSL\window;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Floe\DSL\from_floe;
use function Flow\Types\DSL\type_instance_of;
use function glob;
use function intdiv;
use function max;
use function range;
use function usort;
use function var_export;

final class ShuffleWindowTest extends FlowIntegrationTestCase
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
                    'k' => ($id % 13) === 0 ? null : 'k' . ($id % 50),
                    'v' => $id % 7,
                    's' => 's' . ($id % 3),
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
        return schema(int_schema('id'), str_schema('k', true), int_schema('v'), str_schema('s'));
    }

    /**
     * @return array<int, array<array-key, mixed>>
     */
    public static function sorted(Rows $rows): array
    {
        $all = $rows->toArray();
        usort($all, static fn(array $a, array $b): int => var_export($a, true) <=> var_export($b, true));

        return $all;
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

    public function assertRanInWorkers(): void
    {
        static::assertDirectoryExists($this->cacheDir->path() . '/flow-php-launch');
    }

    public function assertNoLeftover(): void
    {
        static::assertSame([], Launchers::runDirectories($this->cacheDir->path()));
        static::assertSame([], glob($this->cacheDir->path() . '/flow-php-launch/flow-php-rows/*') ?: []);
    }

    public function test_a_partitioned_window_equals_the_serial_values_per_partition(): void
    {
        $windowed = static fn(DataFrame $frame): DataFrame => $frame
            ->withColumn('rn', row_number()->over(window()->partitionBy(ref('k'))->orderBy(ref('id'))))
            ->sortBy([ref('k'), ref('id')]);
        $launcher = new RecordingLauncher($this->launcher());
        $parallel = $windowed($this->frame($launcher));

        static::assertSame(
            var_export($windowed($this->frame(null))->fetch()->toArray(), true),
            var_export($parallel->fetch()->toArray(), true),
        );

        static::assertSame(
            [HashRouting::class, [], [RepartitionProcessor::class, WindowProcessor::class]],
            Launchers::shape(type_instance_of(ShuffleLaunch::class)->assert(Launchers::cut(
                $launcher,
                0,
            )->stage)->shuffle),
        );
        $this->assertRanInWorkers();
        $this->assertNoLeftover();
    }

    public function test_a_window_before_a_limit_streams_in_the_parent(): void
    {
        $windowed = static fn(DataFrame $frame): DataFrame => $frame
            ->withColumn('rn', row_number()->over(window()->partitionBy(ref('k'))->orderBy(ref('id'))))
            ->limit(5);
        $launcher = new RecordingLauncher($this->launcher());
        $parallel = $windowed($this->frame($launcher));

        static::assertSame(
            var_export($windowed($this->frame(null))->fetch()->toArray(), true),
            var_export($parallel->fetch()->toArray(), true),
        );
        static::assertSame(CutReason::ordered, Launchers::cut($launcher, 0)->end);
        static::assertInstanceOf(RepartitionProcessor::class, Launchers::cut($launcher, 0)->from());
        $this->assertNoLeftover();
    }
}
