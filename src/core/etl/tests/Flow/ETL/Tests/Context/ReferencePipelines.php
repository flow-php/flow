<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Flow\ETL\API\Config\ConfigBuilder;
use Flow\ETL\Runtime\Launcher\Launcher;
use Flow\ETL\Values\Join\JoinType;
use Flow\ETL\Values\Memory\Unit;
use Flow\ETL\Values\Rows;

use function array_column;
use function date;
use function Flow\ETL\DSL\analyze;
use function Flow\ETL\DSL\append;
use function Flow\ETL\DSL\config_builder;
use function Flow\ETL\DSL\count;
use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\external_sort;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\hash_group_by;
use function Flow\ETL\DSL\hash_join;
use function Flow\ETL\DSL\join_on;
use function Flow\ETL\DSL\lit;
use function Flow\ETL\DSL\overwrite;
use function Flow\ETL\DSL\pivot_values;
use function Flow\ETL\DSL\ref;
use function Flow\ETL\DSL\row_number;
use function Flow\ETL\DSL\sum;
use function Flow\ETL\DSL\window;
use function Flow\Floe\DSL\from_floe;
use function Flow\Floe\DSL\to_floe;
use function json_encode;
use function usort;
use function var_export;

final readonly class ReferencePipelines
{
    public const array COUNTRIES = ['PL', 'DE', 'US', 'FR'];

    public const int ROWS_PER_FILE = 120;

    public function __construct(
        public string $root,
    ) {}

    /**
     * @param null|Launcher $launcher null reads in this process
     */
    public static function config(?Launcher $launcher): ConfigBuilder
    {
        return $launcher === null ? config_builder() : config_builder()->launcher($launcher);
    }

    /**
     * @return list<array<array-key, mixed>> for runs that do not fix an order
     */
    public static function sorted(Rows $rows): array
    {
        $all = $rows->toArray();
        usort($all, static fn(array $a, array $b): int => var_export($a, true) <=> var_export($b, true));

        return $all;
    }

    public function fixtures(): void
    {
        $customers = [];

        for ($i = 0; $i < 10; $i++) {
            $customers[] = [
                'customer_id' => $i,
                'name' => 'customer ' . $i,
                'segment' => ($i % 2) === 0 ? 'b2b' : 'b2c',
            ];
        }

        data_frame()
            ->read(from_array($customers))
            ->write(to_floe($this->root . '/fixtures/customers.floe'))
            ->run();

        for ($file = 0; $file < 3; $file++) {
            $orders = [];
            $sales = [];
            $events = [];

            for ($i = 0; $i < self::ROWS_PER_FILE; $i++) {
                $id = ($file * self::ROWS_PER_FILE) + $i;
                $orders[] = [
                    'id' => $id,
                    'customer_id' => $id % 10,
                    'country' => self::COUNTRIES[$id % 4],
                    'status' => ($id % 3) === 0 ? 'paid' : 'new',
                    'price' => ($id % 97) * 1.25,
                    'qty' => ($id % 7) + 1,
                    'created_at' => date('Y-m-d H:i:s', 1_700_000_000 + ($id * 3600)),
                    'tags' => (string) json_encode(['a' => $id % 5, 'b' => ['x', 'y']]),
                ];
                $sales[] = [
                    'id' => $id,
                    'country' => self::COUNTRIES[$id % 4],
                    'amount' => $id % 113,
                    'day' => 1 + ($id % 28),
                ];
                $events[] = [
                    'id' => $id,
                    'user' => $id % 8,
                    'kind' => ['view', 'click', 'buy'][$id % 3],
                    'value' => $id % 17,
                    'meta' => [
                        'source' => ($id % 2) === 0 ? 'web' : 'app',
                        'labels' => ['l' . ($id % 3), 'l' . ($id % 5)],
                    ],
                ];
            }

            data_frame()
                ->read(from_array($orders))
                ->write(to_floe($this->root . "/fixtures/orders/orders-{$file}.floe"))
                ->run();
            data_frame()
                ->read(from_array($sales))
                ->write(to_floe($this->root . "/fixtures/sales/sales-{$file}.floe"))
                ->run();
            data_frame()
                ->read(from_array($events))
                ->write(to_floe($this->root . "/fixtures/events/events-{$file}.floe"))
                ->run();
        }
    }

    /** $hash forces the join side over the broadcast limit, so the join is hashed. */
    public function joinGroupSortCacheWrite(?Launcher $launcher, bool $hash, string $out): Rows
    {
        $config = self::config($launcher);

        if ($hash) {
            $config = $config->join(hash_join()->broadcastLimit(Unit::fromBytes(1)));
        }

        data_frame($config)
            ->read(from_floe($this->root . '/fixtures/orders/*.floe'))
            ->filter(ref('status')->equals(lit('paid')))
            ->withColumn('total', ref('price')->multiply(ref('qty')))
            ->join(
                data_frame(self::config($launcher))->read(from_floe($this->root . '/fixtures/customers.floe')),
                join_on(['customer_id' => 'customer_id'], 'c_'),
                JoinType::inner,
            )
            ->groupBy([ref('country'), ref('c_segment')])
            ->aggregate(sum(ref('total')), count(ref('id')))
            ->sortBy(ref('country'))
            ->cache()
            ->write(to_floe($out . '/totals-{part}.floe'))
            ->run();

        return data_frame()->read(from_floe($out . '/totals-*.floe'))->fetch();
    }

    public function readAndWriteParts(?Launcher $launcher, string $out): Rows
    {
        data_frame(self::config($launcher))
            ->read(from_floe($this->root . '/fixtures/orders/*.floe'))
            ->write(to_floe($out . '/orders-{part}.floe'))
            ->run();

        return data_frame()->read(from_floe($out . '/orders-*.floe'))->fetch();
    }

    /**
     * @return array{int, int}
     */
    public function filteredLimitCountAndSourceStatistics(?Launcher $launcher): array
    {
        return [
            data_frame(self::config($launcher))
                ->read(from_floe($this->root . '/fixtures/sales/*.floe'))
                ->filter(ref('amount')->greaterThan(lit(100)))
                ->limit(20)
                ->count(),
            data_frame(self::config($launcher))
                ->read(from_floe($this->root . '/fixtures/sales/*.floe'))
                ->run(analyze: analyze()->withSourceStatistics())
                ->statistics()
                ->totalRows(),
        ];
    }

    public function windowDistinctPivotWrite(?Launcher $launcher, string $out): Rows
    {
        data_frame(self::config($launcher))
            ->read(from_floe($this->root . '/fixtures/events/*.floe'))
            ->withColumn('rn', row_number()->over(window()->partitionBy(ref('user'))->orderBy(ref('id'))))
            ->dropDuplicates(ref('user'), ref('kind'))
            ->groupBy(ref('user'))
            ->pivot(ref('kind'), pivot_values('view', 'click', 'buy'))
            ->aggregate(sum(ref('value')))
            ->write(to_floe($out . '/pivot-{part}.floe'))
            ->run();

        return data_frame()->read(from_floe($out . '/pivot-*.floe'))->fetch();
    }

    public function spillingGroupByAndSort(?Launcher $launcher, string $out): Rows
    {
        data_frame(self::config($launcher)->sort(external_sort()->memoryLimit(Unit::fromBytes(1))->bucketsCount(2)))
            ->read(from_floe($this->root . '/fixtures/orders/*.floe'))
            ->groupBy(ref('customer_id'), hash_group_by()->memoryLimit(Unit::fromBytes(1)))
            ->aggregate(sum(ref('qty')))
            ->sortBy(ref('qty_sum')->desc())
            ->write(to_floe($out . '/spilled-{part}.floe'))
            ->run();

        return data_frame()->read(from_floe($out . '/spilled-*.floe'))->fetch();
    }

    /**
     * @return array{int, list<array<array-key, mixed>>}
     */
    public function partitionedOverwriteAppendAndPrunedRead(?Launcher $launcher, string $out): array
    {
        foreach ([overwrite(), append()] as $mode) {
            data_frame(self::config($launcher))
                ->read(from_floe($this->root . '/fixtures/sales/*.floe'))
                ->write(to_floe($out . '/partitioned/sales.floe')->partitionBy(ref('country'))->saveMode($mode))
                ->run();
        }

        $polish = static fn() => data_frame(self::config($launcher))
            ->read(from_floe($out . '/partitioned/**/*.floe'))
            ->filter(ref('country')->equals(lit('PL')));

        return [$polish()->count(), self::sorted($polish()->fetch())];
    }

    /**
     * @return array{Rows, array<array-key, mixed>}
     */
    public function rangeSortWriteAndTopN(?Launcher $launcher, string $out): array
    {
        data_frame(self::config($launcher))
            ->read(from_floe($this->root . '/fixtures/orders/*.floe'))
            ->sortBy([ref('price')->desc(), ref('id')])
            ->write(to_floe($out . '/sorted-{part}.floe'))
            ->run();

        return [
            data_frame()->read(from_floe($out . '/sorted-*.floe'))->fetch(),
            array_column(
                data_frame(self::config($launcher))
                    ->read(from_floe($this->root . '/fixtures/orders/*.floe'))
                    ->sortBy(ref('price')->desc())
                    ->limit(5)
                    ->fetch()
                    ->toArray(),
                'price',
            ),
        ];
    }
}
