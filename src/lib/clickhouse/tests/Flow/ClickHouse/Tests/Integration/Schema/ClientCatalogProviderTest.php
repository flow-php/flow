<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Schema;

use Flow\ClickHouse\Schema\ClientCatalogProvider;
use Flow\ClickHouse\Schema\DefaultKind;
use Flow\ClickHouse\Schema\TableOptions;
use Flow\ClickHouse\Tests\Context\TransportsContext;
use Flow\ClickHouse\Tests\Integration\ClickHouseTestCase;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;

use function Flow\ClickHouse\DSL\clickhouse_client_catalog_provider;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_exclude_pattern;
use function Flow\ClickHouse\DSL\clickhouse_materialized_view;
use function Flow\ClickHouse\DSL\clickhouse_sql_function;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\ClickHouse\DSL\clickhouse_view;
use function sprintf;

final class ClientCatalogProviderTest extends ClickHouseTestCase
{
    private const string DATABASE = 'flow_catalog_test';

    private const string FUNCTION = 'flow_catalog_test_linear';

    protected function setUp(): void
    {
        parent::setUp();
        $this->tearDown();
        $this->transport->execute('CREATE DATABASE ' . self::DATABASE);
    }

    protected function tearDown(): void
    {
        $this->transport->execute('DROP DATABASE IF EXISTS ' . self::DATABASE . ' SYNC');
        $this->transport->execute('DROP FUNCTION IF EXISTS ' . self::FUNCTION);
        parent::tearDown();
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_the_full_table_reads_back_equal_and_stores_rows_in_the_same_order(string $transport): void
    {
        $client = $this->client($transport);
        $client->execute(
            clickhouse_table(
                'full',
                [
                    clickhouse_column('id', 'UInt64'),
                    clickhouse_column('day', 'Date', DefaultKind::DEFAULT, 'toDate(created)', 'the day'),
                    clickhouse_column('created', "DateTime64(3, 'UTC')", codec: 'Delta(8), ZSTD(1)'),
                    clickhouse_column('price', 'Decimal(18, 2)', DefaultKind::DEFAULT, '0'),
                    clickhouse_column('raw', 'String', DefaultKind::EPHEMERAL),
                    clickhouse_column('raw_upper', 'String', DefaultKind::DEFAULT, 'upper(raw)'),
                    clickhouse_column('next_id', 'UInt64', DefaultKind::ALIAS, 'id + 1'),
                    clickhouse_column('note', 'String', ttl: 'day + toIntervalYear(50)'),
                ],
                clickhouse_table_options(
                    orderBy: ['day', 'intHash32(id)'],
                    primaryKey: ['day', 'intHash32(id)'],
                    partitionBy: 'toYYYYMM(day)',
                    sampleBy: 'intHash32(id)',
                    ttl: 'day + toIntervalYear(60)',
                    settings: ['index_granularity' => 4096],
                    indexes: ['idx price TYPE minmax GRANULARITY 1'],
                    checks: ["tricky CHECK note != 'it\\'s, a CONSTRAINT'"],
                    projections: ["by_note (SELECT note, id WHERE note != 'a, (b' ORDER BY note)"],
                    comment: "it's a table",
                ),
                self::DATABASE,
            )->toSql(),
        );
        $read = $client->table(self::DATABASE . '.full');
        $client->execute(clickhouse_table('full_again', $read->columns, $read->options, self::DATABASE)->toSql());
        $again = $client->table(self::DATABASE . '.full_again');

        static::assertEquals($read, clickhouse_table('full', $again->columns, $again->options, self::DATABASE));
        static::assertSame(
            ['id', 'day', 'created', 'price', 'raw', 'raw_upper', 'next_id', 'note'],
            $read->columnNames(),
        );
        static::assertSame('intHash32(id)', $read->options->sampleBy);
        static::assertCount(1, $read->options->projections);
        static::assertSame(DefaultKind::EPHEMERAL, $read->column('raw')->defaultKind);
        static::assertSame('day + toIntervalYear(50)', $read->column('note')->ttl);
        static::assertSame(['index_granularity' => 4096], $read->options->settings);

        foreach (['full', 'full_again'] as $table) {
            $client->execute(
                'INSERT INTO '
                . self::DATABASE
                . ".{$table} (id, created, raw, note) SELECT number * 7 % 11, toDateTime64('2026-01-01', 3, 'UTC') + number * 40000, 'r', 'n' FROM numbers(10)",
            );
        }

        $rows =
            'SELECT _part, _part_offset, id, day, raw_upper FROM '
            . self::DATABASE
            . '.%s ORDER BY _part, _part_offset SETTINGS optimize_use_projections = 0';

        static::assertCount(10, $client->fetchAll(sprintf($rows, 'full')));
        static::assertSame($client->fetchAll(sprintf($rows, 'full')), $client->fetchAll(sprintf($rows, 'full_again')));
    }

    /**
     * @return Generator<string, list<mixed>>
     */
    public static function engines(): Generator
    {
        yield from TransportsContext::withCases([
            'Memory' => ['engine_memory', clickhouse_table_options('Memory')],
            'Log' => ['engine_log', clickhouse_table_options('Log')],
            'Null' => ['engine_null', clickhouse_table_options('Null')],
            'ReplacingMergeTree' => [
                'engine_replacing',
                clickhouse_table_options('ReplacingMergeTree(version)', ['id']),
            ],
        ]);
    }

    #[DataProvider('engines')]
    public function test_a_table_of_each_engine_reads_back_equal(
        string $transport,
        string $name,
        TableOptions $options,
    ): void {
        $client = $this->client($transport);
        $client->execute(
            clickhouse_table(
                $name,
                [clickhouse_column('id', 'UInt64'), clickhouse_column('version', 'UInt64')],
                $options,
                self::DATABASE,
            )->toSql(),
        );
        $read = $client->table(self::DATABASE . '.' . $name);
        $client->execute(clickhouse_table($name . '_again', $read->columns, $read->options, self::DATABASE)->toSql());
        $again = $client->table(self::DATABASE . '.' . $name . '_again');

        static::assertEquals($read, clickhouse_table($name, $again->columns, $again->options, self::DATABASE));
        static::assertSame($options->orderBy, $read->options->orderBy);
        static::assertSame([], $read->options->settings);

        foreach ([$name, $name . '_again'] as $table) {
            $client->insert(self::DATABASE . '.' . $table, ['id', 'version'], [[3, 1], [1, 1], [2, 1]]);
        }

        $rows = $client->fetchAll('SELECT id FROM ' . self::DATABASE . '.' . $name);

        static::assertCount($options->engine === 'Null' ? 0 : 3, $rows);
        static::assertSame($rows, $client->fetchAll('SELECT id FROM ' . self::DATABASE . '.' . $name . '_again'));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_views_and_functions_read_back_equal(string $transport): void
    {
        $client = $this->client($transport);
        $source = self::DATABASE . '.view_source';
        $view = clickhouse_view('view_plain', "SELECT id FROM {$source}");
        $materializedView = clickhouse_materialized_view('view_mv', 'view_target', "SELECT id FROM {$source}");
        $function = clickhouse_sql_function(self::FUNCTION, '(x, k) -> (x * k)');
        $database = clickhouse_database(
            self::DATABASE,
            [
                clickhouse_table('view_source', [clickhouse_column('id', 'UInt64')]),
                clickhouse_table('view_target', [clickhouse_column('id', 'UInt64')]),
            ],
            [$view],
            [$materializedView],
        );

        foreach ([...$database->tables, ...$database->views, ...$database->materializedViews, $function] as $object) {
            $client->execute($object->toSql());
        }

        $catalog = clickhouse_client_catalog_provider(
            $client,
            [self::DATABASE, 'flow_catalog_test_missing'],
            clickhouse_exclude_pattern('/^(?!view_|flow_catalog_test_)/'),
        )->get();
        $client->insert($source, ['id'], [[21]]);

        static::assertSame([self::DATABASE], $catalog->names());
        static::assertSame(['view_source', 'view_target'], $catalog->get(self::DATABASE)->tableNames());
        static::assertEquals($database->views, $catalog->get(self::DATABASE)->views);
        static::assertEquals($database->materializedViews, $catalog->get(self::DATABASE)->materializedViews);
        static::assertEquals([$function], $catalog->functions());
        static::assertEquals($function, new ClientCatalogProvider($client)->function(self::FUNCTION));
        static::assertTrue($database->table('view_source')->isEqual($client->table($source)));
        static::assertSame([], $catalog->unmanaged);
        static::assertSame(
            42,
            $client->fetchScalarInt('SELECT ' . self::FUNCTION . '(id, 2) FROM ' . self::DATABASE . '.view_target'),
        );
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_objects_that_the_catalog_cannot_describe_are_unmanaged(string $transport): void
    {
        $client = $this->client($transport);
        $source = self::DATABASE . '.unmanaged_source';
        $client->execute(
            clickhouse_table(
                'unmanaged_source',
                [clickhouse_column('id', 'UInt64')],
                database: self::DATABASE,
            )->toSql(),
        );
        $client->execute(
            'CREATE DICTIONARY '
            . self::DATABASE
            . ".unmanaged_dictionary (id UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'unmanaged_source' DB '"
            . self::DATABASE
            . "')) LIFETIME(0) LAYOUT(FLAT())",
        );
        $client->execute(
            'CREATE MATERIALIZED VIEW '
            . self::DATABASE
            . ".unmanaged_inner ENGINE = MergeTree ORDER BY id AS SELECT id FROM {$source}",
        );
        $client->execute(
            'CREATE MATERIALIZED VIEW '
            . self::DATABASE
            . ".unmanaged_refresh REFRESH EVERY 1 YEAR TO {$source} AS SELECT toUInt64(1) AS id",
        );
        $client->execute(
            'CREATE VIEW ' . self::DATABASE . ".unmanaged_comment AS SELECT id FROM {$source} COMMENT 'a view'",
        );

        $client->execute('CREATE VIEW ' . self::DATABASE . ".unmanaged_type (id String) AS SELECT id FROM {$source}");
        $client->execute(
            'CREATE MATERIALIZED VIEW '
            . self::DATABASE
            . ".unmanaged_mv_type TO {$source} (id UInt64) AS SELECT toUInt8(id) AS id FROM "
            . self::DATABASE
            . '.unmanaged_type',
        );
        $client->execute('CREATE TABLE ' . self::DATABASE . '.unmanaged_dropped (id UInt64) ENGINE = Memory');
        $client->execute(
            'CREATE VIEW '
            . self::DATABASE
            . '.unmanaged_broken AS SELECT id FROM '
            . self::DATABASE
            . '.unmanaged_dropped',
        );
        $client->execute('DROP TABLE ' . self::DATABASE . '.unmanaged_dropped SYNC');

        $catalog = clickhouse_client_catalog_provider(
            $client,
            [self::DATABASE],
            clickhouse_exclude_pattern('/^(?!unmanaged_|\.inner)/'),
        )->get();

        static::assertSame(['unmanaged_source'], $catalog->get(self::DATABASE)->tableNames());
        static::assertSame([], $catalog->get(self::DATABASE)->views);
        static::assertSame([], $catalog->get(self::DATABASE)->materializedViews);
        static::assertSame(
            [
                self::DATABASE . '.unmanaged_broken',
                self::DATABASE . '.unmanaged_comment',
                self::DATABASE . '.unmanaged_dictionary',
                self::DATABASE . '.unmanaged_inner',
                self::DATABASE . '.unmanaged_mv_type',
                self::DATABASE . '.unmanaged_refresh',
                self::DATABASE . '.unmanaged_type',
            ],
            $catalog->unmanaged,
        );
    }
}
