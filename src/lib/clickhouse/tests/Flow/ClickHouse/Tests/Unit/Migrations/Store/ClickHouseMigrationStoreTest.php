<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations\Store;

use DateTimeImmutable;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Store\ClickHouseMigrationStore;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use Flow\ClickHouse\Tests\Mother\ConfigurationMother;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function iterator_to_array;

final class ClickHouseMigrationStoreTest extends TestCase
{
    private const array COLUMNS = [
        'position',
        'version',
        'state',
        'direction',
        'executed_at',
        'execution_time_ms',
        'statements',
        'error',
    ];

    private const array FOUND = [['name' => 'found', 'type' => 'UInt8']];

    /**
     * @return iterable<string, array{ExecutedMigration, list<mixed>}>
     */
    public static function records(): iterable
    {
        $version = Version::fromString('20270104120000');
        $at = new DateTimeImmutable('2027-01-04 12:00:00.123456 UTC');

        yield 'started' => [
            ExecutedMigration::started(Direction::DOWN, $version, $at),
            [8, '20270104120000', 'started', 'down', $at, 0, 0, ''],
        ];
        yield 'executed' => [
            ExecutedMigration::executed($version, $at, 10, 2),
            [8, '20270104120000', 'executed', 'up', $at, 10, 2, ''],
        ];
        yield 'failed' => [
            ExecutedMigration::failed(Direction::UP, $version, $at, 11, 1, 'code 60'),
            [8, '20270104120000', 'failed', 'up', $at, 11, 1, 'code 60'],
        ];
        yield 'reverted' => [
            ExecutedMigration::reverted($version, $at, 12, 3),
            [8, '20270104120000', 'reverted', 'down', $at, 12, 3, ''],
        ];
    }

    public function test_executed_migrations(): void
    {
        $transport = new ScriptedTransport(clickhouse_connection_params('shop'))
            ->willStream(self::FOUND, [['found' => 1]])
            ->willStream([], [
                [
                    'version' => '1',
                    'state' => 'started',
                    'direction' => 'up',
                    'executed_at' => '2027-01-04T12:00:00.123456Z',
                    'execution_time_ms' => '0',
                    'statements' => 0,
                    'error' => '',
                ],
                [
                    'version' => '1',
                    'state' => 'executed',
                    'direction' => 'up',
                    'executed_at' => '2027-01-04T12:00:01.000000Z',
                    'execution_time_ms' => '877',
                    'statements' => 2,
                    'error' => '',
                ],
                [
                    'version' => '2',
                    'state' => 'reverted',
                    'direction' => 'down',
                    'executed_at' => '2027-01-04T12:00:02.000000Z',
                    'execution_time_ms' => '5',
                    'statements' => 1,
                    'error' => '',
                ],
                [
                    'version' => '3',
                    'state' => 'failed',
                    'direction' => 'down',
                    'executed_at' => '2027-01-04T12:00:03.000000Z',
                    'execution_time_ms' => '6',
                    'statements' => 1,
                    'error' => 'code 60',
                ],
                [
                    'version' => '4',
                    'state' => 'started',
                    'direction' => 'up',
                    'executed_at' => '2027-01-04T12:00:04.123456Z',
                    'execution_time_ms' => '0',
                    'statements' => 0,
                    'error' => '',
                ],
            ]);

        static::assertEquals(
            [
                ExecutedMigration::executed(
                    Version::fromString('1'),
                    new DateTimeImmutable('2027-01-04 12:00:01 UTC'),
                    877,
                    2,
                ),
                ExecutedMigration::failed(
                    Direction::DOWN,
                    Version::fromString('3'),
                    new DateTimeImmutable('2027-01-04 12:00:03 UTC'),
                    6,
                    1,
                    'code 60',
                ),
                ExecutedMigration::started(
                    Direction::UP,
                    Version::fromString('4'),
                    new DateTimeImmutable('2027-01-04 12:00:04.123456 UTC'),
                ),
            ],
            iterator_to_array(new ClickHouseMigrationStore(ConfigurationMother::on($transport))->executedMigrations()),
        );
        static::assertSame(
            'SELECT version, state, direction, executed_at, execution_time_ms, statements, error FROM `shop`.`flow_migrations` ORDER BY position',
            $transport->queries[1]['sql'],
        );
    }

    public function test_executed_migrations_without_the_table(): void
    {
        $transport = new ScriptedTransport(clickhouse_connection_params('shop'))->willStream(self::FOUND, []);

        static::assertTrue(
            new ClickHouseMigrationStore(ConfigurationMother::on($transport))->executedMigrations()->isEmpty(),
        );
        static::assertSame(['stream'], $transport->calls);
        static::assertSame(
            [[
                'sql' => 'SELECT 1 AS found FROM system.tables WHERE database = {database:String} AND name = {table:String}',
                'parameters' => ['database' => 'shop', 'table' => 'flow_migrations'],
            ]],
            $transport->queries,
        );
    }

    public function test_initialize(): void
    {
        $transport = new ScriptedTransport(clickhouse_connection_params('shop'))->willSummarize(
            new QuerySummary(null, 0, 0, 0, 0),
        );
        new ClickHouseMigrationStore(ConfigurationMother::on($transport))->initialize();

        static::assertSame(
            [[
                'sql' => "CREATE TABLE IF NOT EXISTS `shop`.`flow_migrations` (`position` UInt64, `version` String, `state` String, `direction` String, `executed_at` DateTime64(6, 'UTC'), `execution_time_ms` UInt64, `statements` UInt32, `error` String) ENGINE = MergeTree ORDER BY (position, version)",
                'parameters' => [],
            ]],
            $transport->queries,
        );
    }

    public function test_is_initialized(): void
    {
        $store = new ClickHouseMigrationStore(ConfigurationMother::on(
            new ScriptedTransport()
                ->willStream(self::FOUND, [['found' => 1]])
                ->willStream(self::FOUND, []),
        ));

        static::assertTrue($store->isInitialized());
        static::assertFalse($store->isInitialized());
    }

    public function test_names_with_a_backtick(): void
    {
        $transport = new ScriptedTransport()
            ->willSummarize(new QuerySummary(null, 0, 0, 0, 0))
            ->willStream(self::FOUND, []);
        $store = new ClickHouseMigrationStore(ConfigurationMother::on($transport, 'my`table', 'my`database'));
        $store->initialize();
        $store->isInitialized();

        static::assertStringStartsWith(
            'CREATE TABLE IF NOT EXISTS `my\`database`.`my\`table` (',
            $transport->queries[0]['sql'],
        );
        static::assertSame(['database' => 'my`database', 'table' => 'my`table'], $transport->queries[1]['parameters']);
    }

    /**
     * @param list<mixed> $row
     */
    #[DataProvider('records')]
    public function test_record(ExecutedMigration $migration, array $row): void
    {
        $transport = new ScriptedTransport(clickhouse_connection_params('shop'))
            ->willStream([['name' => 'max(position)', 'type' => 'UInt64']], [['max(position)' => '7']])
            ->willSummarize(new QuerySummary(null, 0, 0, 1, 0))
            ->willStream(self::FOUND, [['found' => 1]]);
        new ClickHouseMigrationStore(ConfigurationMother::on($transport))->record($migration);

        static::assertSame(['stream', 'insert', 'stream'], $transport->calls);
        static::assertSame(
            [
                ['sql' => 'SELECT max(position) FROM `shop`.`flow_migrations`', 'parameters' => []],
                [
                    'sql' => 'SELECT 1 AS found FROM `shop`.`flow_migrations` WHERE position = {position:UInt64} AND version = {version:String} AND state = {state:String}',
                    'parameters' => ['position' => 8, 'version' => '20270104120000', 'state' => $migration->state],
                ],
            ],
            $transport->queries,
        );
        static::assertSame(
            [['table' => 'shop.flow_migrations', 'columns' => self::COLUMNS, 'rows' => [$row]]],
            $transport->inserts,
        );
    }

    public function test_record_that_cannot_be_read_back(): void
    {
        $transport = new ScriptedTransport()
            ->willStream([['name' => 'max(position)', 'type' => 'UInt64']], [['max(position)' => '0']])
            ->willSummarize(new QuerySummary(null, 0, 0, 1, 0))
            ->willStream(self::FOUND, []);

        $this->expectExceptionObject(
            new MigrationException(
                'Migration "20270104120000" is done, but its row cannot be read back. The read probably reached another replica. Set select_sequential_consistency in the connection settings.',
            ),
        );

        new ClickHouseMigrationStore(ConfigurationMother::on($transport))->record(ExecutedMigration::executed(
            Version::fromString('20270104120000'),
            new DateTimeImmutable(),
            1,
            1,
        ));
    }

    public function test_start_that_cannot_be_read_back(): void
    {
        $transport = new ScriptedTransport()
            ->willStream([['name' => 'max(position)', 'type' => 'UInt64']], [['max(position)' => '0']])
            ->willSummarize(new QuerySummary(null, 0, 0, 1, 0))
            ->willStream(self::FOUND, []);

        $this->expectExceptionObject(
            new MigrationException(
                'The row of migration "20270104120000" cannot be read back. The read probably reached another replica. Set select_sequential_consistency in the connection settings.',
            ),
        );

        new ClickHouseMigrationStore(ConfigurationMother::on($transport))->record(ExecutedMigration::started(
            Direction::UP,
            Version::fromString('20270104120000'),
            new DateTimeImmutable(),
        ));
    }

    public function test_reset(): void
    {
        $transport = new ScriptedTransport(clickhouse_connection_params('shop'))->willSummarize(
            new QuerySummary(null, 0, 0, 0, 0),
        );
        new ClickHouseMigrationStore(ConfigurationMother::on($transport))->reset();

        static::assertSame(
            [['sql' => 'TRUNCATE TABLE `shop`.`flow_migrations`', 'parameters' => []]],
            $transport->queries,
        );
    }

    public function test_state_that_is_not_known(): void
    {
        $transport = new ScriptedTransport()
            ->willStream(self::FOUND, [['found' => 1]])
            ->willStream([], [[
                'version' => '1',
                'state' => 'paused',
                'direction' => 'up',
                'executed_at' => '2027-01-04T12:00:00.000000Z',
                'execution_time_ms' => '0',
                'statements' => 0,
                'error' => '',
            ]]);

        $this->expectExceptionObject(
            new MigrationException(
                'Migration "1" has the state "paused", which Flow does not know. Known states: started, executed, failed, reverted.',
            ),
        );

        new ClickHouseMigrationStore(ConfigurationMother::on($transport))->executedMigrations();
    }
}
