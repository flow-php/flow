<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations\Generator;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Migrations\Generator\DiffMigrationGenerator;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Tests\Context\ServerTextsContext;
use Flow\ClickHouse\Tests\Double\SpyMigrationGenerator;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_catalog_comparator;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_manual_catalog_provider;
use function Flow\ClickHouse\DSL\clickhouse_materialized_view;
use function Flow\ClickHouse\DSL\clickhouse_sql_function;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_view;

final class DiffMigrationGeneratorTest extends TestCase
{
    private const string CREATE = 'CREATE TABLE `shop`.`orders` (`id` UInt64) ENGINE = MergeTree ORDER BY tuple()';

    protected ServerTextsContext $context;

    protected SpyMigrationGenerator $files;

    protected function setUp(): void
    {
        $this->context = new ServerTextsContext();
        $this->files = new SpyMigrationGenerator(Version::fromString('20270104120000'));
    }

    /**
     * @param list<Table> $source
     * @param list<Table> $target
     */
    public function generator(
        array $source,
        array $target,
        bool $generateRollback = true,
        bool $dropIfExists = false,
    ): DiffMigrationGenerator {
        return new DiffMigrationGenerator(
            clickhouse_manual_catalog_provider(clickhouse_catalog([clickhouse_database('shop', $source)])),
            clickhouse_manual_catalog_provider(clickhouse_catalog([clickhouse_database('shop', $target)])),
            clickhouse_catalog_comparator($this->context->client()),
            $this->files,
            $generateRollback,
            $dropIfExists,
        );
    }

    public function orders(string $type = 'UInt64'): Table
    {
        return clickhouse_table('orders', [clickhouse_column('id', $type)]);
    }

    public function test_a_change_and_its_way_back(): void
    {
        $this->context->transport->willStream([], []);

        static::assertSame(
            '20270104120000',
            (string) $this->generator([], [$this->orders()])->generate('add_orders')->version,
        );
        static::assertSame(
            [['name' => 'add_orders', 'up' => [self::CREATE], 'down' => ['DROP TABLE `shop`.`orders`']]],
            $this->files->schemaMigrations,
        );
    }

    public function test_the_way_back_drops_the_functions_that_the_way_up_creates(): void
    {
        $this->context->transport->willStream([], []);
        new DiffMigrationGenerator(
            clickhouse_manual_catalog_provider(clickhouse_catalog([clickhouse_database('shop')], [
                clickhouse_sql_function('present', 'x -> x'),
            ])),
            clickhouse_manual_catalog_provider(clickhouse_catalog([clickhouse_database('shop', [$this->orders()])], [
                clickhouse_sql_function('present', 'x -> x'),
                clickhouse_sql_function('added', 'x -> x'),
            ])),
            clickhouse_catalog_comparator($this->context->client()),
            $this->files,
        )->generate();

        static::assertSame(
            [[
                'name' => null,
                'up' => ['CREATE FUNCTION `added` AS x -> x', self::CREATE],
                'down' => ['DROP TABLE `shop`.`orders`', 'DROP FUNCTION IF EXISTS `added`'],
            ]],
            $this->files->schemaMigrations,
        );
    }

    public function test_from_an_empty_schema_the_way_back_drops_each_function(): void
    {
        new DiffMigrationGenerator(
            clickhouse_manual_catalog_provider(clickhouse_catalog([], [clickhouse_sql_function('f', 'x -> x')])),
            clickhouse_manual_catalog_provider(clickhouse_catalog([], [clickhouse_sql_function('f', 'x -> x + 1')])),
            clickhouse_catalog_comparator($this->context->client()),
            $this->files,
        )->generate(fromEmptySchema: true);

        static::assertSame(
            [[
                'name' => null,
                'up' => ['CREATE FUNCTION `f` AS x -> x + 1'],
                'down' => ['DROP FUNCTION IF EXISTS `f`'],
            ]],
            $this->files->schemaMigrations,
        );
    }

    public function test_the_way_back_leaves_a_function_that_only_the_server_has(): void
    {
        $this->context
            ->willWriteFunction('x -> x')
            ->willWriteFunction('x -> (x + 1)')
            ->willWriteFunction('x -> (x + 1)')
            ->willWriteFunction('x -> x');
        new DiffMigrationGenerator(
            clickhouse_manual_catalog_provider(clickhouse_catalog([], [
                clickhouse_sql_function('changed', 'x -> x'),
                clickhouse_sql_function('only_on_the_server', 'x -> x'),
            ])),
            clickhouse_manual_catalog_provider(clickhouse_catalog([], [
                clickhouse_sql_function('changed', 'x -> x + 1'),
            ])),
            clickhouse_catalog_comparator($this->context->client()),
            $this->files,
        )->generate();

        static::assertSame(
            [[
                'name' => null,
                'up' => ['CREATE OR REPLACE FUNCTION `changed` AS x -> x + 1'],
                'down' => ['CREATE OR REPLACE FUNCTION `changed` AS x -> x'],
            ]],
            $this->files->schemaMigrations,
        );
    }

    public function test_no_way_back_by_configuration(): void
    {
        $this->generator([], [$this->orders()], generateRollback: false)->generate();

        static::assertSame([['name' => null, 'up' => [self::CREATE], 'down' => null]], $this->files->schemaMigrations);
    }

    public function test_no_changes(): void
    {
        try {
            $this->generator([$this->orders()], [$this->orders()])->generate('nothing');
            static::fail('A migration without changes was generated.');
        } catch (MigrationException $e) {
            static::assertSame('No changes detected between source and target catalog.', $e->getMessage());
        }

        static::assertSame([], $this->files->schemaMigrations);
    }

    public function test_no_changes_are_allowed(): void
    {
        $this->generator([$this->orders()], [$this->orders()])->generate('nothing', allowEmpty: true);

        static::assertSame([['name' => 'nothing', 'up' => [], 'down' => []]], $this->files->schemaMigrations);
    }

    public function test_from_an_empty_schema(): void
    {
        $this->generator([$this->orders()], [$this->orders()], generateRollback: false)->generate(
            'initial',
            fromEmptySchema: true,
        );

        static::assertSame(
            [[
                'name' => 'initial',
                'up' => ['CREATE DATABASE IF NOT EXISTS `shop`', self::CREATE],
                'down' => null,
            ]],
            $this->files->schemaMigrations,
        );
    }

    #[TestWith([false, 'DROP TABLE `shop`.`orders`'])]
    #[TestWith([true, 'DROP TABLE IF EXISTS `shop`.`orders`'])]
    public function test_from_an_empty_schema_the_way_back_drops_the_tables_and_not_the_database(
        bool $dropIfExists,
        string $drop,
    ): void {
        $this->generator([
            $this->orders(),
            clickhouse_table('extra', [clickhouse_column('id', 'UInt64')]),
        ], [$this->orders()])->generate(fromEmptySchema: true, dropIfExists: $dropIfExists);

        static::assertSame(
            [[
                'name' => null,
                'up' => ['CREATE DATABASE IF NOT EXISTS `shop`', self::CREATE],
                'down' => [$drop],
            ]],
            $this->files->schemaMigrations,
        );
        static::assertSame([], $this->context->transport->queries);
    }

    public function test_from_an_empty_schema_the_way_back_drops_every_object_that_the_way_up_creates(): void
    {
        new DiffMigrationGenerator(
            clickhouse_manual_catalog_provider(clickhouse_catalog([])),
            clickhouse_manual_catalog_provider(clickhouse_catalog([
                clickhouse_database(
                    'shop',
                    [$this->orders()],
                    [clickhouse_view('ids', 'SELECT id FROM shop.orders')],
                    [clickhouse_materialized_view('copy', 'stats.copies', 'SELECT id FROM shop.orders')],
                ),
                clickhouse_database('stats', [clickhouse_table('copies', [clickhouse_column('id', 'UInt64')])]),
            ], [clickhouse_sql_function('f', 'x -> x')])),
            clickhouse_catalog_comparator($this->context->client()),
            $this->files,
        )->generate(fromEmptySchema: true);

        static::assertSame(
            [[
                'name' => null,
                'up' => [
                    'CREATE DATABASE IF NOT EXISTS `shop`',
                    'CREATE DATABASE IF NOT EXISTS `stats`',
                    'CREATE FUNCTION `f` AS x -> x',
                    self::CREATE,
                    'CREATE TABLE `stats`.`copies` (`id` UInt64) ENGINE = MergeTree ORDER BY tuple()',
                    'CREATE VIEW `shop`.`ids` AS SELECT id FROM shop.orders',
                    'CREATE MATERIALIZED VIEW `shop`.`copy` TO `stats`.`copies` AS SELECT id FROM shop.orders',
                ],
                'down' => [
                    'DROP VIEW `shop`.`copy`',
                    'DROP VIEW `shop`.`ids`',
                    'DROP TABLE `shop`.`orders`',
                    'DROP TABLE `stats`.`copies`',
                    'DROP FUNCTION IF EXISTS `f`',
                ],
            ]],
            $this->files->schemaMigrations,
        );
        static::assertSame([], $this->context->transport->queries);
    }

    public function test_from_an_empty_schema_to_a_database_without_objects(): void
    {
        $this->generator([], [])->generate(fromEmptySchema: true);

        static::assertSame(
            [['name' => null, 'up' => ['CREATE DATABASE IF NOT EXISTS `shop`'], 'down' => []]],
            $this->files->schemaMigrations,
        );
    }

    public function test_from_an_empty_schema_to_an_empty_catalog(): void
    {
        $this->expectExceptionObject(MigrationException::noChangesDetected());

        new DiffMigrationGenerator(
            clickhouse_manual_catalog_provider(clickhouse_catalog([])),
            clickhouse_manual_catalog_provider(clickhouse_catalog([])),
            clickhouse_catalog_comparator($this->context->client()),
            $this->files,
        )->generate(fromEmptySchema: true);
    }

    public function test_a_database_that_the_server_does_not_have(): void
    {
        $this->context->transport->willStream([], [['name' => 'orders']])->willStream([], []);
        new DiffMigrationGenerator(
            clickhouse_manual_catalog_provider(clickhouse_catalog([])),
            clickhouse_manual_catalog_provider(clickhouse_catalog([clickhouse_database('shop', [$this->orders()])])),
            clickhouse_catalog_comparator($this->context->client()),
            $this->files,
        )->generate();

        static::assertSame(
            [[
                'name' => null,
                'up' => ['CREATE DATABASE `shop`', self::CREATE],
                'down' => ['DROP DATABASE `shop`'],
            ]],
            $this->files->schemaMigrations,
        );
    }

    #[TestWith([false, null, 'DROP TABLE `shop`.`orders`'])]
    #[TestWith([true, null, 'DROP TABLE IF EXISTS `shop`.`orders`'])]
    #[TestWith([true, false, 'DROP TABLE `shop`.`orders`'])]
    #[TestWith([false, true, 'DROP TABLE IF EXISTS `shop`.`orders`'])]
    public function test_drop_if_exists(bool $default, ?bool $dropIfExists, string $drop): void
    {
        $this->context->transport->willStream([], []);
        $this->generator([$this->orders()], [], dropIfExists: $default)->generate(
            'drop_orders',
            dropIfExists: $dropIfExists,
        );

        static::assertSame(
            [['name' => 'drop_orders', 'up' => [$drop], 'down' => [self::CREATE]]],
            $this->files->schemaMigrations,
        );
    }

    #[TestWith([true, null])]
    #[TestWith([false, true])]
    public function test_drop_if_exists_on_the_way_back(bool $default, ?bool $dropIfExists): void
    {
        $this->context->transport->willStream([], []);
        $this->generator([], [$this->orders()], dropIfExists: $default)->generate(dropIfExists: $dropIfExists);

        static::assertSame(['DROP TABLE IF EXISTS `shop`.`orders`'], $this->files->schemaMigrations[0]['down'] ?? null);
    }

    public function test_a_way_back_that_is_refused_gives_none(): void
    {
        $this->context
            ->willWriteTable($this->orders('Int32'))
            ->willWriteTable($this->orders('Int64'))
            ->willWriteTable($this->orders('Int64'))
            ->willWriteTable($this->orders('Int32'));
        $this->generator([$this->orders('Int32')], [$this->orders('Int64')])->generate('wider');

        static::assertCount(1, $this->files->schemaMigrations);
        static::assertNull($this->files->schemaMigrations[0]['down']);
        static::assertContains(
            'ALTER TABLE `shop`.`orders` MODIFY COLUMN `id` Int64 SETTINGS mutations_sync = 2',
            $this->files->schemaMigrations[0]['up'],
        );
    }

    public function test_a_change_that_is_refused_writes_nothing(): void
    {
        $this->context->willWriteTable($this->orders('Int64'))->willWriteTable($this->orders('Int32'));

        try {
            $this->generator([$this->orders('Int64')], [$this->orders('Int32')])->generate('narrower');
            static::fail('A refused change was generated.');
        } catch (SchemaException $e) {
            static::assertStringContainsString('cannot change from Int64 to Int32', $e->getMessage());
        }

        static::assertSame([], $this->files->schemaMigrations);
    }

    public function test_a_server_error_of_the_way_back_comes_out(): void
    {
        $this->context
            ->willWriteTable($this->orders('Int32'))
            ->willWriteTable($this->orders('Int64'))
            ->willRefuse(241, 'Memory limit exceeded.');

        try {
            $this->generator([$this->orders('Int32')], [$this->orders('Int64')])->generate('wider');
            static::fail('The error of the server was hidden.');
        } catch (QueryException $e) {
            static::assertSame(241, $e->getCode());
        }

        static::assertSame([], $this->files->schemaMigrations);
    }
}
