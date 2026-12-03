<?php

declare(strict_types=1);

namespace Flow\Doctrine\Bulk\Tests\Integration;

use Doctrine\DBAL\Schema\Column;
use Doctrine\DBAL\Schema\PrimaryKeyConstraint;
use Doctrine\DBAL\Schema\Table;
use Doctrine\DBAL\Types\Types;
use Flow\Doctrine\Bulk\Bulk;
use Flow\Doctrine\Bulk\BulkData;
use Flow\Doctrine\Bulk\Tests\Mother\WideTableMother;
use Flow\Doctrine\Bulk\Tests\SqliteIntegrationTestCase;

use function array_slice;

final class SqliteBulkDeleteTest extends SqliteIntegrationTestCase
{
    public function test_delete_nonexistent_rows(): void
    {
        $this->databaseContext->createTable(
            new Table($table = 'flow_doctrine_bulk_test', [
                new Column('id', Types::INTEGER, ['notnull' => true]),
                new Column('name', Types::STRING, ['notnull' => true, 'length' => 255]),
            ])
                ->edit()
                ->addPrimaryKeyConstraint(PrimaryKeyConstraint::editor()->setUnquotedColumnNames('id')->create())
                ->create(),
        );

        $this->databaseContext->connection()->executeStatement("INSERT INTO {$table} (id, name) VALUES
            (1, 'Name One'),
            (2, 'Name Two'),
            (3, 'Name Three')");

        static::assertEquals(3, $this->databaseContext->tableCount($table));

        Bulk::create()->delete($this->databaseContext->connection(), $table, new BulkData([
            ['id' => 4],
            ['id' => 5],
            ['id' => 6],
        ]));

        static::assertEquals(3, $this->databaseContext->tableCount($table));
        static::assertEquals(1, $this->executedQueriesCount());

        $remainingRows = $this->databaseContext->selectAll($table);
        static::assertCount(3, $remainingRows);
        static::assertEquals(
            [
                ['id' => 1, 'name' => 'Name One'],
                ['id' => 2, 'name' => 'Name Two'],
                ['id' => 3, 'name' => 'Name Three'],
            ],
            $remainingRows,
        );
    }

    public function test_delete_of_more_rows_than_the_bind_cap_succeeds(): void
    {
        $this->databaseContext->createTable(WideTableMother::table($table = 'flow_doctrine_bulk_wide_test', 40));
        Bulk::create()->insert(
            $this->databaseContext->connection(),
            $table,
            new BulkData(WideTableMother::rows(40, 1100)),
        );

        // 1000 rows x 40 columns = 40 000 parameters, past SQLite's 32 766
        Bulk::create()->delete(
            $this->databaseContext->connection(),
            $table,
            new BulkData(WideTableMother::rows(40, 1000)),
        );

        static::assertEquals(
            array_slice(WideTableMother::rows(40, 1100), 1000),
            $this->databaseContext->selectAll($table, 'c1'),
        );
    }

    public function test_delete_rows_with_composite_key_condition(): void
    {
        $this->databaseContext->createTable(
            new Table($table = 'flow_doctrine_bulk_test', [
                new Column('id', Types::INTEGER, ['notnull' => true]),
                new Column('group_name', Types::STRING, ['notnull' => true, 'length' => 1]),
                new Column('value', Types::STRING, ['notnull' => true, 'length' => 255]),
            ])
                ->edit()
                ->addPrimaryKeyConstraint(
                    PrimaryKeyConstraint::editor()->setUnquotedColumnNames('id', 'group_name')->create(),
                )
                ->create(),
        );

        $this->databaseContext->connection()->executeStatement("INSERT INTO {$table} (id, group_name, value) VALUES
            (1, 'A', 'Value One A'),
            (1, 'B', 'Value One B'),
            (2, 'A', 'Value Two A'),
            (2, 'B', 'Value Two B'),
            (3, 'A', 'Value Three A'),
            (3, 'B', 'Value Three B')");

        static::assertEquals(6, $this->databaseContext->tableCount($table));

        Bulk::create()->delete($this->databaseContext->connection(), $table, new BulkData([
            ['id' => 1, 'group_name' => 'A'],
            ['id' => 2, 'group_name' => 'B'],
            ['id' => 3, 'group_name' => 'A'],
        ]));

        static::assertEquals(3, $this->databaseContext->tableCount($table));
        static::assertEquals(1, $this->executedQueriesCount());

        $remainingRows = $this->databaseContext->selectAll($table);
        static::assertCount(3, $remainingRows);
        static::assertEquals(
            [
                ['id' => 1, 'group_name' => 'B', 'value' => 'Value One B'],
                ['id' => 2, 'group_name' => 'A', 'value' => 'Value Two A'],
                ['id' => 3, 'group_name' => 'B', 'value' => 'Value Three B'],
            ],
            $remainingRows,
        );
    }

    public function test_delete_rows_with_single_column_condition(): void
    {
        $this->databaseContext->createTable(
            new Table($table = 'flow_doctrine_bulk_test', [
                new Column('id', Types::INTEGER, ['notnull' => true]),
                new Column('name', Types::STRING, ['notnull' => true, 'length' => 255]),
                new Column('description', Types::STRING, ['notnull' => true, 'length' => 255]),
            ])
                ->edit()
                ->addPrimaryKeyConstraint(PrimaryKeyConstraint::editor()->setUnquotedColumnNames('id')->create())
                ->create(),
        );

        $this->databaseContext->connection()->executeStatement("INSERT INTO {$table} (id, name, description) VALUES
            (1, 'Name One', 'Description One'),
            (2, 'Name Two', 'Description Two'),
            (3, 'Name Three', 'Description Three'),
            (4, 'Name Four', 'Description Four'),
            (5, 'Name Five', 'Description Five')");

        static::assertEquals(5, $this->databaseContext->tableCount($table));

        Bulk::create()->delete($this->databaseContext->connection(), $table, new BulkData([
            ['id' => 1],
            ['id' => 3],
            ['id' => 5],
        ]));

        static::assertEquals(2, $this->databaseContext->tableCount($table));
        static::assertEquals(1, $this->executedQueriesCount());

        $remainingRows = $this->databaseContext->selectAll($table);
        static::assertCount(2, $remainingRows);
        static::assertEquals(
            [
                ['id' => 2, 'name' => 'Name Two', 'description' => 'Description Two'],
                ['id' => 4, 'name' => 'Name Four', 'description' => 'Description Four'],
            ],
            $remainingRows,
        );
    }
}
