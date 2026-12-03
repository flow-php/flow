<?php

declare(strict_types=1);

namespace Flow\Doctrine\Bulk\Tests\Integration;

use DateTime;
use Doctrine\DBAL\Exception;
use Doctrine\DBAL\Schema\Column;
use Doctrine\DBAL\Schema\PrimaryKeyConstraint;
use Doctrine\DBAL\Schema\Table;
use Doctrine\DBAL\Types\Types;
use Flow\Doctrine\Bulk\Bulk;
use Flow\Doctrine\Bulk\BulkData;
use Flow\Doctrine\Bulk\Dialect\SqliteInsertOptions;
use Flow\Doctrine\Bulk\Exception\RuntimeException;
use Flow\Doctrine\Bulk\Tests\Mother\WideTableMother;
use Flow\Doctrine\Bulk\Tests\SqliteIntegrationTestCase;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\DSL\generate_random_string;

final class SqliteBulkInsertTest extends SqliteIntegrationTestCase
{
    public function test_inserts_into_a_table_with_a_mixed_case_unquoted_name(): void
    {
        $this->databaseContext->createTable(new Table('FlowBulkMixedCase', [
            new Column('id', Types::INTEGER, ['notnull' => true]),
            new Column('name', Types::STRING, ['notnull' => true, 'length' => 255]),
        ]));

        Bulk::create()->insert($this->databaseContext->connection(), 'FlowBulkMixedCase', new BulkData([[
            'id' => 1,
            'name' => 'a',
        ]]));

        static::assertSame([['id' => 1, 'name' => 'a']], $this->databaseContext->selectAll('FlowBulkMixedCase'));
    }

    #[TestWith(['flow_bulk_orders', 'flow_bulk_orders', '"flow_bulk_orders"'])]
    #[TestWith(['"FlowBulkOrders"', 'FlowBulkOrders', '"FlowBulkOrders"'])]
    #[TestWith(['"FlowBulkOrders"', '"FlowBulkOrders"', '"FlowBulkOrders"'])]
    #[TestWith(['"order"', 'order', '"order"'])]
    #[TestWith(['"user"', 'user', '"user"'])]
    public function test_inserts_into_the_table_with_the_exact_name(string $created, string $table, string $sql): void
    {
        $this->databaseContext->createTable(new Table($created, [
            new Column('id', Types::INTEGER, ['notnull' => true]),
        ]));

        Bulk::create()->insert($this->databaseContext->connection(), $table, new BulkData([['id' => 1]]));

        static::assertSame([['id' => 1]], $this->databaseContext->selectAll($sql));
    }

    public function test_insert_with_a_schema_qualified_table_name_is_refused(): void
    {
        $this->databaseContext->createTable(new Table('flow_bulk_orders', [
            new Column('id', Types::INTEGER, ['notnull' => true]),
        ]));

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Table "main.flow_bulk_orders" has the schema qualifier "main", but this database platform does not support schemas.',
        );

        Bulk::create()->insert($this->databaseContext->connection(), 'main.flow_bulk_orders', new BulkData([[
            'id' => 1,
        ]]));
    }

    public function test_inserts_multiple_rows_at_once(): void
    {
        $this->databaseContext->createTable(
            new Table($table = 'flow_doctrine_bulk_test', [
                new Column('id', Types::STRING, ['notnull' => true, 'length' => 255]),
                new Column('age', Types::INTEGER, ['notnull' => true]),
                new Column('name', Types::STRING, ['notnull' => true, 'length' => 255]),
                new Column('description', Types::STRING, ['notnull' => false]),
                new Column('active', Types::BOOLEAN, ['notnull' => true]),
                new Column('updated_at', 'datetime', ['notnull' => true]),
            ])
                ->edit()
                ->addPrimaryKeyConstraint(PrimaryKeyConstraint::editor()->setUnquotedColumnNames('id')->create())
                ->create(),
        );

        Bulk::create()->insert($this->databaseContext->connection(), $table, new BulkData([
            [
                'id' => $id1 = generate_random_string(10),
                'age' => 20,
                'name' => 'Name One',
                'description' => 'Description One',
                'active' => false,
                'updated_at' => $date1 = new DateTime(),
            ],
            [
                'id' => $id2 = generate_random_string(10),
                'age' => 30,
                'name' => 'Name Two',
                'description' => null,
                'active' => true,
                'updated_at' => $date2 = new DateTime(),
            ],
            [
                'id' => $id3 = generate_random_string(10),
                'age' => 40,
                'name' => 'Name Three',
                'description' => 'Description Three',
                'active' => false,
                'updated_at' => $date3 = new DateTime(),
            ],
        ]));

        static::assertEquals(3, $this->databaseContext->tableCount($table));
        static::assertEquals(1, $this->executedQueriesCount());

        static::assertEquals(
            [
                [
                    'id' => $id1,
                    'age' => 20,
                    'name' => 'Name One',
                    'description' => 'Description One',
                    'active' => 0,
                    'updated_at' => $date1->format('Y-m-d H:i:s'),
                ],
                [
                    'id' => $id2,
                    'age' => 30,
                    'name' => 'Name Two',
                    'description' => null,
                    'active' => 1,
                    'updated_at' => $date2->format('Y-m-d H:i:s'),
                ],
                [
                    'id' => $id3,
                    'age' => 40,
                    'name' => 'Name Three',
                    'description' => 'Description Three',
                    'active' => 0,
                    'updated_at' => $date3->format('Y-m-d H:i:s'),
                ],
            ],
            $this->databaseContext
                ->connection()
                ->executeQuery("SELECT * FROM {$table} ORDER BY age ASC")
                ->fetchAllAssociative(),
        );
    }

    public function test_inserts_new_rows_and_skip_already_existed(): void
    {
        $this->databaseContext->createTable(
            new Table($table = 'flow_doctrine_bulk_test', [
                new Column('id', Types::INTEGER, ['notnull' => true]),
                new Column('name', Types::STRING, ['notnull' => true, 'length' => 255]),
                new Column('description', Types::STRING, ['notnull' => true, 'length' => 255]),
                new Column('active', Types::BOOLEAN, ['notnull' => true]),
            ])
                ->edit()
                ->addPrimaryKeyConstraint(PrimaryKeyConstraint::editor()->setUnquotedColumnNames('id')->create())
                ->create(),
        );

        Bulk::create()->insert($this->databaseContext->connection(), $table, new BulkData([
            ['id' => 1, 'name' => 'Name One', 'description' => 'Description One', 'active' => true],
            ['id' => 2, 'name' => 'Name Two', 'description' => 'Description Two', 'active' => true],
            ['id' => 3, 'name' => 'Name Three', 'description' => 'Description Three', 'active' => true],
        ]));

        Bulk::create()->insert(
            $this->databaseContext->connection(),
            $table,
            new BulkData([
                ['id' => 2, 'name' => 'New Name Two', 'description' => 'New Description Two', 'active' => false],
                ['id' => 3, 'name' => 'New Name Three', 'description' => 'New Description Three', 'active' => false],
                ['id' => 4, 'name' => 'New Name Four', 'description' => 'New Description Four', 'active' => false],
            ]),
            SqliteInsertOptions::fromArray([
                'skip_conflicts' => true,
            ]),
        );

        static::assertEquals(4, $this->databaseContext->tableCount($table));
        static::assertEquals(2, $this->executedQueriesCount());
        static::assertEquals(
            [
                ['id' => 1, 'name' => 'Name One', 'description' => 'Description One', 'active' => true],
                ['id' => 2, 'name' => 'Name Two', 'description' => 'Description Two', 'active' => true],
                ['id' => 3, 'name' => 'Name Three', 'description' => 'Description Three', 'active' => true],
                ['id' => 4, 'name' => 'New Name Four', 'description' => 'New Description Four', 'active' => false],
            ],
            $this->databaseContext->selectAll($table),
        );
    }

    public function test_inserts_new_rows_or_updates_already_existed_based_on_columns(): void
    {
        $this->databaseContext->createTable(
            new Table($table = 'flow_doctrine_bulk_test', [
                new Column('id', Types::INTEGER, ['notnull' => true]),
                new Column('name', Types::STRING, ['notnull' => true, 'length' => 255]),
                new Column('description', Types::STRING, ['notnull' => true, 'length' => 255]),
                new Column('active', Types::BOOLEAN, ['notnull' => true]),
            ])
                ->edit()
                ->addPrimaryKeyConstraint(PrimaryKeyConstraint::editor()->setUnquotedColumnNames('id')->create())
                ->create(),
        );
        Bulk::create()->insert($this->databaseContext->connection(), $table, new BulkData([
            ['id' => 1, 'name' => 'Name One', 'description' => 'Description One', 'active' => true],
            ['id' => 2, 'name' => 'Name Two', 'description' => 'Description Two', 'active' => false],
            ['id' => 3, 'name' => 'Name Three', 'description' => 'Description Three', 'active' => true],
        ]));

        Bulk::create()->insert(
            $this->databaseContext->connection(),
            $table,
            new BulkData([
                ['id' => 2, 'name' => 'New Name Two', 'description' => 'New Description Two', 'active' => true],
                ['id' => 3, 'name' => 'New Name Three', 'description' => 'New Description Three', 'active' => false],
                ['id' => 4, 'name' => 'New Name Four', 'description' => 'New Description Three', 'active' => true],
            ]),
            SqliteInsertOptions::fromArray([
                'conflict_columns' => ['id'],
            ]),
        );

        static::assertEquals(4, $this->databaseContext->tableCount($table));
        static::assertEquals(2, $this->executedQueriesCount());
        static::assertEquals(
            [
                ['id' => 1, 'name' => 'Name One', 'description' => 'Description One', 'active' => true],
                ['id' => 2, 'name' => 'New Name Two', 'description' => 'New Description Two', 'active' => true],
                ['id' => 3, 'name' => 'New Name Three', 'description' => 'New Description Three', 'active' => false],
                ['id' => 4, 'name' => 'New Name Four', 'description' => 'New Description Three', 'active' => true],
            ],
            $this->databaseContext->selectAll($table),
        );
    }

    public function test_inserts_new_rows_or_updates_already_existed_based_on_columns_with_update_only_specific_columns(): void
    {
        $this->databaseContext->createTable(
            new Table($table = 'flow_doctrine_bulk_test', [
                new Column('id', Types::INTEGER, ['notnull' => true]),
                new Column('name', Types::STRING, ['notnull' => true, 'length' => 255]),
                new Column('description', Types::STRING, ['notnull' => true, 'length' => 255]),
                new Column('active', Types::BOOLEAN, ['notnull' => true]),
            ])
                ->edit()
                ->addPrimaryKeyConstraint(PrimaryKeyConstraint::editor()->setUnquotedColumnNames('id')->create())
                ->create(),
        );
        Bulk::create()->insert($this->databaseContext->connection(), $table, new BulkData([
            ['id' => 1, 'name' => 'Name One', 'description' => 'Description One', 'active' => true],
            ['id' => 2, 'name' => 'Name Two', 'description' => 'Description Two', 'active' => false],
            ['id' => 3, 'name' => 'Name Three', 'description' => 'Description Three', 'active' => true],
        ]));

        Bulk::create()->insert(
            $this->databaseContext->connection(),
            $table,
            new BulkData([
                ['id' => 2, 'name' => 'New Name Two', 'description' => 'DESCRIPTION', 'active' => true],
            ]),
            SqliteInsertOptions::fromArray([
                'conflict_columns' => ['id'],
                'update_columns' => ['description'],
            ]),
        );

        static::assertEquals(3, $this->databaseContext->tableCount($table));
        static::assertEquals(2, $this->executedQueriesCount());
        static::assertEquals(
            [
                ['id' => 1, 'name' => 'Name One', 'description' => 'Description One', 'active' => true],
                ['id' => 2, 'name' => 'Name Two', 'description' => 'DESCRIPTION', 'active' => false],
                ['id' => 3, 'name' => 'Name Three', 'description' => 'Description Three', 'active' => true],
            ],
            $this->databaseContext->selectAll($table),
        );
    }

    public function test_inserts_new_rows_or_updates_already_existed_based_on_columns_with_update_only_specific_columns_and_preserve_existing_values(): void
    {
        $this->databaseContext->createTable(
            new Table($table = 'flow_doctrine_bulk_test', [
                new Column('id', Types::INTEGER, ['notnull' => true]),
                new Column('name', Types::STRING, ['notnull' => false, 'length' => 255]),
                new Column('description', Types::STRING, ['notnull' => false, 'length' => 255]),
                new Column('active', Types::BOOLEAN, ['notnull' => true]),
            ])
                ->edit()
                ->addPrimaryKeyConstraint(PrimaryKeyConstraint::editor()->setUnquotedColumnNames('id')->create())
                ->create(),
        );
        Bulk::create()->insert($this->databaseContext->connection(), $table, new BulkData([
            ['id' => 1, 'name' => 'Name One', 'description' => 'Description One', 'active' => true],
            ['id' => 2, 'name' => 'Name Two', 'description' => 'Description Two', 'active' => false],
            ['id' => 3, 'name' => 'Name Three', 'description' => 'Description Three', 'active' => true],
        ]));

        Bulk::create()->insert(
            $this->databaseContext->connection(),
            $table,
            new BulkData([
                ['id' => 2, 'name' => 'New Name Two', 'description' => null, 'active' => true],
                ['id' => 3, 'name' => null, 'description' => 'DESCRIPTION', 'active' => true],
            ]),
            SqliteInsertOptions::fromArray([
                'conflict_columns' => ['id'],
                'update_columns' => ['name', 'description'],
                'preserve_existing_values' => true,
            ]),
        );

        static::assertEquals(3, $this->databaseContext->tableCount($table));
        static::assertEquals(2, $this->executedQueriesCount());
        static::assertEquals(
            [
                ['id' => 1, 'name' => 'Name One', 'description' => 'Description One', 'active' => true],
                ['id' => 2, 'name' => 'New Name Two', 'description' => 'Description Two', 'active' => false],
                ['id' => 3, 'name' => 'Name Three', 'description' => 'DESCRIPTION', 'active' => true],
            ],
            $this->databaseContext->selectAll($table),
        );
    }

    public function test_a_failing_chunk_rolls_back_the_whole_write(): void
    {
        $this->databaseContext->createTable(WideTableMother::table($table = 'flow_doctrine_bulk_rollback_test', 40));

        $rows = WideTableMother::rows(40, 2000);

        // 819 rows fit under the cap at 40 columns, so row 1000 sits in the second of three statements
        $rows[999]['c1'] = null;

        $failure = null;

        try {
            Bulk::create()->insert($this->databaseContext->connection(), $table, new BulkData($rows));
        } catch (Exception $e) {
            $failure = $e;
        }

        static::assertInstanceOf(Exception::class, $failure);
        static::assertSame(0, $this->databaseContext->tableCount($table));
    }

    public function test_insert_of_more_rows_than_the_bind_cap_succeeds(): void
    {
        $this->databaseContext->createTable(WideTableMother::table($table = 'flow_doctrine_bulk_wide_test', 40));

        // 1000 rows x 40 columns = 40 000 parameters, past SQLite's 32 766
        Bulk::create()->insert(
            $this->databaseContext->connection(),
            $table,
            new BulkData(WideTableMother::rows(40, 1000)),
        );

        static::assertSame(1000, $this->databaseContext->tableCount($table));
    }
}
