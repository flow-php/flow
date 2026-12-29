<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Tests\Integration\IO\Loader;

use DateTimeImmutable;
use Flow\ETL\Adapter\PostgreSql\Foundation\Exception\TypeMappingException;
use Flow\ETL\Adapter\PostgreSql\IO\Loader\Operation;
use Flow\ETL\Adapter\PostgreSql\Tests\IntegrationTestCase;
use Flow\ETL\Adapter\PostgreSql\Tests\Mother\WideRowsMother;

use function Flow\ETL\Adapter\PostgreSql\from_pgsql_cursor;
use function Flow\ETL\Adapter\PostgreSql\from_pgsql_limit_offset;
use function Flow\ETL\Adapter\PostgreSql\pgsql_delete_options;
use function Flow\ETL\Adapter\PostgreSql\pgsql_insert_options;
use function Flow\ETL\Adapter\PostgreSql\pgsql_update_options;
use function Flow\ETL\Adapter\PostgreSql\to_pgsql_table;
use function Flow\ETL\DSL\definition_from_type;
use function Flow\ETL\DSL\df;
use function Flow\ETL\DSL\from_array;
use function Flow\ETL\DSL\from_rows;
use function Flow\ETL\DSL\schema;
use function Flow\PostgreSql\DSL\asc;
use function Flow\PostgreSql\DSL\col;
use function Flow\PostgreSql\DSL\column;
use function Flow\PostgreSql\DSL\column_type_inet;
use function Flow\PostgreSql\DSL\column_type_integer;
use function Flow\PostgreSql\DSL\column_type_text;
use function Flow\PostgreSql\DSL\column_type_timestamptz;
use function Flow\PostgreSql\DSL\create;
use function Flow\PostgreSql\DSL\func;
use function Flow\PostgreSql\DSL\literal;
use function Flow\PostgreSql\DSL\select;
use function Flow\PostgreSql\DSL\star;
use function Flow\PostgreSql\DSL\table;
use function Flow\Types\DSL\type_datetime;

final class PostgreSqlLoaderTest extends IntegrationTestCase
{
    private string $tableName = 'flow_postgresql_loader_test';

    protected function setUp(): void
    {
        parent::setUp();

        $this->client->execute(
            create()
                ->table($this->tableName)
                ->column(column('id', column_type_integer())->primaryKey())
                ->column(column('name', column_type_text()))
                ->column(column('email', column_type_text())->unique()),
        );
    }

    public function test_insert_of_more_rows_than_the_bind_cap_succeeds(): void
    {
        $create = create()->table('flow_postgresql_loader_wide_test');

        for ($c = 1; $c <= 70; $c++) {
            $create = $create->column(column('c' . $c, column_type_integer()));
        }

        $this->client->execute($create);

        // 1000 rows x 70 columns = 70 000 parameters, past PostgreSQL's 65 535
        df()
            ->read(from_rows(WideRowsMother::of(70, 1000)))
            ->batchSize(1000)
            ->write(to_pgsql_table($this->client, 'flow_postgresql_loader_wide_test'))
            ->run();

        static::assertSame(
            1000,
            df()
                ->read(from_pgsql_limit_offset(
                    $this->client,
                    select(star())->from(table('flow_postgresql_loader_wide_test'))->orderBy(asc(col('c1'))),
                ))
                ->fetch()
                ->count(),
        );
    }

    public function test_a_datetime_keeps_its_instant_in_a_session_that_is_not_utc(): void
    {
        $this->client->execute(
            create()->table('flow_postgresql_loader_time_test')->column(column('at', column_type_timestamptz())),
        );
        $this->client->execute(select(func('set_config', [
            literal('TimeZone'),
            literal('America/New_York'),
            literal(true),
        ])));

        $at = new DateTimeImmutable('2026-01-02 00:30:00+02:00');

        df()
            ->read(from_array([['at' => $at]], schema(definition_from_type('at', type_datetime('+02:00')))))
            ->write(to_pgsql_table($this->client, 'flow_postgresql_loader_time_test'))
            ->run();

        static::assertSame(
            '2026-01-01 17:30:00-05',
            $this->client->fetchScalarString(select(star())->from(table('flow_postgresql_loader_time_test'))),
        );
        static::assertEquals(
            [['at' => $at]],
            df()
                ->read(from_pgsql_cursor(
                    $this->client,
                    select(star())->from(table('flow_postgresql_loader_time_test')),
                ))
                ->fetch()
                ->toArray(),
        );
    }

    public function test_a_value_that_postgresql_refuses_names_its_column_and_its_row(): void
    {
        $this->client->execute(
            create()
                ->table('flow_postgresql_loader_inet_test')
                ->column(column('id', column_type_integer()))
                ->column(column('address', column_type_inet())),
        );

        $this->expectException(TypeMappingException::class);
        $this->expectExceptionMessageIs(
            'Cannot write column "address" of PostgreSQL type "inet": PostgreSQL refused the value of row 3 of the batch [22P02]. The value is a PHP int. Change the value to the format of "inet" before the loader.',
        );

        df()
            ->read(from_array([
                ['id' => 1, 'address' => null],
                ['id' => 2, 'address' => null],
                ['id' => 3, 'address' => 5],
            ]))
            ->batchSize(3)
            ->write(to_pgsql_table($this->client, 'flow_postgresql_loader_inet_test'))
            ->run();
    }

    public function test_deletes_rows_by_primary_key(): void
    {
        $this->insertTestData();

        df()
            ->read(from_array([
                ['id' => 1],
                ['id' => 3],
            ]))
            ->write(
                to_pgsql_table($this->client, $this->tableName)
                    ->withOperation(Operation::DELETE)
                    ->withDeleteOptions(pgsql_delete_options(['id'])),
            )
            ->run();

        $rows = df()
            ->read(from_pgsql_limit_offset(
                $this->client,
                select(star())->from(table($this->tableName))->orderBy(asc(col('id'))),
            ))
            ->fetch()
            ->toArray();

        static::assertSame(
            [
                ['id' => 2, 'name' => 'Bob', 'email' => 'bob@example.com'],
            ],
            $rows,
        );
    }

    public function test_inserts_multiple_rows(): void
    {
        df()
            ->read(from_array([
                ['id' => 1, 'name' => 'Alice', 'email' => 'alice@example.com'],
                ['id' => 2, 'name' => 'Bob', 'email' => 'bob@example.com'],
                ['id' => 3, 'name' => 'Charlie', 'email' => 'charlie@example.com'],
            ]))
            ->write(to_pgsql_table($this->client, $this->tableName))
            ->run();

        $rows = df()
            ->read(from_pgsql_limit_offset(
                $this->client,
                select(star())->from(table($this->tableName))->orderBy(asc(col('id'))),
            ))
            ->fetch()
            ->toArray();

        static::assertSame(
            [
                ['id' => 1, 'name' => 'Alice', 'email' => 'alice@example.com'],
                ['id' => 2, 'name' => 'Bob', 'email' => 'bob@example.com'],
                ['id' => 3, 'name' => 'Charlie', 'email' => 'charlie@example.com'],
            ],
            $rows,
        );
    }

    public function test_inserts_with_skip_conflicts(): void
    {
        $this->insertTestData();

        df()
            ->read(from_array([
                ['id' => 1, 'name' => 'Alice Updated', 'email' => 'alice@example.com'],
                ['id' => 4, 'name' => 'David', 'email' => 'david@example.com'],
            ]))
            ->write(to_pgsql_table($this->client, $this->tableName)->withInsertOptions(pgsql_insert_options(
                skipConflicts: true,
            )))
            ->run();

        $rows = df()
            ->read(from_pgsql_limit_offset(
                $this->client,
                select(star())->from(table($this->tableName))->orderBy(asc(col('id'))),
            ))
            ->fetch()
            ->toArray();

        static::assertSame(
            [
                ['id' => 1, 'name' => 'Alice', 'email' => 'alice@example.com'],
                ['id' => 2, 'name' => 'Bob', 'email' => 'bob@example.com'],
                ['id' => 3, 'name' => 'Charlie', 'email' => 'charlie@example.com'],
                ['id' => 4, 'name' => 'David', 'email' => 'david@example.com'],
            ],
            $rows,
        );
    }

    public function test_updates_existing_rows(): void
    {
        $this->insertTestData();

        df()
            ->read(from_array([
                ['id' => 1, 'name' => 'Alice Updated', 'email' => 'alice_updated@example.com'],
                ['id' => 2, 'name' => 'Bob Updated', 'email' => 'bob_updated@example.com'],
            ]))
            ->write(
                to_pgsql_table($this->client, $this->tableName)
                    ->withOperation(Operation::UPDATE)
                    ->withUpdateOptions(pgsql_update_options(['id'])),
            )
            ->run();

        $rows = df()
            ->read(from_pgsql_limit_offset(
                $this->client,
                select(star())->from(table($this->tableName))->orderBy(asc(col('id'))),
            ))
            ->fetch()
            ->toArray();

        static::assertSame(
            [
                ['id' => 1, 'name' => 'Alice Updated', 'email' => 'alice_updated@example.com'],
                ['id' => 2, 'name' => 'Bob Updated', 'email' => 'bob_updated@example.com'],
                ['id' => 3, 'name' => 'Charlie', 'email' => 'charlie@example.com'],
            ],
            $rows,
        );
    }

    public function test_upserts_on_conflict_columns(): void
    {
        $this->insertTestData();

        df()
            ->read(from_array([
                ['id' => 10, 'name' => 'Alice Updated', 'email' => 'alice@example.com'],
                ['id' => 4, 'name' => 'David', 'email' => 'david@example.com'],
            ]))
            ->write(to_pgsql_table(
                $this->client,
                $this->tableName,
            )->withInsertOptions(pgsql_insert_options(conflictColumns: ['email'], updateColumns: ['name'])))
            ->run();

        $rows = df()
            ->read(from_pgsql_limit_offset(
                $this->client,
                select(star())->from(table($this->tableName))->orderBy(asc(col('id'))),
            ))
            ->fetch()
            ->toArray();

        static::assertSame(
            [
                ['id' => 1, 'name' => 'Alice Updated', 'email' => 'alice@example.com'],
                ['id' => 2, 'name' => 'Bob', 'email' => 'bob@example.com'],
                ['id' => 3, 'name' => 'Charlie', 'email' => 'charlie@example.com'],
                ['id' => 4, 'name' => 'David', 'email' => 'david@example.com'],
            ],
            $rows,
        );
    }

    private function insertTestData(): void
    {
        df()
            ->read(from_array([
                ['id' => 1, 'name' => 'Alice', 'email' => 'alice@example.com'],
                ['id' => 2, 'name' => 'Bob', 'email' => 'bob@example.com'],
                ['id' => 3, 'name' => 'Charlie', 'email' => 'charlie@example.com'],
            ]))
            ->write(to_pgsql_table($this->client, $this->tableName))
            ->run();
    }
}
