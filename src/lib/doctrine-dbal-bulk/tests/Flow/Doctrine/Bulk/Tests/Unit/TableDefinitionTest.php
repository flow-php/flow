<?php

declare(strict_types=1);

namespace Flow\Doctrine\Bulk\Tests\Unit;

use Doctrine\DBAL\Configuration;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\DriverManager;
use Doctrine\DBAL\Platforms\AbstractPlatform;
use Doctrine\DBAL\Platforms\SQLitePlatform;
use Doctrine\DBAL\Schema\Column;
use Doctrine\DBAL\Schema\Table;
use Doctrine\DBAL\Types\DecimalType;
use Doctrine\DBAL\Types\Exception\UnknownColumnType;
use Doctrine\DBAL\Types\IntegerType;
use Doctrine\DBAL\Types\TypeRegistry;
use Doctrine\DBAL\Types\Types;
use Exception;
use Flow\Doctrine\Bulk\BulkData;
use Flow\Doctrine\Bulk\Exception\RuntimeException;
use Flow\Doctrine\Bulk\SQLParametersStyle;
use Flow\Doctrine\Bulk\TableDefinition;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class TableDefinitionTest extends TestCase
{
    /**
     * @return \Generator<string, array{array{driver: 'sqlite3', memory: bool}, class-string<AbstractPlatform>}>
     */
    public static function provide_platform_types(): Generator
    {
        yield 'sqlite' => [['driver' => 'sqlite3', 'memory' => true], SQLitePlatform::class];
    }

    /**
     * @return \Generator<string, array{string}>
     */
    public static function provide_table_names(): Generator
    {
        yield 'simple name' => ['users'];
        yield 'with underscore' => ['user_profiles'];
        yield 'with numbers' => ['table123'];
        yield 'mixed case' => ['UserProfiles'];
    }

    public function test_column_caching_works_correctly(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);

        $column1 = $tableDefinition->dbalColumn('id');
        $column2 = $tableDefinition->dbalColumn('id');

        static::assertSame($column1->getObjectName()->toString(), $column2->getObjectName()->toString());
        static::assertSame($column1->getTypeName(), $column2->getTypeName());
    }

    public function test_column_retrieval_from_non_existent_table(): void
    {
        $connection = $this->createSQLiteConnection();

        $tableDefinition = new TableDefinition('non_existent_table', $connection);

        $this->expectException(Exception::class);

        $tableDefinition->dbalColumn('any_column');
    }

    public function test_construct_creates_table_definition_with_name_and_connection(): void
    {
        $connection = $this->createSQLiteConnection();

        $tableDefinition = new TableDefinition('test_table', $connection);

        static::assertSame('test_table', $tableDefinition->name());
    }

    public function test_dbal_column_is_case_sensitive(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Column with name ID, not found in table: test_table');

        $tableDefinition->dbalColumn('ID');
    }

    public function test_dbal_column_reads_columns_of_a_mixed_case_table(): void
    {
        $connection = $this->createSQLiteConnection();
        $connection->createSchemaManager()->createTable(new Table('MixedCase', [
            new Column('id', Types::INTEGER, ['notnull' => true]),
            new Column('Name', Types::STRING, ['notnull' => true, 'length' => 255]),
        ]));

        static::assertSame(
            'Name',
            new TableDefinition('MixedCase', $connection)
                ->dbalColumn('Name')
                ->getObjectName()
                ->getIdentifier()
                ->getValue(),
        );
    }

    public function test_dbal_column_reads_columns_of_a_quoted_table(): void
    {
        $connection = $this->createSQLiteConnection();
        $connection->createSchemaManager()->createTable(new Table('"Quoted"', [
            new Column('id', Types::INTEGER, ['notnull' => true]),
            new Column('Name', Types::STRING, ['notnull' => true, 'length' => 255]),
        ]));

        static::assertSame(
            'Name',
            new TableDefinition('"Quoted"', $connection)
                ->dbalColumn('Name')
                ->getObjectName()
                ->getIdentifier()
                ->getValue(),
        );
    }

    public function test_dbal_type_resolves_a_type_registered_only_on_the_connection(): void
    {
        static::assertInstanceOf(
            DecimalType::class,
            new TableDefinition('test_table', DriverManager::getConnection(
                ['driver' => 'sqlite3', 'memory' => true],
                new Configuration()->setTypeProvider(new TypeRegistry(['money' => new DecimalType()])),
            ))->dbalType('money'),
        );
    }

    public function test_dbal_type_resolves_each_type_name_once(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);
        $integerType = $tableDefinition->dbalType(Types::INTEGER);

        $connection->getConfiguration()->setTypeProvider(new TypeRegistry([]));

        static::assertInstanceOf(IntegerType::class, $integerType);
        static::assertSame($integerType, $tableDefinition->dbalType(Types::INTEGER));
    }

    public function test_dbal_type_throws_doctrine_exception_for_unknown_type_name(): void
    {
        $tableDefinition = new TableDefinition('test_table', $this->createConnectionWithTable('test_table'));

        $this->expectException(UnknownColumnType::class);
        $this->expectExceptionMessageIsOrContains('Unknown column type "unknown_type" requested.');

        $tableDefinition->dbalType('unknown_type');
    }

    public function test_dbal_column_returns_column_with_correct_type(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);

        $nameColumn = $tableDefinition->dbalColumn('name');

        static::assertSame('name', $nameColumn->getObjectName()->getIdentifier()->getValue());
        static::assertSame(Types::STRING, $nameColumn->getTypeName());
    }

    public function test_dbal_column_returns_existing_column(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);

        $column = $tableDefinition->dbalColumn('id');

        static::assertInstanceOf(Column::class, $column);
        static::assertSame('id', $column->getObjectName()->getIdentifier()->getValue());
    }

    public function test_dbal_column_throws_exception_for_empty_column_name(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Column with name , not found in table: test_table');

        $tableDefinition->dbalColumn('');
    }

    public function test_dbal_column_throws_exception_for_nonexistent_column(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains(
            'Column with name nonexistent_column, not found in table: test_table',
        );

        $tableDefinition->dbalColumn('nonexistent_column');
    }

    public function test_dbal_types_returns_correct_types_for_bulk_data(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);

        $bulkData = new BulkData([
            ['id' => 1, 'name' => 'John'],
            ['id' => 2, 'name' => 'Jane'],
        ]);

        $types = $tableDefinition->dbalTypes($bulkData);

        static::assertSame(
            [
                'id_0' => Types::INTEGER,
                'id_1' => Types::INTEGER,
                'name_0' => Types::STRING,
                'name_1' => Types::STRING,
            ],
            $types,
        );
    }

    public function test_dbal_types_returns_correct_types_for_single_row(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);

        $bulkData = new BulkData([
            ['id' => 1, 'name' => 'John'],
        ]);

        $types = $tableDefinition->dbalTypes($bulkData);

        static::assertSame(
            [
                'id_0' => Types::INTEGER,
                'name_0' => Types::STRING,
            ],
            $types,
        );
    }

    public function test_dbal_types_throws_exception_for_invalid_column(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);

        $bulkData = new BulkData([
            ['id' => 1, 'invalid_column' => 'value'],
        ]);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Column with name invalid_column, not found in table: test_table');

        $tableDefinition->dbalTypes($bulkData);
    }

    public function test_dbal_types_with_different_column_types(): void
    {
        $connection = $this->createConnectionWithComplexTable('complex_table');
        $tableDefinition = new TableDefinition('complex_table', $connection);

        $bulkData = new BulkData([
            ['id' => 1, 'name' => 'John', 'age' => 30, 'active' => true, 'created_at' => '2023-01-01 12:00:00'],
        ]);

        $types = $tableDefinition->dbalTypes($bulkData);

        static::assertSame(
            [
                'id_0' => Types::INTEGER,
                'name_0' => Types::STRING,
                'age_0' => Types::INTEGER,
                'active_0' => Types::BOOLEAN,
            ],
            array_diff_key($types, ['created_at_0' => true]),
        );
        // doctrine/dbal 4.6 reads datetime columns back as datetime_immutable
        static::assertContains($types['created_at_0'], ['datetime', Types::DATETIME_IMMUTABLE]);
    }

    public function test_dbal_types_with_empty_bulk_data_throws_exception(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        new TableDefinition('test_table', $connection);

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Bulk data cannot be empty');

        new BulkData([]);
    }

    public function test_different_table_names_work_correctly(): void
    {
        $connection = $this->createSQLiteConnection();
        $this->createTestTable($connection, 'users');
        $this->createTestTable($connection, 'products');

        $usersTable = new TableDefinition('users', $connection);
        $productsTable = new TableDefinition('products', $connection);

        static::assertSame('users', $usersTable->name());
        static::assertSame('products', $productsTable->name());

        static::assertInstanceOf(Column::class, $usersTable->dbalColumn('id'));
        static::assertInstanceOf(Column::class, $productsTable->dbalColumn('id'));
    }

    public function test_name_returns_table_name(): void
    {
        $connection = $this->createSQLiteConnection();

        $tableDefinition = new TableDefinition('users', $connection);

        static::assertSame('users', $tableDefinition->name());
    }

    public function test_name_returns_table_name_with_special_characters(): void
    {
        $connection = $this->createSQLiteConnection();

        $tableDefinition = new TableDefinition('test_table_123', $connection);

        static::assertSame('test_table_123', $tableDefinition->name());
    }

    public function test_platform_returns_connection_database_platform(): void
    {
        $connection = $this->createSQLiteConnection();

        $tableDefinition = new TableDefinition('test_table', $connection);

        static::assertInstanceOf(SQLitePlatform::class, $tableDefinition->platform());
    }

    /**
     * @param array{driver: 'sqlite3', memory: bool} $connectionParams
     * @param class-string<AbstractPlatform> $expectedPlatformClass
     */
    #[DataProvider('provide_platform_types')]
    public function test_platform_returns_correct_platform_type(
        array $connectionParams,
        string $expectedPlatformClass,
    ): void {
        $connection = DriverManager::getConnection($connectionParams);

        $tableDefinition = new TableDefinition('test_table', $connection);

        static::assertInstanceOf($expectedPlatformClass, $tableDefinition->platform());
    }

    #[DataProvider('provide_table_names')]
    public function test_table_name_handling(string $tableName): void
    {
        $connection = $this->createConnectionWithTable($tableName);
        $tableDefinition = new TableDefinition($tableName, $connection);

        static::assertSame($tableName, $tableDefinition->name());
        static::assertInstanceOf(Column::class, $tableDefinition->dbalColumn('id'));
    }

    public function test_to_sql_casted_placeholders_generates_correct_sql(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);

        $bulkData = new BulkData(
            [
                ['id' => 1, 'name' => 'John'],
            ],
            [],
            SQLParametersStyle::NAMED,
        );

        $sql = $bulkData->toSqlCastedPlaceholders($tableDefinition);

        static::assertStringContainsString('CAST(:id_0 as INTEGER)', $sql);
        static::assertStringContainsString('CAST(:name_0 as VARCHAR', $sql);
        static::assertStringContainsString('(', $sql);
        static::assertStringContainsString(')', $sql);
    }

    public function test_to_sql_casted_placeholders_throws_exception_for_invalid_column(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);

        $bulkData = new BulkData(
            [
                ['id' => 1, 'invalid_column' => 'value'],
            ],
            [],
            SQLParametersStyle::NAMED,
        );

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Column with name invalid_column, not found in table: test_table');

        $bulkData->toSqlCastedPlaceholders($tableDefinition);
    }

    public function test_to_sql_casted_placeholders_with_different_platforms(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);

        $bulkData = new BulkData(
            [
                ['id' => 1, 'name' => 'John'],
            ],
            [],
            SQLParametersStyle::NAMED,
        );

        $sql = $bulkData->toSqlCastedPlaceholders($tableDefinition);

        static::assertStringContainsString('CAST(:id_0 as ', $sql);
        static::assertStringContainsString('CAST(:name_0 as ', $sql);
    }

    public function test_to_sql_casted_placeholders_with_empty_rows(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);
        $tableDefinition->platform();

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Bulk data cannot be empty');

        new BulkData([]);
    }

    public function test_to_sql_casted_placeholders_with_multiple_rows(): void
    {
        $connection = $this->createConnectionWithTable('test_table');
        $tableDefinition = new TableDefinition('test_table', $connection);
        $tableDefinition->platform();

        $bulkData = new BulkData(
            [
                ['id' => 1, 'name' => 'John'],
                ['id' => 2, 'name' => 'Jane'],
            ],
            [],
            SQLParametersStyle::NAMED,
        );

        $sql = $bulkData->toSqlCastedPlaceholders($tableDefinition);

        static::assertStringContainsString('CAST(:id_0 as INTEGER)', $sql);
        static::assertStringContainsString('CAST(:name_0 as VARCHAR', $sql);
        static::assertStringContainsString('CAST(:id_1 as INTEGER)', $sql);
        static::assertStringContainsString('CAST(:name_1 as VARCHAR', $sql);
        static::assertStringContainsString(',', $sql);

        // The SQL should contain 2 sets of parentheses, one for each row
        $rowCount = substr_count($sql, '(CAST');
        static::assertSame(2, $rowCount);
    }

    private function createComplexTestTable(Connection $connection, string $tableName): void
    {
        $table = new Table($tableName, [
            new Column('id', Types::INTEGER, ['notnull' => true]),
            new Column('name', Types::STRING, ['notnull' => true, 'length' => 255]),
            new Column('age', Types::INTEGER, ['notnull' => true]),
            new Column('active', Types::BOOLEAN, ['notnull' => true]),
            new Column('created_at', 'datetime', ['notnull' => true]),
        ]);

        $connection->createSchemaManager()->createTable($table);
    }

    private function createConnectionWithComplexTable(string $tableName): Connection
    {
        $connection = $this->createSQLiteConnection();
        $this->createComplexTestTable($connection, $tableName);

        return $connection;
    }

    private function createConnectionWithTable(string $tableName): Connection
    {
        $connection = $this->createSQLiteConnection();
        $this->createTestTable($connection, $tableName);

        return $connection;
    }

    private function createSQLiteConnection(): Connection
    {
        return DriverManager::getConnection([
            'driver' => 'sqlite3',
            'memory' => true,
        ]);
    }

    private function createTestTable(Connection $connection, string $tableName): void
    {
        $table = new Table($tableName, [
            new Column('id', Types::INTEGER, ['notnull' => true]),
            new Column('name', Types::STRING, ['notnull' => true, 'length' => 255]),
        ]);

        $connection->createSchemaManager()->createTable($table);
    }
}
