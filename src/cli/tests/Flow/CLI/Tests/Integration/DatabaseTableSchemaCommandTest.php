<?php

declare(strict_types=1);

namespace Flow\CLI\Tests\Integration;

use Doctrine\DBAL\Schema\Column;
use Doctrine\DBAL\Schema\Name\Identifier;
use Doctrine\DBAL\Schema\Name\UnqualifiedName;
use Doctrine\DBAL\Schema\PrimaryKeyConstraint;
use Doctrine\DBAL\Schema\Table;
use Doctrine\DBAL\Types\Types;
use Flow\CLI\Command\DatabaseTableSchemaCommand;
use Flow\CLI\Tests\Context\DatabaseContext;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Filesystem\Tests\Context\OperatingSystem;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Exception\InvalidOptionException;
use Symfony\Component\Console\Tester\CommandTester;

final class DatabaseTableSchemaCommandTest extends FlowTestCase
{
    protected ?DatabaseContext $dbContext = null;

    protected function setUp(): void
    {
        parent::setUp();

        if (OperatingSystem::isWindows()) {
            self::markTestSkipped('DatabaseTableListCommand is not supported on Windows.');
        }

        $this->dbContext = new DatabaseContext();
        $this->dbContext->dropAllTables();
    }

    public function test_config_option_is_not_accepted(): void
    {
        $this->expectException(InvalidOptionException::class);
        $this->expectExceptionMessageIsOrContains('The "--config" option does not exist.');

        new CommandTester(new DatabaseTableSchemaCommand('db:table:schema'))->execute([
            'input-db-table' => 'table_01',
            '--db-connection-file' => __DIR__ . '/Fixtures/connection.php',
            '--config' => 'x.php',
        ]);
    }

    public function test_run_db_table_list(): void
    {
        $this->dbContext()->createTable(
            new Table('table_01', [
                new Column('id', Types::INTEGER, ['notnull' => true]),
                new Column('name', Types::STRING, ['notnull' => true, 'length' => 255]),
                new Column('description', Types::STRING, ['notnull' => true, 'length' => 255]),
            ])
                ->edit()
                ->addPrimaryKeyConstraint(
                    new PrimaryKeyConstraint(null, [new UnqualifiedName(Identifier::unquoted('id'))], true),
                )
                ->create(),
        );

        $this->dbContext()->createTable(
            new Table('table_02', [
                new Column('id', Types::INTEGER, ['notnull' => true]),
                new Column('created_at', Types::DATETIME_IMMUTABLE, ['notnull' => true]),
                new Column('tags', Types::JSON, [
                    'notnull' => true,
                    'platformOptions' => ['jsonb' => true],
                ]),
            ])
                ->edit()
                ->addPrimaryKeyConstraint(
                    new PrimaryKeyConstraint(null, [new UnqualifiedName(Identifier::unquoted('id'))], true),
                )
                ->create(),
        );

        $tester = new CommandTester(new DatabaseTableSchemaCommand('db:table:schema'));

        $tester->execute([
            'input-db-table' => 'table_01',
            '--db-connection-file' => __DIR__ . '/Fixtures/connection.php',
            '--output-php' => true,
        ]);

        $tester->assertCommandIsSuccessful();

        static::assertSame(<<<'PHP'
            \Flow\ETL\DSL\schema(
                \Flow\ETL\DSL\integer_schema("id", nullable: false, metadata: \Flow\ETL\DSL\schema_metadata(["dbal_column_primary" => ""])),
                \Flow\ETL\DSL\string_schema("name", nullable: false, metadata: \Flow\ETL\DSL\schema_metadata(["dbal_column_length" => 255])),
                \Flow\ETL\DSL\string_schema("description", nullable: false, metadata: \Flow\ETL\DSL\schema_metadata(["dbal_column_length" => 255])),
            );

            PHP, $tester->getDisplay());
    }

    public function test_selecting_specific_columns_only(): void
    {
        $this->dbContext()->createTable(
            new Table('table_01', [
                new Column('id', Types::INTEGER, ['notnull' => true]),
                new Column('name', Types::STRING, ['notnull' => true, 'length' => 255]),
                new Column('description', Types::STRING, ['notnull' => true, 'length' => 255]),
            ])
                ->edit()
                ->addPrimaryKeyConstraint(
                    new PrimaryKeyConstraint(null, [new UnqualifiedName(Identifier::unquoted('id'))], true),
                )
                ->create(),
        );

        $tester = new CommandTester(new DatabaseTableSchemaCommand('db:table:schema'));

        $tester->execute([
            'input-db-table' => 'table_01',
            '--db-connection-file' => __DIR__ . '/Fixtures/connection.php',
            '--db-column' => ['id', 'name'],
            '--output-php' => true,
        ]);

        $tester->assertCommandIsSuccessful();

        static::assertSame(<<<'PHP'
            \Flow\ETL\DSL\schema(
                \Flow\ETL\DSL\integer_schema("id", nullable: false, metadata: \Flow\ETL\DSL\schema_metadata(["dbal_column_primary" => ""])),
                \Flow\ETL\DSL\string_schema("name", nullable: false, metadata: \Flow\ETL\DSL\schema_metadata(["dbal_column_length" => 255])),
            );

            PHP, $tester->getDisplay());
    }

    public function test_selecting_not_existing_column(): void
    {
        $this->dbContext()->createTable(
            new Table('table_01', [
                new Column('id', Types::INTEGER, ['notnull' => true]),
                new Column('name', Types::STRING, ['notnull' => true, 'length' => 255]),
                new Column('description', Types::STRING, ['notnull' => true, 'length' => 255]),
            ])
                ->edit()
                ->addPrimaryKeyConstraint(
                    new PrimaryKeyConstraint(null, [new UnqualifiedName(Identifier::unquoted('id'))], true),
                )
                ->create(),
        );

        $tester = new CommandTester(new DatabaseTableSchemaCommand('db:table:schema'));

        $tester->execute([
            'input-db-table' => 'table_01',
            '--db-connection-file' => __DIR__ . '/Fixtures/connection.php',
            '--db-column' => ['not_existing_one'],
            '--output-php' => true,
        ]);

        static::assertEquals(1, $tester->getStatusCode());
        static::assertStringContainsString(<<<'PHP'
            [ERROR] Column "not_existing_one" not found in table "table_01".
            PHP, $tester->getDisplay());
    }

    public function test_database_table_schema_command_registers_as_db_table_schema(): void
    {
        $application = new Application();
        $application->addCommands([new DatabaseTableSchemaCommand()]);

        static::assertInstanceOf(DatabaseTableSchemaCommand::class, $application->find('db:table:schema'));
    }

    protected function dbContext(): DatabaseContext
    {
        if (null === $this->dbContext) {
            $this->dbContext = new DatabaseContext();
        }

        return $this->dbContext;
    }
}
