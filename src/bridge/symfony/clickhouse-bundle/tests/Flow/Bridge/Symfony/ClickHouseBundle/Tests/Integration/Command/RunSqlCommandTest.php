<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use PHPUnit\Framework\Attributes\TestWith;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

use function str_repeat;

final class RunSqlCommandTest extends CommandTestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        $this->server->execute("CREATE DATABASE {$this->database}");
    }

    public function test_connection_option(): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.sql_run', Command::class));

        static::assertSame(Command::SUCCESS, $tester->execute([
            'sql' => 'SELECT currentDatabase() AS name',
            '--connection' => 'system',
        ]));
        static::assertStringContainsString("\nsystem\n", $tester->getDisplay(true));
    }

    public function test_create_insert_and_show(): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.sql_run', Command::class));

        static::assertSame(Command::SUCCESS, $tester->execute(['sql' => 'SHOW TABLES']));
        static::assertSame("name\n" . str_repeat('-', 80) . "\n\n0 row(s) returned.\n", $tester->getDisplay(true));

        static::assertSame(Command::SUCCESS, $tester->execute([
            'sql' => 'CREATE TABLE orders (id UInt64) ENGINE = MergeTree ORDER BY id',
        ]));
        static::assertSame("Done.\n", $tester->getDisplay(true));

        static::assertSame(Command::SUCCESS, $tester->execute(['sql' => 'INSERT INTO orders VALUES (1), (2)']));
        static::assertSame("2 row(s) written.\n", $tester->getDisplay(true));

        static::assertSame(Command::SUCCESS, $tester->execute(['sql' => 'SHOW TABLES']));
        static::assertSame(
            "name\n" . str_repeat('-', 80) . "\norders\n\n1 row(s) returned.\n",
            $tester->getDisplay(true),
        );
    }

    #[TestWith(['WITH ids AS (SELECT number AS id FROM numbers(3)) INSERT INTO orders SELECT id FROM ids'])]
    #[TestWith(['WITH ids AS (SELECT number AS id FROM numbers(3)) INSERT /* rows */ INTO orders SELECT id FROM ids'])]
    public function test_insert_after_with_writes_its_rows_once(string $sql): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.sql_run', Command::class));
        $this->server->execute("CREATE TABLE {$this->database}.orders (id UInt64) ENGINE = MergeTree ORDER BY id");

        static::assertSame(Command::SUCCESS, $tester->execute(['sql' => $sql]));
        static::assertSame("3 row(s) written.\n", $tester->getDisplay(true));
        static::assertSame(3, $this->server->fetchScalarInt("SELECT count() FROM {$this->database}.orders"));
    }

    #[TestWith(['SELECT 1 FORMAT JSON'])]
    #[TestWith(["show tables format TSV;\n"])]
    #[TestWith(['SELECT 1 FORMAT JSON -- one row'])]
    #[TestWith(['SELECT 1 FORMAT JSON SETTINGS max_threads = 1'])]
    #[TestWith(["select 1 format JSON /* one row */ settings max_threads = 1;\n"])]
    public function test_own_format_is_refused(string $sql): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.sql_run', Command::class));

        static::assertSame(Command::FAILURE, $tester->execute(['sql' => $sql]));
        static::assertSame(
            "flow:clickhouse:sql:run chooses the output format itself. Remove the FORMAT clause from the statement.\n",
            $tester->getDisplay(true),
        );
    }

    #[TestWith(["SELECT number AS id, 'a' AS name FROM numbers(2)", "0\ta\n1\ta\n", 2])]
    #[TestWith(["WITH 'a' AS letter SELECT number AS id, letter AS name FROM numbers(1);", "0\ta\n", 1])]
    #[TestWith(["-- the first order\n(select 1 AS id, 'a' AS name)", "1\ta\n", 1])]
    #[TestWith(["FROM numbers(1) SELECT number AS id, 'a' AS name", "0\ta\n", 1])]
    #[TestWith(["/* a /* nested */ note */ SELECT 1 AS id, 'a' AS name", "1\ta\n", 1])]
    #[TestWith(["SELECT 1 AS id, 'FORMAT JSON' AS name -- FORMAT JSON", "1\tFORMAT JSON\n", 1])]
    #[TestWith(["SELECT 1 AS id, 'a' AS name WHERE 0", '', 0])]
    #[TestWith(['SELECT NULL AS id, [1, 2] AS name', "NULL\t[1,2]\n", 1])]
    #[TestWith(["SELECT true AS id, map('a/b', 'é') AS name", "true\t{\"a/b\":\"é\"}\n", 1])]
    #[TestWith(["SELECT nan AS id, '<info>a</info>' AS name", "NAN\t<info>a</info>\n", 1])]
    #[TestWith(['SELECT 1 AS id, [nan] AS name', "1\t[\"NAN\"]\n", 1])]
    public function test_select_prints_a_header_and_rows(string $sql, string $rows, int $count): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.sql_run', Command::class));

        static::assertSame(Command::SUCCESS, $tester->execute(['sql' => $sql]));
        static::assertSame(
            "id\tname\n" . str_repeat('-', 80) . "\n{$rows}\n{$count} row(s) returned.\n",
            $tester->getDisplay(true),
        );
    }

    #[TestWith(['SELECT missing_column'])]
    #[TestWith(['DROP TABLE missing_table'])]
    public function test_wrong_statement_prints_the_message_of_the_server(string $sql): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.sql_run', Command::class));

        static::assertSame(Command::FAILURE, $tester->execute(['sql' => $sql]));
        static::assertStringContainsString('ClickHouse refused the query', $tester->getDisplay(true));
        static::assertStringEndsWith("Query: {$sql}\n", $tester->getDisplay(true));
    }
}
