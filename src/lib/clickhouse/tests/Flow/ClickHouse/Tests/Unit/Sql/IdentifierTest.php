<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Sql;

use Flow\ClickHouse\Sql\Identifier;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function sprintf;

final class IdentifierTest extends TestCase
{
    #[TestWith(['id', '`id`'])]
    #[TestWith(['address.city', '`address.city`'])]
    #[TestWith(['.', '`.`'])]
    #[TestWith(['a b', '`a b`'])]
    #[TestWith(['a`b', '`a\\`b`'])]
    #[TestWith(['a\\b', '`a\\\\b`'])]
    #[TestWith(['a\\`b', '`a\\\\\\`b`'])]
    public function test_column(string $name, string $quoted): void
    {
        static::assertSame($quoted, Identifier::column($name, 'events'));
    }

    #[TestWith([''])]
    #[TestWith(["a\0"])]
    public function test_column_refuses_a_name_that_clickhouse_cannot_have(string $name): void
    {
        $this->expectExceptionObject(new InvalidArgumentException(sprintf(
            'Column name "%s" cannot be written to ClickHouse table "events". Rename the column before the load.',
            $name,
        )));

        Identifier::column($name, 'events');
    }

    #[TestWith(['id', 'id'])]
    #[TestWith(['_day_1', '_day_1'])]
    #[TestWith(['allowed', 'allowed'])]
    #[TestWith(['not_null', 'not_null'])]
    #[TestWith(['1a', '`1a`'])]
    #[TestWith(['a b', '`a b`'])]
    #[TestWith(['a.b', '`a.b`'])]
    #[TestWith(['a`b', '`a\\`b`'])]
    #[TestWith(["id\n", '`id\\n`'])]
    #[TestWith(['ą', '`ą`'])]
    #[TestWith(['all', '`all`'])]
    #[TestWith(['distinct', '`distinct`'])]
    #[TestWith(['false', '`false`'])]
    #[TestWith(['from', '`from`'])]
    #[TestWith(['inf', '`inf`'])]
    #[TestWith(['infinity', '`infinity`'])]
    #[TestWith(['nan', '`nan`'])]
    #[TestWith(['not', '`not`'])]
    #[TestWith(['null', '`null`'])]
    #[TestWith(['select', '`select`'])]
    #[TestWith(['table', '`table`'])]
    #[TestWith(['true', '`true`'])]
    #[TestWith(['From', '`From`'])]
    public function test_in_expression(string $name, string $text): void
    {
        static::assertSame($text, Identifier::inExpression($name));
    }

    #[TestWith([''])]
    #[TestWith(["a\0"])]
    public function test_in_expression_refuses_a_name_that_clickhouse_cannot_have(string $name): void
    {
        $this->expectExceptionObject(new InvalidArgumentException(sprintf(
            'Name "%s" cannot be used in ClickHouse. A name needs at least one character and no NUL.',
            $name,
        )));

        Identifier::inExpression($name);
    }

    #[TestWith(['id', '`id`'])]
    #[TestWith(['a.b', '`a.b`'])]
    #[TestWith(['a`b\\c', '`a\\`b\\\\c`'])]
    #[TestWith(["a\n\t\r\x08\x0Cb", '`a\\n\\t\\r\\b\\fb`'])]
    public function test_name(string $name, string $quoted): void
    {
        static::assertSame($quoted, Identifier::name($name));
    }

    #[TestWith([''])]
    #[TestWith(["a\0"])]
    public function test_name_refuses_a_name_that_clickhouse_cannot_have(string $name): void
    {
        $this->expectExceptionObject(new InvalidArgumentException(sprintf(
            'Name "%s" cannot be used in ClickHouse. A name needs at least one character and no NUL.',
            $name,
        )));

        Identifier::name($name);
    }

    #[TestWith(['events', '`events`'])]
    #[TestWith(['analytics.events', '`analytics`.`events`'])]
    #[TestWith(['my db.a`b\\c', '`my db`.`a\\`b\\\\c`'])]
    public function test_table(string $name, string $quoted): void
    {
        static::assertSame($quoted, Identifier::table($name));
    }

    #[TestWith([''])]
    #[TestWith(['.'])]
    #[TestWith(['a.'])]
    #[TestWith(['.a'])]
    #[TestWith(['a.b.c'])]
    #[TestWith(["a\0"])]
    #[TestWith(["a\0.b"])]
    public function test_table_refuses_another_form(string $name): void
    {
        $this->expectExceptionObject(new InvalidArgumentException(sprintf(
            '"%s" is not a ClickHouse table name. Use "table" or "database.table".',
            $name,
        )));

        Identifier::table($name);
    }

    #[TestWith(['events', 'flow', 'events'])]
    #[TestWith(['analytics.events', 'analytics', 'events'])]
    #[TestWith(['my db.a`b', 'my db', 'a`b'])]
    public function test_database_and_table(string $name, string $database, string $table): void
    {
        static::assertSame(['database' => $database, 'table' => $table], Identifier::databaseAndTable($name, 'flow'));
    }

    #[TestWith([''])]
    #[TestWith(['a.'])]
    #[TestWith(['a.b.c'])]
    #[TestWith(["a\0.b"])]
    public function test_database_and_table_refuses_another_form(string $name): void
    {
        $this->expectExceptionObject(new InvalidArgumentException(sprintf(
            '"%s" is not a ClickHouse table name. Use "table" or "database.table".',
            $name,
        )));

        Identifier::databaseAndTable($name, 'flow');
    }
}
