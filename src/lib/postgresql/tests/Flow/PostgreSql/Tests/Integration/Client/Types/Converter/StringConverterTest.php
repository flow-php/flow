<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Integration\Client\Types\Converter;

use Flow\PostgreSql\Client\Types\ValueType;
use Flow\PostgreSql\QueryBuilder\Schema\ColumnType;
use Flow\PostgreSql\Tests\Integration\PostgreSqlTestCase;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

use function Flow\PostgreSql\DSL\cast;
use function Flow\PostgreSql\DSL\column_type_char;
use function Flow\PostgreSql\DSL\column_type_cidr;
use function Flow\PostgreSql\DSL\column_type_custom;
use function Flow\PostgreSql\DSL\column_type_inet;
use function Flow\PostgreSql\DSL\column_type_text;
use function Flow\PostgreSql\DSL\column_type_varchar;
use function Flow\PostgreSql\DSL\literal;
use function Flow\PostgreSql\DSL\param;
use function Flow\PostgreSql\DSL\select;
use function Flow\PostgreSql\DSL\typed;
use function str_repeat;

final class StringConverterTest extends PostgreSqlTestCase
{
    /**
     * @return \Generator<string, array{string, string}>
     */
    public static function provide_char_values(): Generator
    {
        yield 'padded' => ['test', 'test      '];
        yield 'exact length' => ['1234567890', '1234567890'];
    }

    /**
     * @return \Generator<string, array{string, string}>
     */
    public static function provide_text_values(): Generator
    {
        yield 'simple string' => ['hello world', 'hello world'];
        yield 'empty string' => ['', ''];
        yield 'unicode' => ['こんにちは', 'こんにちは'];
        yield 'emoji' => ['Hello 👋 World 🌍', 'Hello 👋 World 🌍'];
        yield 'special chars' => ["O'Reilly", "O'Reilly"];
        yield 'backslash' => ['path\\to\\file', 'path\\to\\file'];
        yield 'newlines' => ["line1\nline2\nline3", "line1\nline2\nline3"];
        yield 'tabs' => ["col1\tcol2\tcol3", "col1\tcol2\tcol3"];
        yield 'quotes' => ['"quoted"', '"quoted"'];
    }

    /**
     * @return \Generator<string, array{string, string}>
     */
    public static function provide_varchar_values(): Generator
    {
        yield 'simple' => ['test', 'test'];
        yield 'max length' => [str_repeat('a', 255), str_repeat('a', 255)];
    }

    /**
     * @return \Generator<string, array{ColumnType, ValueType, string, string}>
     */
    public static function provide_typed_values(): Generator
    {
        yield 'money zero' => [column_type_custom('money'), ValueType::MONEY, '$0.00', '$0.00'];
        yield 'money positive' => [column_type_custom('money'), ValueType::MONEY, '$1,234.56', '$1,234.56'];
        yield 'money negative' => [column_type_custom('money'), ValueType::MONEY, '-$789.00', '-$789.00'];
        yield 'inet ipv4' => [column_type_inet(), ValueType::INET, '192.168.1.1', '192.168.1.1'];
        yield 'inet ipv4 with cidr' => [column_type_inet(), ValueType::INET, '192.168.1.1/24', '192.168.1.1/24'];
        yield 'inet ipv6 loopback' => [column_type_inet(), ValueType::INET, '::1', '::1'];
        yield 'inet ipv6' => [column_type_inet(), ValueType::INET, '2001:db8::1', '2001:db8::1'];
        yield 'inet ipv6 with cidr' => [column_type_inet(), ValueType::INET, '2001:db8::/32', '2001:db8::/32'];
        yield 'cidr ipv4 /8' => [column_type_cidr(), ValueType::CIDR, '10.0.0.0/8', '10.0.0.0/8'];
        yield 'cidr ipv4 /16' => [column_type_cidr(), ValueType::CIDR, '172.16.0.0/16', '172.16.0.0/16'];
        yield 'cidr ipv4 /24' => [column_type_cidr(), ValueType::CIDR, '192.168.1.0/24', '192.168.1.0/24'];
        yield 'cidr ipv6' => [column_type_cidr(), ValueType::CIDR, '2001:db8::/32', '2001:db8::/32'];
    }

    /**
     * @return \Generator<string, array{ColumnType}>
     */
    public static function provide_column_types(): Generator
    {
        yield 'text' => [column_type_text()];
        yield 'money' => [column_type_custom('money')];
        yield 'inet' => [column_type_inet()];
        yield 'cidr' => [column_type_cidr()];
    }

    #[DataProvider('provide_typed_values')]
    public function test_typed_round_trip(
        ColumnType $columnType,
        ValueType $type,
        string $input,
        string $expected,
    ): void {
        $result = $this
            ->pgsqlContext()
            ->client()
            ->fetchScalarString(select(cast(param(1), $columnType)->as('val'))->toSql(), [typed($input, $type)]);

        static::assertSame($expected, $result);
    }

    public function test_money_from_numeric(): void
    {
        $result = $this
            ->pgsqlContext()
            ->client()
            ->fetchScalarString(select(cast(literal(99.99), column_type_custom('money'))->as('val'))->toSql());

        static::assertSame('$99.99', $result);
    }

    #[DataProvider('provide_char_values')]
    public function test_char_round_trip(string $input, string $expected): void
    {
        $result = $this
            ->pgsqlContext()
            ->client()
            ->fetchScalarString(select(cast(param(1), column_type_char(10))->as('val'))->toSql(), [$input]);

        static::assertSame($expected, $result);
    }

    #[DataProvider('provide_column_types')]
    public function test_null(ColumnType $columnType): void
    {
        static::assertNull(
            $this
                ->pgsqlContext()
                ->client()
                ->fetchScalar(select(cast(literal(null), $columnType)->as('val'))->toSql()),
        );
    }

    #[DataProvider('provide_text_values')]
    public function test_text_round_trip(string $input, string $expected): void
    {
        $result = $this
            ->pgsqlContext()
            ->client()
            ->fetchScalarString(select(cast(param(1), column_type_text())->as('val'))->toSql(), [$input]);

        static::assertSame($expected, $result);
    }

    #[DataProvider('provide_varchar_values')]
    public function test_varchar_round_trip(string $input, string $expected): void
    {
        $result = $this
            ->pgsqlContext()
            ->client()
            ->fetchScalarString(select(cast(param(1), column_type_varchar(255))->as('val'))->toSql(), [$input]);

        static::assertSame($expected, $result);
    }
}
