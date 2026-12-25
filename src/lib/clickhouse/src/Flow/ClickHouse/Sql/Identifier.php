<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Sql;

use InvalidArgumentException;

use function array_map;
use function count;
use function explode;
use function implode;
use function in_array;
use function preg_match;
use function sprintf;
use function str_contains;
use function strtr;

final readonly class Identifier
{
    /**
     * @param list<string> $columns the columns that the table has
     */
    public static function unknownColumn(string $table, string $column, array $columns): InvalidArgumentException
    {
        return new InvalidArgumentException(sprintf(
            'Table "%s" has no column "%s". Its columns: %s.',
            $table,
            $column,
            implode(', ', $columns),
        ));
    }

    /**
     * @throws InvalidArgumentException
     */
    public static function column(string $name, string $table): string
    {
        if ($name === '' || str_contains($name, "\0")) {
            throw new InvalidArgumentException(sprintf(
                'Column name "%s" cannot be written to ClickHouse table "%s". Rename the column before the load.',
                $name,
                $table,
            ));
        }

        return self::quote($name);
    }

    /**
     * @throws InvalidArgumentException
     */
    public static function inExpression(string $name): string
    {
        // the server reads these words as a constant, an operator or a keyword, or writes them in backticks itself
        return preg_match(
            '/^(?!(?:all|distinct|false|from|inf|infinity|nan|not|null|select|table|true)$)[a-z_]\w*$/iD',
            $name,
        ) === 1
            ? $name
            : self::name($name);
    }

    /**
     * @throws InvalidArgumentException
     */
    public static function name(string $name): string
    {
        if ($name === '' || str_contains($name, "\0")) {
            throw new InvalidArgumentException(sprintf(
                'Name "%s" cannot be used in ClickHouse. A name needs at least one character and no NUL.',
                $name,
            ));
        }

        return self::quote($name);
    }

    /**
     * @throws InvalidArgumentException
     */
    public static function table(string $name): string
    {
        return implode('.', array_map(self::quote(...), self::tableParts($name)));
    }

    /**
     * @throws InvalidArgumentException
     *
     * @return array{database: string, table: string}
     */
    public static function databaseAndTable(string $name, string $defaultDatabase): array
    {
        $parts = self::tableParts($name);

        return (
            count($parts) === 2
                ? ['database' => $parts[0], 'table' => $parts[1]]
                : ['database' => $defaultDatabase, 'table' => $parts[0]]
        );
    }

    /**
     * @throws InvalidArgumentException
     *
     * @return non-empty-list<string>
     */
    private static function tableParts(string $name): array
    {
        $parts = explode('.', $name);

        if (count($parts) > 2 || in_array('', $parts, true) || str_contains($name, "\0")) {
            throw new InvalidArgumentException(sprintf(
                '"%s" is not a ClickHouse table name. Use "table" or "database.table".',
                $name,
            ));
        }

        return $parts;
    }

    private static function quote(string $name): string
    {
        return '`' . strtr($name, StringLiteral::ESCAPES + ['`' => '\\`']) . '`';
    }
}
