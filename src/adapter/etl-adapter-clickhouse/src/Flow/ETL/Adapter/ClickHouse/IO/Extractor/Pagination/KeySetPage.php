<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination;

use Flow\ETL\Foundation\Exception\RuntimeException;

use function array_key_exists;
use function array_slice;
use function count;
use function get_debug_type;
use function implode;
use function is_scalar;
use function mb_strlen;
use function mb_substr;
use function sprintf;
use function var_export;

final readonly class KeySetPage
{
    /**
     * @param list<array<string, mixed>> $rows
     * @param null|array<string, bool|float|int|string> $cursor the key of the last row, null on the last page
     * @param null|array<string, bool|float|int|string> $lookahead the key that the next page must start with
     */
    private function __construct(
        public array $rows,
        public ?array $cursor,
        public ?array $lookahead,
    ) {}

    /**
     * @param list<array<string, mixed>> $fetched at most $size + 1 rows, the last one being the lookahead
     * @param null|array<string, bool|float|int|string> $expectedHead
     *
     * @throws RuntimeException
     */
    public static function of(KeySet $keySet, array $fetched, int $size, ?array $expectedHead): self
    {
        $first = null;
        $cursor = null;
        $previous = null;
        $tie = null;

        foreach ($fetched as $index => $row) {
            $values = self::keyOf($keySet, $row);
            $first ??= $values;
            $tie ??= $values === $previous ? $values : null;

            if ($index === ($size - 1)) {
                $cursor = $values;
            }

            $previous = $values;
        }

        if ($expectedHead !== null && $first !== $expectedHead) {
            throw new RuntimeException(sprintf(
                'Pagination expected the next page to start at the key %s, but it did not. Rows changed between the '
                . 'pages. Read again, or read in one query with from_clickhouse_stream()',
                self::describe($expectedHead),
            ));
        }

        if ($tie !== null) {
            throw new RuntimeException(sprintf(
                'Pagination requires unique keys, but two rows share the key %s; add a unique column (for example the '
                . 'primary key) to the keys as the least significant key',
                self::describe($tie),
            ));
        }

        return count($fetched) <= $size
            ? new self($fetched, null, null)
            : new self(array_slice($fetched, 0, $size), $cursor, $previous);
    }

    /**
     * @param array<string, bool|float|int|string> $values
     */
    private static function describe(array $values): string
    {
        $described = [];

        foreach ($values as $column => $value) {
            $exported = var_export($value, true);
            $described[] =
                $column . ' = ' . (mb_strlen($exported) > 64 ? mb_substr($exported, 0, 64) . '…' : $exported);
        }

        return '(' . implode(', ', $described) . ')';
    }

    /**
     * @param array<string, mixed> $row
     *
     * @throws RuntimeException
     *
     * @return array<string, bool|float|int|string>
     */
    private static function keyOf(KeySet $keySet, array $row): array
    {
        $values = [];

        foreach ($keySet->keys as $key) {
            if (!array_key_exists($key->column, $row)) {
                throw new RuntimeException(sprintf('Column "%s" not found in result row for pagination', $key->column));
            }

            // @mago-expect analysis:mixed-assignment
            $value = $row[$key->column];

            if ($value === null) {
                throw new RuntimeException(sprintf(
                    'Pagination requires non-null keys, but a row has NULL in the key column(s) "%s"; filter them out with IS NOT NULL or choose non-null keys',
                    $key->column,
                ));
            }

            if (!is_scalar($value)) {
                throw new RuntimeException(sprintf(
                    'Unsupported value type "%s" in column "%s" for pagination',
                    get_debug_type($value),
                    $key->column,
                ));
            }

            $values[$key->column] = $value;
        }

        return $values;
    }
}
