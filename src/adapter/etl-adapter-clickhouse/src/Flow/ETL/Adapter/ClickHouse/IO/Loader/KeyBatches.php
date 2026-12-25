<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Loader;

use Flow\ClickHouse\Client\ConnectionParameters;
use Flow\ClickHouse\Client\CurlTransport;
use Flow\ClickHouse\Client\ParameterText;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;

use function array_first;
use function array_key_exists;
use function array_map;
use function array_reverse;
use function array_search;
use function array_slice;
use function array_sum;
use function count;
use function max;
use function rawurlencode;
use function sprintf;
use function strlen;

final readonly class KeyBatches
{
    private const int BRACKETS_BYTES = 6;

    private const int COMMA_BYTES = 3;

    /**
     * @param null|int<1, max> $parameterLimit bytes of one parameter, percent-encoded as in the URL, null for no limit
     * @param null|int<1, max> $urlLimit bytes of all parameters of a batch, less than the server allows, because names and settings are in the URL too, null for no limit
     */
    public function __construct(
        private ?int $parameterLimit = CurlTransport::PARAMETER_LIMIT,
        private ?int $urlLimit = 1_040_000,
    ) {}

    public static function for(ConnectionParameters $connection): self
    {
        return $connection->isHttp() ? new self() : new self(null, null);
    }

    /**
     * @param array<string, string> $types ClickHouse types by column
     * @param array<string, list<mixed>> $keys values by column
     * @param array<string, list<mixed>> $values values by column
     *
     * @throws \InvalidArgumentException
     *
     * @return list<array<string, list<mixed>>> values by column, the last row first
     */
    public function of(array $types, array $keys, array $values): array
    {
        $this->refuseNullKeys($keys);

        $rows = count(array_first($keys) ?? []);

        if ($this->parameterLimit === null && $this->urlLimit === null) {
            return $rows === 0 ? [] : [$this->batch($keys + $values, 0, $rows)];
        }

        $batches = [];
        $bytes = [];
        $start = 0;
        $text = new ParameterText('');

        for ($row = 0; $row < $rows; $row++) {
            $rowBytes = $this->rowBytes($text, $types, $keys, $values, $row);
            $next = [];

            foreach ($rowBytes as $column => $size) {
                $next[$column] = ($bytes[$column] ?? 0) + $size - self::BRACKETS_BYTES + self::COMMA_BYTES;
            }

            if (
                $bytes === []
                || ($this->parameterLimit !== null && max($next) > $this->parameterLimit)
                || ($this->urlLimit !== null && array_sum($next) > $this->urlLimit)
            ) {
                if ($bytes !== []) {
                    $batches[] = $this->batch($keys + $values, $start, $row - $start);
                    $start = $row;
                }

                $next = $rowBytes;
            }

            $bytes = $next;
        }

        if ($bytes !== []) {
            $batches[] = $this->batch($keys + $values, $start, $rows - $start);
        }

        return $batches;
    }

    /**
     * @param array<string, list<mixed>> $columns
     *
     * @return array<string, list<mixed>>
     */
    private function batch(array $columns, int $start, int $rows): array
    {
        return array_map(static fn(array $values): array => array_reverse(array_slice(
            $values,
            $start,
            $rows,
        )), $columns);
    }

    /**
     * @param array<string, list<mixed>> $keys
     *
     * @throws InvalidArgumentException
     */
    private function refuseNullKeys(array $keys): void
    {
        foreach ($keys as $column => $values) {
            $row = array_search(null, $values, true);

            if ($row !== false) {
                throw new InvalidArgumentException(sprintf(
                    'Key column "%s" has a null in row %d. ClickHouse finds no row by a null key. Remove the row before the load.',
                    $column,
                    $row + 1,
                ));
            }
        }
    }

    /**
     * @param array<string, string> $types
     * @param array<string, list<mixed>> $keys
     * @param array<string, list<mixed>> $values
     *
     * @throws \InvalidArgumentException
     *
     * @return array<string, int> the bytes of an array with this row alone
     */
    private function rowBytes(ParameterText $text, array $types, array $keys, array $values, int $row): array
    {
        $bytes = [];

        foreach ($keys + $values as $column => $columnValues) {
            $bytes[$column] = strlen(rawurlencode($text->ofType(
                // @mago-expect analysis:redundant-cast -- PHP stores a numeric string key as an int
                (string) $column,
                "Array({$types[$column]})",
                [$columnValues[$row]],
            )));

            if ($this->parameterLimit !== null && $bytes[$column] > $this->parameterLimit) {
                throw new InvalidArgumentException(sprintf(
                    array_key_exists($column, $keys)
                        ? 'A value of key column "%s" needs %d bytes in the URL. Keys go to the server as query parameters, and ClickHouse limits one parameter there to %d bytes. Use a shorter key, or the native transport: clickhouse_extension_transport().'
                        : 'A value of column "%s" needs %d bytes in the URL. An update sends values as query parameters, and ClickHouse limits one parameter there to %d bytes. Delete the rows by key and insert them again, or use the native transport: clickhouse_extension_transport().',
                    $column,
                    $bytes[$column],
                    $this->parameterLimit,
                ));
            }
        }

        if ($this->urlLimit !== null && array_sum($bytes) > $this->urlLimit) {
            throw new InvalidArgumentException(sprintf(
                'Row %d needs %d bytes in the URL for its %d columns. Keys and values go to the server as query parameters, and ClickHouse limits all parameters of one query there to about %d bytes. Load fewer columns at once, or use the native transport: clickhouse_extension_transport().',
                $row + 1,
                array_sum($bytes),
                count($bytes),
                $this->urlLimit,
            ));
        }

        return $bytes;
    }
}
