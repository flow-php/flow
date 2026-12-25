<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use Closure;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use InvalidArgumentException;

use function abs;
use function array_all;
use function array_combine;
use function array_map;
use function count;
use function floor;
use function in_array;
use function is_array;
use function is_finite;
use function is_float;
use function is_string;
use function log10;
use function pack;
use function preg_match;
use function round;
use function rtrim;
use function sprintf;
use function str_contains;
use function substr_replace;

final readonly class ExtensionResultCaster
{
    public const array CARRIED_TYPES = [
        'Bool',
        'Date',
        'Date32',
        'DateTime',
        'DateTime64',
        'Decimal32',
        'Decimal64',
        'Decimal128',
        'Enum8',
        'Enum16',
        'FixedString',
        'Float32',
        'Float64',
        'IPv4',
        'IPv6',
        'Int8',
        'Int16',
        'Int32',
        'Int64',
        'Int128',
        'MultiPolygon',
        'Nothing',
        'Point',
        'Polygon',
        'Ring',
        'String',
        'Time',
        'Time64',
        'UInt8',
        'UInt16',
        'UInt32',
        'UInt64',
        'UInt128',
        'UUID',
    ];

    private const array MAP_KEY_TYPES = [
        'String',
        'UUID',
        'Int8',
        'Int16',
        'Int32',
        'Int64',
        'UInt8',
        'UInt16',
        'UInt32',
        'UInt64',
    ];

    private const array MAP_VALUE_TYPES = [...self::MAP_KEY_TYPES, 'Float32', 'Float64'];

    /** @var array<string, Closure(mixed): mixed> */
    private array $conversions;

    /** @var list<string> */
    private array $dateTimeColumns;

    /** @var list<string> */
    private array $decimalColumns;

    /** @var list<string> */
    private array $textColumns;

    /**
     * @param list<array{name: string, type: string}> $columns
     *
     * @throws InvalidArgumentException
     */
    public function __construct(array $columns)
    {
        $conversions = [];
        $topLevel = ['text' => [], 'decimal' => [], 'dateTime' => []];

        foreach ($columns as $column) {
            if (!self::carries($column['type'])) {
                throw new InvalidArgumentException(sprintf(
                    'Column "%s" has ClickHouse type "%s", which the clickhouse extension does not support. Cast the column in the query, or use clickhouse_curl_transport().',
                    $column['name'],
                    $column['type'],
                ));
            }

            $kind = match (new OuterLevelSplitter()->nameAndArguments($column['type'])['name'] ?? '') {
                'UInt64' => 'text',
                'DateTime', 'DateTime64' => 'dateTime',
                'Decimal', 'Decimal32', 'Decimal64', 'Decimal128' => 'decimal',
                default => null,
            };

            if ($kind === null) {
                $conversion = self::conversionOf($column['type']);

                if ($conversion !== null) {
                    $conversions[$column['name']] = $conversion;
                }

                continue;
            }

            if ($kind !== 'decimal' || preg_match('/(?:^|[(,]\s*)0\)$/D', $column['type']) !== 1) {
                $topLevel[$kind][] = $column['name'];
            }
        }

        $this->conversions = $conversions;
        $this->textColumns = $topLevel['text'];
        $this->decimalColumns = $topLevel['decimal'];
        $this->dateTimeColumns = $topLevel['dateTime'];
    }

    public static function carries(string $type): bool
    {
        $splitter = new OuterLevelSplitter();
        $parts = $splitter->nameAndArguments($type);
        $elements = $splitter->atCommas($parts['arguments'] ?? '');

        return match ($parts['name'] ?? $type) {
            'Decimal' => (int) ($elements[0] ?? 0) <= 38,
            'Nullable', 'Array' => self::carries($parts['arguments'] ?? ''),
            'LowCardinality' => in_array(
                $splitter->nameAndArguments($parts['arguments'] ?? '')['name'] ?? '',
                ['String', 'FixedString'],
                true,
            )
                || ($parts['arguments'] ?? '') === 'Nullable(String)',
            'Map' => in_array($elements[0] ?? '', self::MAP_KEY_TYPES, true)
                && in_array($elements[1] ?? '', self::MAP_VALUE_TYPES, true),
            'Tuple' => array_all($elements, static fn(string $element): bool => self::carries(
                $splitter->tupleElement($element)['type'],
            )),
            'SimpleAggregateFunction' => self::carries($elements[1] ?? ''),
            default => in_array($parts['name'] ?? $type, self::CARRIED_TYPES, true),
        };
    }

    /**
     * @param list<array<string, mixed>> $rows
     *
     * @return list<array<string, mixed>>
     */
    public function castBlock(array $rows): array
    {
        if (
            $this->conversions === []
            && $this->textColumns === []
            && $this->decimalColumns === []
            && $this->dateTimeColumns === []
        ) {
            return $rows;
        }

        foreach ($rows as $position => $row) {
            foreach ($this->textColumns as $name) {
                $row[$name] = (string) $row[$name];
            }

            foreach ($this->decimalColumns as $name) {
                $row[$name] = rtrim(rtrim((string) $row[$name], '0'), '.');
            }

            foreach ($this->dateTimeColumns as $name) {
                $row[$name] = substr_replace((string) $row[$name], 'T', 10, 1) . 'Z';
            }

            foreach ($this->conversions as $name => $conversion) {
                $row[$name] = $conversion($row[$name]);
            }

            $rows[$position] = $row;
        }

        return $rows;
    }

    /**
     * @return null|Closure(mixed): mixed null for a type that arrives in the form of the HTTP transport
     */
    private static function conversionOf(string $type): ?Closure
    {
        $splitter = new OuterLevelSplitter();
        $parts = $splitter->nameAndArguments($type);
        $arguments = $parts['arguments'] ?? '';

        return match ($parts['name'] ?? $type) {
            'UInt64' => static fn(mixed $value): string => (string) $value,
            'Decimal', 'Decimal32', 'Decimal64', 'Decimal128' => static fn(mixed $value): mixed => is_string($value)
                && str_contains($value, '.')
                    ? rtrim(rtrim($value, '0'), '.')
                    : $value,
            'Float32' => static function (mixed $value): mixed {
                if (!is_float($value) || !is_finite($value) || $value === 0.0) {
                    return $value;
                }

                $digitsBeforePoint = (int) floor(log10(abs($value))) + 1;

                foreach ([6, 7, 8] as $digits) {
                    if (pack('g', round($value, $digits - $digitsBeforePoint)) === pack('g', $value)) {
                        return round($value, $digits - $digitsBeforePoint);
                    }
                }

                return round($value, 9 - $digitsBeforePoint);
            },
            'DateTime', 'DateTime64' => static function (mixed $value): mixed {
                if (!is_string($value)) {
                    return $value;
                }

                $value[10] = 'T';

                return $value . 'Z';
            },
            'Nullable' => self::nullable(self::conversionOf($arguments)),
            'LowCardinality' => self::conversionOf($arguments),
            'Array' => self::each(self::conversionOf($arguments)),
            'Map' => self::each(self::conversionOf($splitter->atCommas($arguments)[1] ?? '')),
            'SimpleAggregateFunction' => self::conversionOf($splitter->atCommas($arguments)[1] ?? ''),
            'Tuple' => self::conversionOfTuple($splitter->atCommas($arguments)),
            default => null,
        };
    }

    /**
     * @param list<string> $elements
     *
     * @return null|Closure(mixed): mixed
     */
    private static function conversionOfTuple(array $elements): ?Closure
    {
        $splitter = new OuterLevelSplitter();
        $names = [];
        $conversions = [];

        foreach ($elements as $position => $element) {
            $field = $splitter->tupleElement($element);
            $conversion = self::conversionOf($field['type']);

            if ($field['name'] !== null) {
                $names[] = $field['name'];
            }

            if ($conversion !== null) {
                $conversions[$position] = $conversion;
            }
        }

        if ($conversions === [] && $names === []) {
            return null;
        }

        return static function (mixed $values) use ($names, $conversions): mixed {
            if (!is_array($values)) {
                return $values;
            }

            foreach ($conversions as $position => $conversion) {
                $values[$position] = $conversion($values[$position] ?? null);
            }

            return count($names) === count($values) ? array_combine($names, $values) : $values;
        };
    }

    /**
     * @param null|Closure(mixed): mixed $conversion
     *
     * @return null|Closure(mixed): mixed
     */
    private static function each(?Closure $conversion): ?Closure
    {
        return $conversion === null
            ? null
            : static fn(mixed $values): mixed => is_array($values) ? array_map($conversion, $values) : $values;
    }

    /**
     * @param null|Closure(mixed): mixed $conversion
     *
     * @return null|Closure(mixed): mixed
     */
    private static function nullable(?Closure $conversion): ?Closure
    {
        return $conversion === null
            ? null
            : static fn(mixed $value): mixed => $value === null ? null : $conversion($value);
    }
}
