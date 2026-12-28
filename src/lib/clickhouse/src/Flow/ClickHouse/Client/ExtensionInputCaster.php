<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use Closure;
use DateTimeImmutable;
use DateTimeInterface;
use DateTimeZone;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Sql\InputColumn;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use InvalidArgumentException;
use stdClass;
use Throwable;

use function array_all;
use function array_key_exists;
use function array_keys;
use function array_map;
use function array_values;
use function count;
use function in_array;
use function is_array;
use function is_bool;
use function is_finite;
use function is_float;
use function is_string;
use function iterator_to_array;
use function ltrim;
use function min;
use function preg_match;
use function rtrim;
use function sprintf;
use function str_contains;
use function str_pad;
use function str_starts_with;
use function strlen;
use function strpbrk;
use function strtr;
use function substr;

use const STR_PAD_LEFT;

final readonly class ExtensionInputCaster
{
    /** @var array<int, Closure(mixed): mixed> */
    private array $boolRefusals;

    /** @var array<int, Closure(mixed): mixed> */
    private array $conversions;

    /** @var array<int, Closure(mixed): mixed> */
    private array $textKeyMaps;

    /**
     * @param array<int, array{name: string, type: string}> $columns by the position of the value in a row
     *
     * @throws InvalidArgumentException
     */
    public function __construct(array $columns)
    {
        $boolRefusals = [];
        $conversions = [];
        $textKeyMaps = [];
        $utc = new DateTimeZone('UTC');

        foreach ($columns as $position => ['name' => $name, 'type' => $type]) {
            if (str_contains($type, 'Geometry')) {
                throw InputColumn::geometryCannotBeWritten($name);
            }

            $carried = ExtensionResultCaster::carries($type) && !str_contains($type, 'Nothing');

            if (!$carried || str_contains($type, 'Array(Array(')) {
                throw new InvalidArgumentException(sprintf(
                    'Column "%s" has ClickHouse type "%s", which the clickhouse extension %s. Use clickhouse_curl_transport().',
                    $name,
                    $type,
                    $carried ? 'cannot write' : 'does not support',
                ));
            }

            $conversion = self::conversionOf($name, $type, $utc);

            if ($conversion === null) {
                continue;
            }

            if (preg_match('/^(?:Nullable\()?(?:Int8|U?Int(?:16|32|64|128))\)?$/D', $type) === 1) {
                $boolRefusals[$position] = $conversion;

                continue;
            }

            if (preg_match('/^Map\((?:String|UUID|LowCardinality\()/', $type) === 1) {
                $textKeyMaps[$position] = $conversion;

                continue;
            }

            $conversions[$position] = $conversion;
        }

        $this->boolRefusals = $boolRefusals;
        $this->conversions = $conversions;
        $this->textKeyMaps = $textKeyMaps;
    }

    /**
     * @param iterable<array<int, mixed>> $rows
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return list<array<int, mixed>>
     */
    public function castBlock(iterable $rows): array
    {
        $boolRefusals = $this->boolRefusals;
        $conversions = $this->conversions;

        if ($this->textKeyMaps !== []) {
            $rows = is_array($rows) ? $rows : iterator_to_array($rows, false);

            foreach ($this->textKeyMaps as $position => $conversion) {
                foreach ($rows as $row) {
                    if (
                        !is_array($row[$position])
                        || !array_all($row[$position], static fn(mixed $item, int|string $key): bool => is_string($key))
                    ) {
                        $conversions[$position] = $conversion;

                        break;
                    }
                }
            }
        }

        if ($boolRefusals === [] && $conversions === []) {
            return is_array($rows) ? array_values($rows) : iterator_to_array($rows, false);
        }

        $values = [];

        foreach ($rows as $row) {
            foreach ($boolRefusals as $position => $refusal) {
                if (is_bool($row[$position])) {
                    $refusal($row[$position]);
                }
            }

            foreach ($conversions as $position => $conversion) {
                $row[$position] = $conversion($row[$position]);
            }

            $values[] = $row;
        }

        return $values;
    }

    /**
     * @return null|Closure(mixed): mixed null for a type that the extension takes in the form of the loader
     */
    private static function conversionOf(string $column, string $type, DateTimeZone $utc): ?Closure
    {
        $type = InputColumn::underlying($type);
        $splitter = new OuterLevelSplitter();
        $parts = $splitter->nameAndArguments($type);
        $arguments = $parts['arguments'] ?? '';
        $name = $parts['name'] ?? $type;
        $precision = (int) ($splitter->atCommas($arguments)[0] ?? '0');

        return match ($name) {
            'Int8',
            'Int16',
            'Int32',
            'Int64',
            'Int128',
            'UInt16',
            'UInt32',
            'UInt64',
            'UInt128',
                => static fn(mixed $value): mixed => (
                is_bool($value)
                    ? throw QueryException::refusedValue([$column], 'a bool is no number of this column', null, null)
                    : $value
            ),
            'Decimal', 'Decimal32', 'Decimal64', 'Decimal128' => static function (mixed $value) use ($column): mixed {
                if (is_string($value) && strpbrk($value, 'eE') === false) {
                    return $value;
                }

                if (is_bool($value)) {
                    throw QueryException::refusedValue([$column], 'a bool is no number of this column', null, null);
                }

                if (!is_float($value) && !is_string($value)) {
                    return $value;
                }

                $text = (string) $value;
                $matches = [];

                if (preg_match('/^([+-]?)(\d*)\.?(\d*)[eE]([+-]?\d+)$/D', $text, $matches) !== 1) {
                    return $text;
                }

                if (ltrim($matches[2] . $matches[3], '0') === '') {
                    return '0';
                }

                $exponent = (int) $matches[4];

                if ($exponent < -100 || $exponent > 100) {
                    return $text;
                }

                $whole = $exponent < 0
                    ? str_pad($matches[2], 1 - $exponent, '0', STR_PAD_LEFT)
                    : $matches[2] . str_pad(substr($matches[3], 0, $exponent), $exponent, '0');
                $fraction = rtrim(
                    $exponent < 0 ? substr($whole, $exponent) . $matches[3] : substr($matches[3], $exponent),
                    '0',
                );
                $whole = ltrim($exponent < 0 ? substr($whole, 0, $exponent) : $whole, '0');

                return (
                    ($matches[1] === '-' ? '-' : '')
                    . ($whole === '' ? '0' : $whole)
                    . ($fraction === '' ? '' : '.' . $fraction)
                );
            },
            'Date' => static fn(mixed $value): mixed => $value instanceof DateTimeInterface
                ? InputColumn::dateText($value, InputColumn::DAY_TEXT, $utc)
                : $value,
            'Date32' => static function (mixed $value) use ($column, $utc): mixed {
                if ($value instanceof DateTimeInterface) {
                    $value = InputColumn::dateText($value, InputColumn::DAY_TEXT, $utc);
                }

                if (
                    is_string($value)
                    && preg_match('/^\d{4}-\d\d-\d\d$/D', $value) === 1
                    && ($value < '1900-01-01' || $value > '2299-12-31')
                ) {
                    throw new InvalidArgumentException(sprintf(
                        'Column "%s" has the date %s, and the clickhouse extension writes a Date32 only from 1900-01-01 to 2299-12-31. Use clickhouse_curl_transport().',
                        $column,
                        $value,
                    ));
                }

                return $value;
            },
            'Time', 'Time64' => static function (mixed $value) use ($name, $column): mixed {
                $matches = [];

                if (!is_string($value) || preg_match('/^(-?)(\d+):(\d\d):(\d\d)(\.\d+)?$/D', $value, $matches) !== 1) {
                    return $value;
                }

                if ($name === 'Time' && array_key_exists(5, $matches)) {
                    throw QueryException::refusedValue(
                        [$column],
                        sprintf('the time "%s" has a fraction, and Time holds whole seconds', $value),
                        null,
                        null,
                    );
                }

                $seconds = ((int) $matches[2] * 3_600) + ((int) $matches[3] * 60) + (int) $matches[4];

                return (
                    ($matches[1] === '-' ? -1 : 1)
                    * ($name === 'Time' ? $seconds : $seconds + (float) ($matches[5] ?? '0'))
                );
            },
            'Float32', 'Float64' => static function (mixed $value) use ($column, $name): mixed {
                // over HTTP the server takes a bool for Float64 and refuses it for Float32
                if (is_bool($value) && $name === 'Float32') {
                    throw QueryException::refusedValue([$column], 'a bool is no number of this column', null, null);
                }

                if (is_float($value) ? !is_finite($value) : in_array($value, ['nan', 'inf', '-inf'], true)) {
                    throw new InvalidArgumentException(sprintf(
                        'Column "%s" has NaN or an infinite value, which the clickhouse extension cannot write. Use clickhouse_curl_transport() and pass the text \'nan\', \'inf\' or \'-inf\'.',
                        $column,
                    ));
                }

                return $value;
            },
            'DateTime', 'DateTime64' => static function (mixed $value) use ($name, $precision, $utc): mixed {
                if (is_string($value) && strlen($value) === 19 && $value[10] === ' ') {
                    return $value;
                }

                if (!$value instanceof DateTimeInterface && !is_string($value)) {
                    return $value;
                }

                try {
                    $instant = $value instanceof DateTimeInterface ? $value : new DateTimeImmutable($value, $utc);
                } catch (Throwable) {
                    return $value;
                }

                // the server cuts the digits that the column does not hold, and the extension refuses them
                return substr(
                    strtr(InputColumn::dateText($instant, InputColumn::INSTANT_TEXT, $utc), 'T', ' '),
                    0,
                    $name === 'DateTime' || $precision === 0 ? 19 : 20 + min($precision, 6),
                );
            },
            'Nullable' => str_starts_with($arguments, 'Tuple(')
                ? self::withoutNull($column, $type, self::conversionOf($column, $arguments, $utc))
                : self::nullable(self::conversionOf($column, $arguments, $utc)),
            'LowCardinality' => self::conversionOf($column, $arguments, $utc),
            'Array' => self::each(self::conversionOf($column, $arguments, $utc)),
            'Map' => static function (mixed $value) use ($arguments): mixed {
                if ($value instanceof stdClass) {
                    $value = (array) $value;
                }

                if (!is_array($value) || preg_match('/^(?:String|UUID|LowCardinality\()/', $arguments) !== 1) {
                    return $value;
                }

                // PHP turns the key "1" into an int, and the extension takes a text key only as a pair
                return array_map(
                    static fn(int|string $key, mixed $item): array => [(string) $key, $item],
                    array_keys($value),
                    $value,
                );
            },
            'Tuple' => self::conversionOfTuple($column, $splitter->atCommas($arguments), $utc),
            default => null,
        };
    }

    /**
     * @param list<string> $elements
     *
     * @return Closure(mixed): mixed
     */
    private static function conversionOfTuple(string $column, array $elements, DateTimeZone $utc): Closure
    {
        $splitter = new OuterLevelSplitter();
        $names = [];
        $conversions = [];

        foreach ($elements as $position => $element) {
            $field = $splitter->tupleElement($element);
            $names[$position] = $field['name'] ?? $position;
            $conversions[$position] = self::conversionOf($column, $field['type'], $utc);
        }

        return static function (mixed $values) use ($names, $conversions, $column): mixed {
            if ($values instanceof stdClass) {
                $values = (array) $values;
            }

            if (!is_array($values)) {
                return $values;
            }

            if (count($values) !== count($names)) {
                throw QueryException::refusedValue(
                    [$column],
                    sprintf('a Tuple of %d elements, and the type has %d', count($values), count($names)),
                    null,
                    null,
                );
            }

            $list = [];

            foreach ($names as $position => $name) {
                $list[] = $conversions[$position] === null
                    ? $values[$name] ?? $values[$position] ?? null
                    : $conversions[$position]($values[$name] ?? $values[$position] ?? null);
            }

            return $list;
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

    /**
     * @param null|Closure(mixed): mixed $conversion
     *
     * @return Closure(mixed): mixed
     */
    private static function withoutNull(string $column, string $type, ?Closure $conversion): Closure
    {
        return static fn(mixed $value): mixed => match (true) {
            $value === null => throw new InvalidArgumentException(sprintf(
                'Column "%s" has a NULL for the type %s, which the clickhouse extension cannot write. Use clickhouse_curl_transport().',
                $column,
                $type,
            )),
            $conversion === null => $value,
            default => $conversion($value),
        };
    }
}
