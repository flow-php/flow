<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Sql;

use DateTimeImmutable;
use DateTimeInterface;
use DateTimeZone;
use InvalidArgumentException;
use stdClass;
use Throwable;

use function array_any;
use function array_map;
use function explode;
use function implode;
use function intval;
use function is_array;
use function max;
use function preg_match;
use function sprintf;
use function strlen;
use function substr;
use function trim;

final readonly class InputColumn
{
    public const string DAY_TEXT = 'Y-m-d';

    public const string INSTANT_TEXT = 'Y-m-d\TH:i:s.uP';

    public string $declaration;

    public string $expression;

    /**
     * @param string $identifier the name in quotes for SQL
     * @param string $type the type of the column in the target table
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        private string $name,
        string $identifier,
        string $type,
    ) {
        $this->declaration = $identifier . ' ' . $this->declared($type);
        $this->expression = self::cast($type, $identifier, 0);
    }

    /**
     * @return null|self::DAY_TEXT|self::INSTANT_TEXT null for a type that is no date type
     */
    public static function dateFormat(string $type): ?string
    {
        return match (self::nameAndArguments($type)[0]) {
            'Date', 'Date32' => self::DAY_TEXT,
            'DateTime', 'DateTime64' => self::INSTANT_TEXT,
            default => null,
        };
    }

    /**
     * @param self::DAY_TEXT|self::INSTANT_TEXT $format
     */
    public static function dateText(DateTimeInterface $date, string $format, DateTimeZone $utc): string
    {
        // a day keeps the calendar date of its own zone, and the text of an old zone loses the seconds of its offset
        return $format === self::DAY_TEXT
            ? $date->format($format)
            : DateTimeImmutable::createFromInterface($date)->setTimezone($utc)->format($format);
    }

    public static function geometryCannotBeWritten(string $column): InvalidArgumentException
    {
        return new InvalidArgumentException(sprintf(
            'Column "%s" has the type Geometry, and insert() cannot write it: ClickHouse stores a NULL inside a Geometry value as another value without an error. Use a column of the type Point, Ring, LineString, Polygon, MultiLineString or MultiPolygon.',
            $column,
        ));
    }

    /**
     * @throws InvalidArgumentException
     */
    public static function isNullable(string $type): bool
    {
        [$name, $arguments] = self::nameAndArguments($type);

        return match ($name) {
            'Nullable' => true,
            'LowCardinality' => self::isNullable($arguments),
            'SimpleAggregateFunction' => self::isNullable(new OuterLevelSplitter()->atCommas($arguments)[1] ?? ''),
            default => false,
        };
    }

    /**
     * @param array<int, string> $columns by the position of the value in a row
     * @param array<string, string> $types by the name of the column
     * @param iterable<array<int, mixed>> $rows after the conversion of each date object at the place of a date type
     */
    public static function misplacedDate(
        string $table,
        array $columns,
        array $types,
        iterable $rows,
        int $number = 1,
        ?Throwable $previous = null,
    ): ?InvalidArgumentException {
        foreach ($rows as $row) {
            foreach ($columns as $position => $column) {
                if (self::holdsDate($row[$position] ?? null)) {
                    return new InvalidArgumentException(
                        sprintf(
                            'Row %d for ClickHouse table "%s" has a date object in column "%s" of type %s, at a place where this type takes no date object. Format the date as a text before the insert, or use a date type at that place: Date, Date32, DateTime or DateTime64.',
                            $number,
                            $table,
                            $column,
                            $types[$column] ?? '',
                        ),
                        previous: $previous,
                    );
                }
            }

            $number++;
        }

        return null;
    }

    /**
     * @throws InvalidArgumentException when ClickHouse has no nullable form of the type
     *
     * @return string the same text for a type that holds NULL already
     */
    public static function nullableForm(string $type): string
    {
        if (self::isNullable($type)) {
            return $type;
        }

        [$name, $arguments] = self::nameAndArguments($type);

        return match ($name) {
            'Dynamic', 'Geometry', 'Variant' => $type,
            'LowCardinality' => 'LowCardinality(' . self::nullableForm($arguments) . ')',
            'SimpleAggregateFunction' => self::nullableAggregate($type, new OuterLevelSplitter()->atCommas($arguments)),
            'AggregateFunction',
            'Array',
            'LineString',
            'Map',
            'MultiLineString',
            'MultiPolygon',
            'Nested',
            'Point',
            'Polygon',
            'Ring',
            'Tuple',
                => throw new InvalidArgumentException(sprintf(
                'ClickHouse has no nullable form of the type "%s". Make the column not nullable, or use another ClickHouse type.',
                $type,
            )),
            default => "Nullable({$type})",
        };
    }

    /**
     * @throws InvalidArgumentException
     */
    private static function cast(string $type, string $value, int $depth): string
    {
        $type = self::underlying($type);
        [$name, $arguments] = self::nameAndArguments($type);

        return match ($name) {
            'LowCardinality' => self::cast($arguments, $value, $depth),
            'Nullable' => self::castOfNullable($arguments, $value, $depth),
            'Array' => self::castOfEach($arguments, $value, $depth),
            'Map' => self::castOfMap(new OuterLevelSplitter()->atCommas($arguments), $value, $depth),
            'Tuple' => self::castOfTuple($arguments, $value, $depth),
            default => self::isNumber($type)
                ? sprintf('accurateCast(%s, %s)', self::valueOrRefusal($type, $value), StringLiteral::of($type))
                : $value,
        };
    }

    /**
     * @throws InvalidArgumentException
     */
    private static function castOfEach(string $type, string $values, int $depth): string
    {
        $variable = 'v' . $depth;
        $cast = self::cast($type, $variable, $depth + 1);

        return $cast === $variable ? $values : "arrayMap({$variable} -> {$cast}, {$values})";
    }

    /**
     * @param list<string> $keyAndValue
     *
     * @throws InvalidArgumentException
     */
    private static function castOfMap(array $keyAndValue, string $value, int $depth): string
    {
        $keys = "mapKeys({$value})";
        $values = "mapValues({$value})";
        $castOfKeys = self::castOfEach($keyAndValue[0], $keys, $depth);
        $castOfValues = self::castOfEach($keyAndValue[1], $values, $depth);

        return $castOfKeys === $keys && $castOfValues === $values
            ? $value
            : "mapFromArrays({$castOfKeys}, {$castOfValues})";
    }

    /**
     * @throws InvalidArgumentException
     */
    private static function castOfNullable(string $type, string $value, int $depth): string
    {
        // ClickHouse runs the cast for a NULL too, so a number needs a text that every number type can hold
        $cast = self::isNumber($type)
            ? self::cast($type, "ifNull({$value}, '0')", $depth)
            : self::cast($type, $value, $depth);

        return $cast === $value ? $value : "if(isNull({$value}), NULL, {$cast})";
    }

    /**
     * @throws InvalidArgumentException
     */
    private static function castOfTuple(string $elements, string $value, int $depth): string
    {
        $casts = [];
        $changed = false;

        foreach (new OuterLevelSplitter()->atCommas($elements) as $position => $element) {
            $item = sprintf('tupleElement(%s, %d)', $value, $position + 1);
            $cast = self::cast(new OuterLevelSplitter()->tupleElement($element)['type'], $item, $depth);
            $changed = $changed || $cast !== $item;
            $casts[] = $cast;
        }

        return $changed ? 'tuple(' . implode(', ', $casts) . ')' : $value;
    }

    /**
     * @throws InvalidArgumentException
     */
    public static function underlying(string $type): string
    {
        [$name, $arguments] = self::nameAndArguments($type);

        return match ($name) {
            'SimpleAggregateFunction' => new OuterLevelSplitter()->atCommas($arguments)[1],
            'Nested' => "Array(Tuple({$arguments}))",
            'Point' => 'Tuple(Float64, Float64)',
            'LineString', 'Ring' => 'Array(Point)',
            'MultiLineString', 'Polygon' => 'Array(Ring)',
            'MultiPolygon' => 'Array(Polygon)',
            default => $type,
        };
    }

    private static function valueOrRefusal(string $type, string $value): string
    {
        [$name, $arguments] = self::nameAndArguments($type);
        $refused = sprintf("concat('not a value of %s: ', %s)", $type, $value);

        return match ($name) {
            // the type of a flag before ClickHouse had Bool
            'UInt8' => "transform({$value}, ['true', 'false'], ['1', '0'], {$value})",
            'Int128',
            'Int256',
            'UInt128',
            'UInt256',
                => "if(toString(to{$name}OrZero({$value})) = {$value}, {$value}, {$refused})",
            'BFloat16',
            'Float32',
                => "if(isInfinite(to{$name}OrZero({$value})) AND NOT match({$value}, '(?i)inf'), {$refused}, {$value})",
            'Decimal' => "multiIf(match({$value}, '^[-+]?0+(\\\\.0*)?[eE][-+]?[0-9]+$'), '0', "
                . self::fitsDecimal($arguments, $value)
                . ", {$value}, {$refused})",
            default => $value,
        };
    }

    /**
     * @throws InvalidArgumentException
     */
    private function declared(string $type): string
    {
        $type = self::underlying($type);

        if (self::isNumber($type)) {
            return 'Nullable(String)';
        }

        [$name, $arguments] = self::nameAndArguments($type);

        return match ($name) {
            'Nullable' => self::nameAndArguments(self::underlying($arguments))[0] === 'Tuple'
                ? 'Nullable(' . $this->declared($arguments) . ')'
                : $type,
            'Array' => 'Array(' . $this->declared($arguments) . ')',
            'Map' => $this->declaredMap(new OuterLevelSplitter()->atCommas($arguments)),
            'Tuple' => 'Tuple('
                . implode(', ', array_map($this->declaredElement(...), new OuterLevelSplitter()->atCommas($arguments)))
                . ')',
            'Geometry' => throw self::geometryCannotBeWritten($this->name),
            'AggregateFunction' => $type,
            default => self::nullableForm($type),
        };
    }

    /**
     * @throws InvalidArgumentException
     */
    private function declaredElement(string $element): string
    {
        $type = new OuterLevelSplitter()->tupleElement($element)['type'];

        return trim(substr($element, 0, strlen($element) - strlen($type)) . $this->declared($type));
    }

    /**
     * @param list<string> $keyAndValue
     *
     * @throws InvalidArgumentException
     */
    private function declaredMap(array $keyAndValue): string
    {
        return sprintf(
            'Map(%s, %s)',
            self::isNumber($keyAndValue[0]) ? 'String' : $keyAndValue[0],
            $this->declared($keyAndValue[1]),
        );
    }

    private static function fitsDecimal(string $precisionAndScale, string $value): string
    {
        [$precision, $scale] = array_map(intval(...), explode(',', $precisionAndScale));
        $integerDigits = $precision - $scale;
        $digits = "replaceOne({$value}, '.', '')";
        $fraction = "length(extract({$value}, '\\\\.([0-9]*)'))";
        $exponent = "toInt32OrZero(extract({$value}, '[eE]\\\\+?(-?[0-9]+)$'))";

        return (
            sprintf(
                "match(%s, '^[-+]?0*[0-9]{%d,%d}(\\\\.[0-9]{0,%d}0*)?$')",
                $value,
                $integerDigits > 0 ? 1 : 0,
                max($integerDigits, 1),
                $scale,
            )
            . " OR match({$value}, '^[-+]?[0-9]+(\\\\.[0-9]*)?[eE][-+]?[0-9]{1,4}$')"
            . " AND {$fraction} - length(extract({$digits}, '(0*)[eE]')) - {$exponent} <= {$scale}"
            . " AND length(extract({$digits}, '^[-+]?0*([0-9]*)')) - {$fraction} + {$exponent} <= {$integerDigits}"
        );
    }

    private static function isNumber(string $type): bool
    {
        return (
            preg_match(
                '/^(?:LowCardinality\(|Nullable\()*(?:U?Int(?:8|16|32|64|128|256)|Decimal|Float32|BFloat16)\b/',
                $type,
            ) === 1
        );
    }

    private static function holdsDate(mixed $value): bool
    {
        return (
            $value instanceof DateTimeInterface
            || (is_array($value) || $value instanceof stdClass)
            && array_any((array) $value, static fn(mixed $item): bool => self::holdsDate($item))
        );
    }

    /**
     * @return array{string, string}
     */
    private static function nameAndArguments(string $type): array
    {
        $parts = new OuterLevelSplitter()->nameAndArguments($type);

        return [$parts['name'] ?? $type, trim($parts['arguments'] ?? '')];
    }

    /**
     * @param list<string> $functionAndType
     *
     * @throws InvalidArgumentException
     */
    private static function nullableAggregate(string $type, array $functionAndType): string
    {
        $value = $functionAndType[1] ?? '';
        $nullable = self::nullableForm($value);

        return $nullable === $value ? $type : "SimpleAggregateFunction({$functionAndType[0]}, {$nullable})";
    }
}
