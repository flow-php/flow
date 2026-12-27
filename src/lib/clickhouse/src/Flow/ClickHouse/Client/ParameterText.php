<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use BackedEnum;
use DateInvalidTimeZoneException;
use DateMalformedStringException;
use DateTimeImmutable;
use DateTimeInterface;
use DateTimeZone;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use InvalidArgumentException;
use Stringable;

use function abs;
use function array_all;
use function array_combine;
use function array_diff_key;
use function array_is_list;
use function array_key_exists;
use function array_keys;
use function array_map;
use function array_slice;
use function array_unique;
use function count;
use function get_debug_type;
use function implode;
use function in_array;
use function is_array;
use function is_bool;
use function is_float;
use function is_infinite;
use function is_int;
use function is_nan;
use function is_string;
use function ltrim;
use function preg_match;
use function preg_match_all;
use function preg_replace_callback;
use function preg_split;
use function rtrim;
use function sprintf;
use function strcmp;
use function stripcslashes;
use function strlen;
use function strtolower;
use function strtoupper;
use function strtr;
use function substr;
use function trim;

use const PHP_FLOAT_MAX;
use const PREG_SET_ORDER;

final readonly class ParameterText
{
    /** the largest number that ClickHouse rounds down to the maximum of Float32 */
    private const float FLOAT32_ROUNDING_LIMIT = 3.4028235677973366E+38;

    /**
     * @var array<string, array{string, string}>
     */
    private const array INTEGER_RANGES = [
        'UInt8' => ['0', '255'],
        'UInt16' => ['0', '65535'],
        'UInt32' => ['0', '4294967295'],
        'UInt64' => ['0', '18446744073709551615'],
        'UInt128' => ['0', '340282366920938463463374607431768211455'],
        'UInt256' => ['0', '115792089237316195423570985008687907853269984665640564039457584007913129639935'],
        'Int8' => ['-128', '127'],
        'Int16' => ['-32768', '32767'],
        'Int32' => ['-2147483648', '2147483647'],
        'Int64' => ['-9223372036854775808', '9223372036854775807'],
        'Int128' => ['-170141183460469231731687303715884105728', '170141183460469231731687303715884105727'],
        'Int256' => [
            '-57896044618658097711785492504343953926634992332820282019728792003956564819968',
            '57896044618658097711785492504343953926634992332820282019728792003956564819967',
        ],
    ];

    private const string PLACEHOLDER = <<<'REGEX'
        ~
            '(?:[^'\\]++|\\.)*+'
            | "(?:[^"\\]++|\\.)*+"
            | `(?:[^`\\]++|\\.)*+`
            | --[^\n]*+
            | \#[ !][^\n]*+
            | (?<comment>/\*(?:[^*/]++|(?&comment)|\*(?!/)|/(?!\*))*+\*/)
            | \$(?<tag>\w*+)\$.*?\$\k<tag>\$
            | \{\s*+(?<name>\w++)\s*+:(?<type>(?:[^{}']++|'(?:[^'\\]++|\\.)*+')++)\}
        ~xs
        REGEX;

    private const array TYPE_ALIASES = [
        'BIGINT' => 'Int64',
        'BIGINT SIGNED' => 'Int64',
        'BIGINT UNSIGNED' => 'UInt64',
        'BINARY' => 'FixedString',
        'BINARY LARGE OBJECT' => 'String',
        'BINARY VARYING' => 'String',
        'BIT' => 'UInt64',
        'BLOB' => 'String',
        'BOOL' => 'Bool',
        'BOOLEAN' => 'Bool',
        'BYTE' => 'Int8',
        'BYTEA' => 'String',
        'CHAR' => 'String',
        'CHAR LARGE OBJECT' => 'String',
        'CHAR VARYING' => 'String',
        'CHARACTER' => 'String',
        'CHARACTER LARGE OBJECT' => 'String',
        'CHARACTER VARYING' => 'String',
        'CLOB' => 'String',
        'DEC' => 'Decimal',
        'DOUBLE' => 'Float64',
        'DOUBLE PRECISION' => 'Float64',
        'ENUM' => 'Enum',
        'FIXED' => 'Decimal',
        'FLOAT' => 'Float32',
        'GEOMETRY' => 'Geometry',
        'INET4' => 'IPv4',
        'INET6' => 'IPv6',
        'INT' => 'Int32',
        'INT SIGNED' => 'Int32',
        'INT UNSIGNED' => 'UInt32',
        'INT1' => 'Int8',
        'INT1 SIGNED' => 'Int8',
        'INT1 UNSIGNED' => 'UInt8',
        'INTEGER' => 'Int32',
        'INTEGER SIGNED' => 'Int32',
        'INTEGER UNSIGNED' => 'UInt32',
        'LONGBLOB' => 'String',
        'LONGTEXT' => 'String',
        'MEDIUMBLOB' => 'String',
        'MEDIUMINT' => 'Int32',
        'MEDIUMINT SIGNED' => 'Int32',
        'MEDIUMINT UNSIGNED' => 'UInt32',
        'MEDIUMTEXT' => 'String',
        'NATIONAL CHAR' => 'String',
        'NATIONAL CHAR VARYING' => 'String',
        'NATIONAL CHARACTER' => 'String',
        'NATIONAL CHARACTER LARGE OBJECT' => 'String',
        'NATIONAL CHARACTER VARYING' => 'String',
        'NCHAR' => 'String',
        'NCHAR LARGE OBJECT' => 'String',
        'NCHAR VARYING' => 'String',
        'NUMERIC' => 'Decimal',
        'NVARCHAR' => 'String',
        'REAL' => 'Float32',
        'SET' => 'UInt64',
        'SIGNED' => 'Int64',
        'SINGLE' => 'Float32',
        'SMALLINT' => 'Int16',
        'SMALLINT SIGNED' => 'Int16',
        'SMALLINT UNSIGNED' => 'UInt16',
        'TEXT' => 'String',
        'TIMESTAMP' => 'DateTime',
        'TINYBLOB' => 'String',
        'TINYINT' => 'Int8',
        'TINYINT SIGNED' => 'Int8',
        'TINYINT UNSIGNED' => 'UInt8',
        'TINYTEXT' => 'String',
        'UNSIGNED' => 'UInt64',
        'VARBINARY' => 'String',
        'VARCHAR' => 'String',
        'VARCHAR2' => 'String',
        'YEAR' => 'UInt16',
    ];

    /** the words before a bracket, a comma or the end: a type, or the name of a tuple field and its type */
    private const string TYPE_WORDS = <<<'REGEX'
        ~(?:'(?:[^'\\]++|\\.)*+'|`(?:[^`\\]++|\\.)*+`)(*SKIP)(*FAIL)|\b[a-z]\w*+(?:\s++[a-z]\w*+)*+(?=\s*+(?:[(),]|\z))~is
        REGEX;

    /**
     * @var array<string, list<string>>
     */
    private array $types;

    public function __construct(string $sql)
    {
        $matches = [];
        preg_match_all(self::PLACEHOLDER, $sql, $matches, PREG_SET_ORDER);
        $types = [];

        foreach ($matches as $match) {
            if (array_key_exists('type', $match)) {
                $types[$match['name']][] = $this->withoutAggregate($this->withoutAliases(trim($match['type'])));
            }
        }

        $this->types = $types;
    }

    public static function withoutName(): InvalidArgumentException
    {
        return new InvalidArgumentException(
            "A query parameter has no name. Pass each value by the name of its placeholder, for example ['a' => 5] for {a:Int32}.",
        );
    }

    /**
     * @throws InvalidArgumentException
     */
    public function of(string $name, mixed $value): string
    {
        $types = $this->types[$name] ?? [];

        return match (true) {
            $value === null => '\N',
            is_array($value) && count(array_unique($types)) === 1 && $this->isContainer($types[0]) => $this->element(
                $name,
                $types[0],
                $value,
            ),
            is_array($value) => $this->list($name, $types, $value),
            default => $this->fitting($name, $this->scalar($name, $types, $value), $this->numberTypes($types)),
        };
    }

    /**
     * @param string $type the type of the value in the target table
     *
     * @throws InvalidArgumentException
     */
    public function ofType(string $name, string $type, mixed $value): string
    {
        if ($value === null || is_array($value)) {
            $text = $this->element($name, $type, $value);

            return $value === null ? '\N' : $text;
        }

        $types = [$this->withoutWrappers($type)[0]];

        return $this->fitting($name, $this->scalar($name, $types, $value), $this->numberTypes($types));
    }

    /**
     * @throws InvalidArgumentException
     *
     * @return null|array<array-key, mixed>|string the value for the native protocol: a text, a list of texts, or the text of a Map or a Tuple
     */
    public function nativeOf(string $name, mixed $value): array|string|null
    {
        $text = $this->of($name, $value);
        $types = $this->types[$name] ?? [];

        return match (true) {
            $value === null => null,
            is_array($value) && count(array_unique($types)) === 1 && $this->isContainer($types[0])
                => $this->nativeContainer($name, $types[0], $value, $text),
            is_array($value) => $this->nativeList($name, $types, $value),
            default => $this->withoutEscapes($text),
        };
    }

    /**
     * @param array<array-key, mixed> $values
     * @param string $text the text of element() for the same values, which made every check
     *
     * @throws InvalidArgumentException
     *
     * @return array<array-key, mixed>|string
     */
    private function nativeContainer(string $name, string $type, array $values, string $text): array|string
    {
        // the extension reads the type of a list only when it has no quote and no function in it
        if (preg_match('/\b(?:Map|Tuple|Enum8|Enum16|Enum|SimpleAggregateFunction)\(/', $type) === 1) {
            return strtr($text, [
                "\\'" => "''",
                '\\\\' => '\\',
                '\t' => "\t",
                '\n' => "\n",
                '\r' => "\r",
                '\0' => "\0",
            ]);
        }

        $itemType = new OuterLevelSplitter()->nameAndArguments($this->withoutWrappers($type)[0])['arguments'] ?? '';
        $leafTypes = [$this->withoutWrappers($itemType)[0]];
        $numberTypes = $this->numberTypes($leafTypes);
        $leaves = [];

        // @mago-expect analysis:mixed-assignment -- the caller can pass any value, and scalar() refuses a wrong type
        foreach ($this->withoutKeys($name, $values) as $value) {
            $leaves[] = match (true) {
                $value === null => null,
                is_array($value) => $this->nativeContainer($name, $itemType, $value, ''),
                default => $this->withoutEscapes($this->fitting(
                    $name,
                    $this->scalar($name, $leafTypes, $value),
                    $numberTypes,
                )),
            };
        }

        return $leaves;
    }

    /**
     * @param list<string> $types
     * @param array<array-key, mixed> $values
     *
     * @throws InvalidArgumentException
     *
     * @return list<mixed>
     */
    private function nativeList(string $name, array $types, array $values): array
    {
        $numberTypes = $this->numberTypes($types);
        $leaves = [];

        // @mago-expect analysis:mixed-assignment -- the caller can pass any value, and scalar() refuses a wrong type
        foreach ($this->withoutKeys($name, $values) as $value) {
            $leaves[] = match (true) {
                $value === null => null,
                is_array($value) => $this->nativeList($name, $types, $value),
                default => $this->withoutEscapes($this->fitting(
                    $name,
                    $this->scalar($name, $types, $value),
                    $numberTypes,
                )),
            };
        }

        return $leaves;
    }

    private function withoutEscapes(string $text): string
    {
        return strtr($text, ['\\\\' => '\\', '\t' => "\t", '\n' => "\n", '\r' => "\r", '\0' => "\0"]);
    }

    /**
     * @param list<string> $types
     */
    private function date(string $name, array $types, DateTimeInterface $value): string
    {
        if ($types === []) {
            throw new InvalidArgumentException(sprintf(
                'Parameter "%s" is a date, and the query has no placeholder for it. Add one, for example {%1$s:DateTime64(6)}.',
                $name,
            ));
        }

        $texts = [];

        foreach ($types as $type) {
            $texts[] = $this->dateOfType($name, $type, $value);
        }

        if (count(array_unique($texts)) > 1) {
            throw new InvalidArgumentException(sprintf(
                'Parameter "%s" is a date, and its placeholders have the types %s, which need different texts. Use one type for all of them, or one parameter for each type.',
                $name,
                implode(', ', $types),
            ));
        }

        return $texts[0];
    }

    private function dateOfType(string $name, string $type, DateTimeInterface $value): string
    {
        return match ($this->innerType($type)) {
            'date' => $this->day($name, $value),
            'date32' => $value->format('Y-m-d'),
            'datetime', 'datetime32' => $this->seconds($name, $value),
            'datetime64' => $this->microseconds($name, $value),
            default => throw new InvalidArgumentException(sprintf(
                'Parameter "%s" is a date, and its placeholder has the type %s. A date needs a placeholder of the type Date, Date32, DateTime or DateTime64, for example {%1$s:DateTime64(6)}.',
                $name,
                $type,
            )),
        };
    }

    private function day(string $name, DateTimeInterface $value): string
    {
        $day = $value->format('Y-m-d');

        if (strlen($day) !== 10 || $day < '1970-01-01' || $day > '2149-06-06') {
            throw new InvalidArgumentException(sprintf(
                'Parameter "%s" is %s, and Date holds 1970-01-01 to 2149-06-06. Use a Date32 placeholder: {%1$s:Date32}.',
                $name,
                $day,
            ));
        }

        return $day;
    }

    /**
     * @throws InvalidArgumentException
     */
    private function element(string $name, string $type, mixed $value): string
    {
        [$type, $isNullable] = $this->withoutWrappers($type);

        if ($value === null) {
            return $isNullable
                ? 'NULL'
                : throw new InvalidArgumentException(sprintf(
                    'Parameter "%s" has a NULL, and %s holds no NULL. ClickHouse stores the default value in its place. Remove the NULL, or use Nullable(%2$s).',
                    $name,
                    $type,
                ));
        }

        $matches = [];
        $container = preg_match('/^(Array|Map|Tuple)\((.*)\)$/s', $type, $matches) === 1 ? $matches[1] : null;

        if (is_array($value) !== ($container !== null)) {
            throw new InvalidArgumentException(sprintf(
                'Parameter "%s" has a value of type %s, and the type %s does not hold it.',
                $name,
                get_debug_type($value),
                $type,
            ));
        }

        if (is_int($value) && in_array($this->innerType($type), ['enum', 'enum8', 'enum16'], true)) {
            return $this->enumName($name, $type, $value);
        }

        if (!is_array($value) && in_array($this->innerType($type), ['string', 'fixedstring'], true)) {
            return $this->quoted($this->scalar($name, [$type], $value), false);
        }

        if (!is_array($value)) {
            $text = $this->fitting($name, $this->scalar($name, [$type], $value), $this->numberTypes([$type]));

            return $this->quoted($text, $this->isNumber($value, $text, $this->numberPattern([$type])));
        }

        return match ($container) {
            'Map' => $this->map($name, new OuterLevelSplitter()->atCommas($matches[2] ?? ''), $value),
            'Tuple' => $this->tuple($name, $type, new OuterLevelSplitter()->atCommas($matches[2] ?? ''), $value),
            default => '['
                . implode(',', array_map(
                    fn(mixed $item): string => $this->element($name, $matches[2] ?? '', $item),
                    $this->withoutKeys($name, $value),
                ))
                . ']',
        };
    }

    /**
     * @param list<string> $types
     *
     * @throws InvalidArgumentException
     */
    private function finite(string $name, array $types, string $text): string
    {
        foreach ($types as $type) {
            $limit = match ($this->innerType($type)) {
                'bfloat16' => ['BFloat16', self::FLOAT32_ROUNDING_LIMIT, '3.3895314E+38'],
                'float32' => ['Float32', self::FLOAT32_ROUNDING_LIMIT, '3.4028235E+38'],
                'float64' => ['Float64', PHP_FLOAT_MAX, '1.7976931348623157E+308'],
                default => null,
            };

            // ClickHouse stores inf for a larger number, without an error
            if (
                $limit !== null
                && abs((float) $text) > $limit[1]
                && preg_match('/^-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?$/D', $text) === 1
            ) {
                throw new InvalidArgumentException(sprintf(
                    'Parameter "%s" is %s, and %s holds -%4$s to %4$s.',
                    $name,
                    $text,
                    $limit[0],
                    $limit[2],
                ));
            }
        }

        return $text;
    }

    /**
     * @param array<string, null|int> $numberTypes
     */
    private function fitting(string $name, string $text, array $numberTypes): string
    {
        foreach ($numberTypes as $type => $scale) {
            if ($scale === null) {
                $this->refuseIntegerOutside($name, $text, $type);
            } elseif ($this->fractionDigits($text) > $scale) {
                throw new InvalidArgumentException(sprintf(
                    'Parameter "%s" is %s, and %s holds %d digits after the point. Round the value first, or use a placeholder with a larger scale.',
                    $name,
                    $text,
                    $type,
                    $scale,
                ));
            }
        }

        return $text;
    }

    private function float(float $value): string
    {
        return match (true) {
            is_nan($value) => 'nan',
            is_infinite($value) => $value > 0 ? 'inf' : '-inf',
            default => sprintf('%.*H', -1, $value),
        };
    }

    private function fractionDigits(string $text): int
    {
        $matches = [];

        if (preg_match('/^-?(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/D', $text, $matches) !== 1) {
            return 0;
        }

        $fraction = $matches[2] ?? '';
        $digits = $matches[1] . $fraction;
        $significant = rtrim($digits, '0');

        return $significant === ''
            ? 0
            : strlen($fraction) - (int) ($matches[3] ?? 0) - strlen($digits) + strlen($significant);
    }

    private function holds(string $type, string $integer): bool
    {
        $negative = $integer[0] === '-';
        $digits = ltrim($integer, '-0');
        $limit = ltrim(self::INTEGER_RANGES[$type][$negative ? 0 : 1], '-0');

        return strlen($digits) === strlen($limit) ? strcmp($digits, $limit) <= 0 : strlen($digits) < strlen($limit);
    }

    private function innerType(string $type): string
    {
        $matches = [];
        preg_match('/^(?:(?:Array|Nullable|LowCardinality)\s*\(\s*)*(\w+)/i', $type, $matches);

        return strtolower($matches[1] ?? '');
    }

    /**
     * @throws InvalidArgumentException
     *
     * @return string the quoted name, as the type text has it
     */
    private function enumName(string $name, string $type, int $number): string
    {
        $elements = new OuterLevelSplitter()->atCommas(
            new OuterLevelSplitter()->nameAndArguments($type)['arguments'] ?? '',
        );
        $matches = [];

        foreach ($elements as $element) {
            if (preg_match('/^(\'.*\')\s*=\s*(-?\d+)$/Ds', $element, $matches) === 1 && (int) $matches[2] === $number) {
                return $matches[1];
            }
        }

        throw new InvalidArgumentException(sprintf(
            'Parameter "%s" is %d, and %s has no element with this number. Its elements: %s.',
            $name,
            $number,
            $type,
            implode(', ', $elements),
        ));
    }

    /**
     * @param null|non-empty-string $pattern the pattern of a number that needs no quotes
     */
    private function isNumber(mixed $value, string $text, ?string $pattern): bool
    {
        return (
            is_bool($value)
            || is_int($value)
            || is_float($value)
            || ($pattern !== null && preg_match($pattern, $text) === 1)
        );
    }

    /**
     * @throws InvalidArgumentException
     */
    private function isContainer(string $type): bool
    {
        return preg_match('/^(?:Array|Map|Tuple)\(/', $this->withoutWrappers($type)[0]) === 1;
    }

    /**
     * @param list<string> $types
     * @param array<array-key, mixed> $values
     */
    private function list(string $name, array $types, array $values): string
    {
        $values = $this->withoutKeys($name, $values);
        $number = $this->numberPattern($types);
        $numberTypes = $this->numberTypes($types);
        $texts = [];

        // @mago-expect analysis:mixed-assignment -- the caller can pass any value, and scalar() refuses a wrong type
        foreach ($values as $value) {
            if ($value === null) {
                $texts[] = 'NULL';

                continue;
            }

            if (is_array($value)) {
                $texts[] = $this->list($name, $types, $value);

                continue;
            }

            $text = $this->fitting($name, $this->scalar($name, $types, $value), $numberTypes);
            $texts[] = $this->quoted($text, $this->isNumber($value, $text, $number));
        }

        return '[' . implode(',', $texts) . ']';
    }

    /**
     * @param list<string> $types the type of the key and the type of the value
     * @param array<array-key, mixed> $values
     *
     * @throws InvalidArgumentException
     */
    private function map(string $name, array $types, array $values): string
    {
        $texts = [];

        // @mago-expect analysis:mixed-assignment -- the caller can pass any value, and scalar() refuses a wrong type
        foreach ($values as $key => $value) {
            $texts[] =
                $this->element($name, $types[0] ?? '', (string) $key)
                . ':'
                . $this->element($name, $types[1] ?? '', $value);
        }

        return '{' . implode(',', $texts) . '}';
    }

    private function microseconds(string $name, DateTimeInterface $value): string
    {
        $this->refuseYearOutside($name, (int) $this->utc($value, 'Y'), $this->utc($value, 'Y-m-d H:i:s') . ' UTC');

        $seconds = $value->getTimestamp();
        $microseconds = (int) $value->format('u');
        $negative = $seconds < 0;

        if ($negative && $microseconds > 0) {
            $seconds++;
            $microseconds = 1_000_000 - $microseconds;
        }

        if ($negative && $seconds === 0) {
            throw new InvalidArgumentException(sprintf(
                'Parameter "%s" is %s UTC, and ClickHouse loses the sign of a time in the last second before 1970-01-01 00:00:00 UTC. Write this time into the query: toDateTime64(\'%2$s\', 6, \'UTC\').',
                $name,
                $this->utc($value, 'Y-m-d H:i:s.u'),
            ));
        }

        return sprintf('%s%010d.%06d', $negative ? '-' : '', abs($seconds), $microseconds);
    }

    /**
     * @param list<string> $types
     *
     * @return null|non-empty-string
     */
    private function numberPattern(array $types): ?string
    {
        $pattern = null;

        foreach ($types as $type) {
            $typePattern = match (preg_match(
                '/^(?:(float\d+|bfloat16)|u?int\d+|decimal\d*)$/',
                $this->innerType($type),
                $matches,
            )) {
                1 => array_key_exists(1, $matches)
                    ? '/^(?:-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|nan|-?inf)$/D'
                    : '/^-?\d+(?:\.\d+)?$/D',
                default => null,
            };

            if ($typePattern === null || ($pattern !== null && $pattern !== $typePattern)) {
                return null;
            }

            $pattern = $typePattern;
        }

        return $pattern;
    }

    /**
     * @param list<string> $types
     *
     * @return array<string, null|int> the scale of each Decimal type, null for an integer type
     */
    private function numberTypes(array $types): array
    {
        $numberTypes = [];

        foreach ($types as $type) {
            preg_match(
                '/^(?:(?:Array|Nullable|LowCardinality)\s*\(\s*)*(u?int\d+|decimal(\d*)(?:\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?)(?:\s*\))*$/i',
                $type,
                $matches,
            );

            if (!array_key_exists(1, $matches)) {
                continue;
            }

            if (array_key_exists($matches[1], self::INTEGER_RANGES)) {
                $numberTypes[$matches[1]] = null;
            } elseif (array_key_exists(2, $matches)) {
                $numberTypes[$matches[1]] = (int) ($matches[2] === '' ? $matches[4] ?? 0 : $matches[3] ?? 0);
            }
        }

        return $numberTypes;
    }

    /**
     * @throws InvalidArgumentException
     */
    private function parsed(string $name, string $type, string $value): DateTimeImmutable
    {
        $zone = [];

        try {
            if (preg_match('/^\d{4}-\d{2}-\d{2}/', $value) === 1) {
                $date = new DateTimeImmutable(
                    $value,
                    $this->zone(preg_match("/'([^']+)'/", $type, $zone) === 1 ? $zone[1] : 'UTC'),
                );

                // a warning tells of a day like 2024-02-30, which ClickHouse stores as another day
                if (DateTimeImmutable::getLastErrors() === false) {
                    return $date;
                }
            }
        } catch (DateMalformedStringException) {
        }

        throw new InvalidArgumentException(sprintf(
            'Parameter "%s" is "%s", and its placeholder has the type %s. Use a DateTimeInterface, or a text that starts with a date of the form 2026-07-15.',
            $name,
            $value,
            $type,
        ));
    }

    private function quoted(string $text, bool $isNumber): string
    {
        return $isNumber ? $text : "'" . strtr($text, ["'" => "\\'"]) . "'";
    }

    private function refuseIntegerOutside(string $name, string $text, string $type): void
    {
        if (preg_match('/^-?\d+$/D', $text) !== 1 || $this->holds($type, $text)) {
            return;
        }

        [$min, $max] = self::INTEGER_RANGES[$type];
        $advice = 'No integer type of ClickHouse holds this value.';

        foreach (array_keys(self::INTEGER_RANGES) as $wider) {
            if (($wider[0] === 'U') === ($type[0] === 'U' && $text[0] !== '-') && $this->holds($wider, $text)) {
                $advice = sprintf('Use a wider placeholder type, for example {%s:%s}.', $name, $wider);

                break;
            }
        }

        throw new InvalidArgumentException(sprintf(
            'Parameter "%s" is %s, and %s holds %s to %s. %s',
            $name,
            $text,
            $type,
            $min,
            $max,
            $advice,
        ));
    }

    /**
     * @throws InvalidArgumentException
     */
    private function refuseYearOutside(string $name, int $year, string $date): void
    {
        // ClickHouse stores another date for these years, without an error
        if ($year < 1 || $year > 9999) {
            throw new InvalidArgumentException(sprintf(
                'Parameter "%s" is %s, and ClickHouse reads only the years 1 to 9999 for DateTime64.',
                $name,
                $date,
            ));
        }
    }

    /**
     * @param list<string> $types
     */
    private function scalar(string $name, array $types, mixed $value): string
    {
        $isText =
            $types !== []
            && array_all($types, fn(string $type): bool => in_array(
                $this->innerType($type),
                ['string', 'fixedstring'],
                true,
            ));

        return match (true) {
            is_bool($value) && $isText => $value ? 'true' : 'false',
            is_bool($value) => $value ? '1' : '0',
            is_int($value) => (string) $value,
            is_float($value) => $this->finite($name, $types, $this->float($value)),
            $value instanceof DateTimeInterface && $isText => $this->utc($value, 'Y-m-d\TH:i:s.uP'),
            $value instanceof DateTimeInterface => $this->date($name, $types, $value),
            $value instanceof BackedEnum => $this->text($name, $types, (string) $value->value),
            is_string($value), $value instanceof Stringable => $this->text($name, $types, (string) $value),
            default => throw new InvalidArgumentException(sprintf(
                'Parameter "%s" has a value of type %s, which has no text in ClickHouse. Use null, bool, int, float, string, DateTimeInterface, BackedEnum, Stringable or a list of them.',
                $name,
                get_debug_type($value),
            )),
        };
    }

    private function seconds(string $name, DateTimeInterface $value): string
    {
        $seconds = $value->getTimestamp();

        if ($seconds < 0 || $seconds > 4_294_967_295) {
            throw new InvalidArgumentException(sprintf(
                'Parameter "%s" is %s UTC, and DateTime holds %s UTC. Use a DateTime64 placeholder: {%1$s:DateTime64(6)}.',
                $name,
                $this->utc($value, 'Y-m-d H:i:s'),
                $seconds < 0 ? 'nothing before 1970-01-01 00:00:00' : 'at most 2106-02-07 06:28:15',
            ));
        }

        return sprintf('%010d', $seconds);
    }

    /**
     * @param list<string> $types
     *
     * @throws InvalidArgumentException
     */
    private function text(string $name, array $types, string $value): string
    {
        foreach ($types as $type) {
            match ($this->innerType($type)) {
                'date' => $this->day($name, $this->parsed($name, $type, $value)),
                'datetime', 'datetime32' => $this->seconds($name, $this->parsed($name, $type, $value)),
                'date32' => $this->parsed($name, $type, $value),
                'datetime64' => $this->refuseYearOutside(
                    $name,
                    (int) $this->parsed($name, $type, $value)->format('Y'),
                    $value,
                ),
                default => null,
            };
        }

        return strtr($this->finite($name, $types, $value), [
            '\\' => '\\\\',
            "\t" => '\t',
            "\n" => '\n',
            "\r" => '\r',
            "\0" => '\0',
        ]);
    }

    /**
     * @param list<string> $elements the type of each field, with its name when it has one
     * @param array<array-key, mixed> $values
     *
     * @throws InvalidArgumentException
     */
    private function tuple(string $name, string $type, array $elements, array $values): string
    {
        $types = [];

        foreach ($elements as $position => $element) {
            $matches = [];
            preg_match('/^(?:(`(?:[^`\\\\]|\\\\.)*`|\w+)\s+)?(\S.*)$/s', $element, $matches);
            $field = $matches[1] ?? '';
            $types[match (true) {
                $field === '' => $position,
                $field[0] === '`' => stripcslashes(substr($field, 1, -1)),
                default => $field,
            }] =
                $matches[2] ?? '';
        }

        if (array_is_list($values) && count($values) === count($types)) {
            $values = array_combine(array_keys($types), $values);
        }

        if (count($types) !== count($values) || array_diff_key($types, $values) !== []) {
            throw new InvalidArgumentException(sprintf(
                'Parameter "%s" has the fields %s, and the type %s needs %s.',
                $name,
                implode(', ', array_keys($values)),
                $type,
                implode(', ', array_keys($types)),
            ));
        }

        $texts = [];

        foreach ($types as $field => $fieldType) {
            $texts[] = $this->element($name, $fieldType, $values[$field]);
        }

        return '(' . implode(',', $texts) . ')';
    }

    private function utc(DateTimeInterface $value, string $format): string
    {
        return DateTimeImmutable::createFromInterface($value)->setTimezone(new DateTimeZone('UTC'))->format($format);
    }

    /**
     * @throws InvalidArgumentException
     */
    private function withoutAggregate(string $type): string
    {
        $matches = [];

        return preg_match('/^SimpleAggregateFunction\((.*)\)$/s', $type, $matches) === 1
            ? new OuterLevelSplitter()->atCommas($matches[1])[1] ?? ''
            : $type;
    }

    private function withoutAliases(string $type): string
    {
        return (string) preg_replace_callback(
            self::TYPE_WORDS,
            static function (array $matches): string {
                $words = (array) preg_split('/\s+/', $matches[0]);

                foreach (array_keys($words) as $first) {
                    $alias = strtoupper(implode(' ', array_slice($words, $first)));

                    if (array_key_exists($alias, self::TYPE_ALIASES)) {
                        return implode(' ', [...array_slice($words, 0, $first), self::TYPE_ALIASES[$alias]]);
                    }
                }

                return $matches[0];
            },
            $type,
        );
    }

    /**
     * @param array<array-key, mixed> $values
     *
     * @throws InvalidArgumentException
     *
     * @return list<mixed>
     */
    private function withoutKeys(string $name, array $values): array
    {
        if (!array_is_list($values)) {
            throw new InvalidArgumentException(sprintf(
                'Parameter "%s" is an array with keys, and a parameter holds only a list. Pass array_values(), or write the keys and the values as two list parameters.',
                $name,
            ));
        }

        return $values;
    }

    /**
     * @throws InvalidArgumentException
     *
     * @return array{string, bool} the type of the value, and whether it holds a NULL
     */
    private function withoutWrappers(string $type): array
    {
        $isNullable = false;
        $matches = [];
        $type = $this->withoutAggregate(trim($type));

        while (preg_match('/^(Nullable|LowCardinality)\s*\((.*)\)$/s', $type, $matches) === 1) {
            $isNullable = $isNullable || $matches[1] === 'Nullable';
            $type = trim($matches[2]);
        }

        return [$type, $isNullable];
    }

    private function zone(string $name): DateTimeZone
    {
        try {
            return new DateTimeZone($name);
        } catch (DateInvalidTimeZoneException) {
            return new DateTimeZone('UTC');
        }
    }
}
