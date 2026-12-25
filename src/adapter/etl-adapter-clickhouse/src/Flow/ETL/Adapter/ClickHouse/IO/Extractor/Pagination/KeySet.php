<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination;

use Flow\ClickHouse\Sql\Identifier;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;

use function array_column;
use function array_key_exists;
use function array_keys;
use function array_map;
use function array_values;
use function implode;
use function in_array;
use function is_string;
use function preg_match;
use function rtrim;
use function sprintf;
use function str_starts_with;

final readonly class KeySet
{
    private const string NULLABLE = '/^(?:LowCardinality\()?Nullable\(/';

    private const array ORDERED_TYPES = [
        'Bool',
        'Date',
        'Date32',
        'DateTime',
        'DateTime64',
        'Decimal',
        'Enum8',
        'Enum16',
        'FixedString',
        'IPv4',
        'IPv6',
        'Int8',
        'Int16',
        'Int32',
        'Int64',
        'Int128',
        'Int256',
        'String',
        'Time',
        'Time64',
        'UInt8',
        'UInt16',
        'UInt32',
        'UInt64',
        'UInt128',
        'UInt256',
        'UUID',
    ];

    private const string PARAMETER = 'flow_key_';

    private const string RESERVED_PREFIX = 'flow_';

    /**
     * @var non-empty-list<Key>
     */
    public array $keys;

    /**
     * @throws InvalidArgumentException
     */
    public function __construct(Key ...$keys)
    {
        if ($keys === []) {
            throw new InvalidArgumentException('KeySet requires at least one key');
        }

        $this->keys = array_values($keys);
    }

    /**
     * The rows after the cursor. A comparison of tuples is shorter, but makes the server read the whole table.
     *
     * @param list<string> $placeholderTypes
     */
    public function condition(array $placeholderTypes): string
    {
        $alternatives = [];
        $equal = '';

        foreach ($this->keys as $position => $key) {
            $name = Identifier::name($key->column);
            $placeholder = '{' . self::PARAMETER . $position . ':' . $placeholderTypes[$position] . '}';
            $after = "{$name} {$key->order->comparison()} {$placeholder}";
            $alternatives[] = $equal === '' ? $after : "({$equal}{$after})";
            $equal .= "{$name} = {$placeholder} AND ";
        }

        return implode(' OR ', $alternatives);
    }

    /**
     * @param list<array{name: string, type: string}> $columns
     */
    public function nullCondition(array $columns): ?string
    {
        $types = array_column($columns, 'type', 'name');
        $conditions = [];

        foreach ($this->keys as $key) {
            if (preg_match(self::NULLABLE, $types[$key->column] ?? '') === 1) {
                $conditions[] = 'isNull(' . Identifier::name($key->column) . ')';
            }
        }

        return $conditions === [] ? null : implode(' OR ', $conditions);
    }

    public function orderBy(): string
    {
        return implode(', ', array_map(
            static fn(Key $key): string => Identifier::name($key->column) . ' ' . $key->order->value,
            $this->keys,
        ));
    }

    /**
     * @param array<string, bool|float|int|string> $cursor
     * @param list<string> $placeholderTypes
     *
     * @return array<string, bool|float|int|string>
     */
    public function parameters(array $cursor, array $placeholderTypes): array
    {
        $parameters = [];

        foreach ($this->keys as $position => $key) {
            $value = $cursor[$key->column];
            // the server refuses the Z of its own text in a parameter
            $parameters[self::PARAMETER . $position] = is_string($value)
            && str_starts_with($placeholderTypes[$position], 'DateTime')
                ? rtrim($value, 'Z')
                : $value;
        }

        return $parameters;
    }

    /**
     * @param list<array{name: string, type: string}> $columns
     *
     * @throws InvalidArgumentException
     */
    public function refuseUnorderedKeys(array $columns): void
    {
        $this->placeholderTypes($columns);
    }

    /**
     * @param list<array{name: string, type: string}> $columns
     *
     * @throws InvalidArgumentException
     *
     * @return list<string>
     */
    public function placeholderTypes(array $columns): array
    {
        $types = array_column($columns, 'type', 'name');
        $placeholderTypes = [];

        foreach ($this->keys as $key) {
            if (!array_key_exists($key->column, $types)) {
                throw new InvalidArgumentException(sprintf(
                    'Pagination key "%s" is not a column of the query. The query returns: %s.',
                    $key->column,
                    implode(', ', array_keys($types)),
                ));
            }

            $type = $types[$key->column];
            $matches = [];
            preg_match('/^(?:LowCardinality\()?(?:Nullable\()?(\w+)(?:\((\d+))?/', $type, $matches);
            $name = $matches[1] ?? '';

            if (in_array($name, ['BFloat16', 'Float32', 'Float64'], true)) {
                throw new InvalidArgumentException(sprintf(
                    'Pagination key "%s" has ClickHouse type "%s". NaN has no place in a comparison, so rows could be lost. Choose another key.',
                    $key->column,
                    $type,
                ));
            }

            if (!in_array($name, self::ORDERED_TYPES, true)) {
                throw new InvalidArgumentException(sprintf(
                    'Pagination key "%s" has ClickHouse type "%s", and Flow cannot page by it. Choose another key.',
                    $key->column,
                    $type,
                ));
            }

            $placeholderTypes[] = match ($name) {
                'DateTime' => "DateTime('UTC')",
                'DateTime64' => sprintf("DateTime64(%s, 'UTC')", $matches[2] ?? '3'),
                default => $type,
            };
        }

        return $placeholderTypes;
    }

    /**
     * @param array<string, mixed> $parameters
     *
     * @throws InvalidArgumentException
     */
    public function refuseReservedNames(array $parameters): void
    {
        foreach (array_keys($parameters) as $name) {
            if (str_starts_with($name, self::RESERVED_PREFIX)) {
                throw new InvalidArgumentException(sprintf(
                    'The parameter name "%s" is reserved for pages. Rename the parameter, names must not start with "%s".',
                    $name,
                    self::RESERVED_PREFIX,
                ));
            }
        }
    }
}
