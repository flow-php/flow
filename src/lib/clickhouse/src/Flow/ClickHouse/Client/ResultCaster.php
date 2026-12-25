<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use Closure;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use InvalidArgumentException;

use function array_keys;
use function array_map;
use function floatval;
use function is_array;

use const INF;
use const NAN;

final readonly class ResultCaster
{
    /** @var array<array-key, Closure(mixed): mixed> */
    private array $casts;

    /**
     * @param list<array{name: string, type: string}> $columns
     *
     * @throws InvalidArgumentException
     */
    public function __construct(array $columns)
    {
        $casts = [];

        foreach ($columns as $column) {
            $cast = self::castOf($column['type']);

            if ($cast !== null) {
                $casts[$column['name']] = $cast;
            }
        }

        $this->casts = $casts;
    }

    /**
     * @param array<array-key, mixed> $row
     *
     * @return array<array-key, mixed>
     */
    public function cast(array $row): array
    {
        foreach ($this->casts as $name => $cast) {
            $row[$name] = $cast($row[$name]);
        }

        return $row;
    }

    /**
     * @throws InvalidArgumentException
     *
     * @return null|Closure(mixed): mixed null for a type whose values stay as they are
     */
    private static function castOf(string $type): ?Closure
    {
        $parts = new OuterLevelSplitter()->nameAndArguments($type);
        $arguments = $parts['arguments'] ?? '';

        return match ($parts['name'] ?? $type) {
            'Int64' => static fn(mixed $value): ?int => $value === null ? null : (int) $value,
            'Float32', 'Float64' => static fn(mixed $value): ?float => match ($value) {
                null => null,
                'nan' => NAN,
                'inf' => INF,
                '-inf' => -INF,
                default => floatval($value),
            },
            'Nullable', 'LowCardinality' => self::castOf($arguments),
            'Array' => self::castOfEach(self::castOf($arguments)),
            'Map' => self::castOfEach(self::castOf(new OuterLevelSplitter()->atCommas($arguments)[1])),
            'Tuple' => self::castOfTuple(new OuterLevelSplitter()->atCommas($arguments)),
            'Nested' => self::castOfEach(self::castOfTuple(new OuterLevelSplitter()->atCommas($arguments))),
            'SimpleAggregateFunction' => self::castOf(new OuterLevelSplitter()->atCommas($arguments)[1]),
            default => null,
        };
    }

    /**
     * @param null|Closure(mixed): mixed $cast
     *
     * @return null|Closure(mixed): mixed
     */
    private static function castOfEach(?Closure $cast): ?Closure
    {
        if ($cast === null) {
            return null;
        }

        return static fn(mixed $values): mixed => is_array($values) ? array_map($cast, $values) : $values;
    }

    /**
     * @param list<string> $elements "type" or "name type"
     *
     * @throws InvalidArgumentException
     *
     * @return null|Closure(mixed): mixed
     */
    private static function castOfTuple(array $elements): ?Closure
    {
        $casts = [];

        foreach ($elements as $position => $element) {
            $cast = self::castOf(new OuterLevelSplitter()->tupleElement($element)['type']);

            if ($cast !== null) {
                $casts[$position] = $cast;
            }
        }

        if ($casts === []) {
            return null;
        }

        return static function (mixed $values) use ($casts): mixed {
            if (!is_array($values)) {
                return $values;
            }

            $keys = array_keys($values);

            foreach ($casts as $position => $cast) {
                $values[$keys[$position]] = $cast($values[$keys[$position]]);
            }

            return $values;
        };
    }
}
