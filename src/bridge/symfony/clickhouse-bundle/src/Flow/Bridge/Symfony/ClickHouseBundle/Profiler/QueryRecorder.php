<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Profiler;

use BackedEnum;
use DateTimeInterface;
use Flow\ClickHouse\Exception\QueryException;
use InvalidArgumentException;
use Stringable;

use function array_any;
use function array_map;
use function array_values;
use function count;
use function is_array;
use function is_object;

final class QueryRecorder
{
    private int $failed = 0;

    /** @var array<int, RecordedQuery> by the number of the entry, the oldest first */
    private array $queries = [];

    private int $recorded = 0;

    private float $totalDurationMs = 0.0;

    /**
     * @param int $maxQueries the oldest entry is dropped first
     * @param null|int $maxQueryLength a longer statement is cut, null: no limit
     * @param null|int $maxRetainedParameters an entry with more parameters keeps none of them, null: no limit
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        public readonly bool $includeParameters = true,
        private readonly int $maxQueries = 1000,
        private readonly ?int $maxQueryLength = 1000,
        private readonly ?int $maxRetainedParameters = 100,
    ) {
        if ($maxQueries < 1) {
            throw new InvalidArgumentException('QueryRecorder::$maxQueries must be at least 1, got ' . $maxQueries);
        }

        if ($maxQueryLength !== null && $maxQueryLength < 1) {
            throw new InvalidArgumentException('QueryRecorder::$maxQueryLength must be at least 1, got '
            . $maxQueryLength);
        }

        if ($maxRetainedParameters !== null && $maxRetainedParameters < 0) {
            throw new InvalidArgumentException('QueryRecorder::$maxRetainedParameters must not be negative, got '
            . $maxRetainedParameters);
        }
    }

    public function add(RecordedQuery $query): void
    {
        $this->totalDurationMs += $query->durationMs;

        if ($query->failed) {
            $this->failed++;
        }

        $dropsParameters =
            $query->parameters !== []
            && (
                !$this->includeParameters
                || ($this->maxRetainedParameters !== null && count($query->parameters) > $this->maxRetainedParameters)
            );
        $sql = $this->maxQueryLength === null
            ? $query->sql
            : QueryException::shorten($query->sql, $this->maxQueryLength);
        $cutsStatement = $sql !== $query->sql;

        $parameters = $dropsParameters ? [] : array_map(self::storable(...), $query->parameters);

        $this->queries[$this->recorded++] = $cutsStatement || $parameters !== $query->parameters
            ? new RecordedQuery(
                $sql,
                $parameters,
                $query->durationMs,
                $query->rowCount,
                $query->failed,
                $query->error,
                $query->connection,
                $query->caller,
                $dropsParameters || self::losesValue($query->parameters),
                $cutsStatement,
            )
            : $query;

        if (count($this->queries) > $this->maxQueries) {
            unset($this->queries[$this->recorded - count($this->queries)]);
        }
    }

    private static function losesValue(mixed $value): bool
    {
        return match (true) {
            is_array($value) => array_any($value, self::losesValue(...)),
            $value instanceof DateTimeInterface => true,
            $value instanceof BackedEnum, $value instanceof Stringable => false,
            default => is_object($value),
        };
    }

    /** a profile is serialized, and an object can refuse that */
    private static function storable(mixed $value): mixed
    {
        return match (true) {
            is_array($value) => array_map(self::storable(...), $value),
            $value instanceof BackedEnum => $value->value,
            $value instanceof DateTimeInterface => $value->format('Y-m-d H:i:s.u P'),
            $value instanceof Stringable => (string) $value,
            is_object($value) => $value::class,
            default => $value,
        };
    }

    public function failedCount(): int
    {
        return $this->failed;
    }

    /**
     * @return list<RecordedQuery>
     */
    public function queries(): array
    {
        return array_values($this->queries);
    }

    /**
     * @return int with the entries that were dropped
     */
    public function recordedCount(): int
    {
        return $this->recorded;
    }

    public function reset(): void
    {
        $this->queries = [];
        $this->failed = 0;
        $this->recorded = 0;
        $this->totalDurationMs = 0.0;
    }

    public function retainedCount(): int
    {
        return count($this->queries);
    }

    /**
     * @return float with the entries that were dropped
     */
    public function totalDurationMs(): float
    {
        return $this->totalDurationMs;
    }
}
