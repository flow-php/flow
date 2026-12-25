<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

use InvalidArgumentException;

use function array_keys;
use function preg_match;
use function preg_replace;
use function sprintf;
use function str_starts_with;

/**
 * @type TableOptionsShape = array{engine?: string, order_by?: list<string>, primary_key?: list<string>, partition_by?: ?string, sample_by?: ?string, ttl?: ?string, settings?: array<string, float|int|string>, indexes?: list<string>, checks?: list<string>, projections?: list<string>, comment?: ?string}
 */
final readonly class TableOptions
{
    public ?string $comment;

    public string $engine;

    /**
     * @param string $engine with its arguments, for example "ReplacingMergeTree(version)"
     * @param list<string> $orderBy SQL expressions
     * @param list<string> $primaryKey SQL expressions, a prefix of $orderBy
     * @param array<string, float|int|string> $settings
     * @param list<string> $indexes without INDEX, for example "idx price TYPE minmax GRANULARITY 1"
     * @param list<string> $checks without CONSTRAINT, for example "positive CHECK price >= 0"
     * @param list<string> $projections without PROJECTION, for example "by_day (SELECT day, count() GROUP BY day)"
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        string $engine = 'MergeTree',
        public array $orderBy = [],
        public array $primaryKey = [],
        public ?string $partitionBy = null,
        public ?string $sampleBy = null,
        public ?string $ttl = null,
        public array $settings = [],
        public array $indexes = [],
        public array $checks = [],
        public array $projections = [],
        ?string $comment = null,
    ) {
        foreach (array_keys($settings) as $name) {
            // @mago-expect analysis:redundant-cast -- PHP turns the key "1" into an integer
            if (preg_match('/^\w+$/D', (string) $name) !== 1) {
                throw new InvalidArgumentException(sprintf(
                    '"%s" is not the name of a table setting. A name has only letters, digits and underscores, for example index_granularity.',
                    $name,
                ));
            }
        }

        $this->comment = $comment === '' ? null : $comment;
        // the server stores "MergeTree()" as "MergeTree"
        $this->engine = (string) preg_replace('/\s*\(\s*\)$/', '', $engine);
    }

    /**
     * @param TableOptionsShape $data
     */
    public static function fromArray(array $data): self
    {
        return new self(
            engine: $data['engine'] ?? 'MergeTree',
            orderBy: $data['order_by'] ?? [],
            primaryKey: $data['primary_key'] ?? [],
            partitionBy: $data['partition_by'] ?? null,
            sampleBy: $data['sample_by'] ?? null,
            ttl: $data['ttl'] ?? null,
            settings: $data['settings'] ?? [],
            indexes: $data['indexes'] ?? [],
            checks: $data['checks'] ?? [],
            projections: $data['projections'] ?? [],
            comment: $data['comment'] ?? null,
        );
    }

    public function isMergeTree(): bool
    {
        return preg_match('/^\w*MergeTree\b/', $this->engine) === 1;
    }

    public function isReplicated(): bool
    {
        return str_starts_with($this->engine, 'Replicated');
    }

    /**
     * @return TableOptionsShape
     */
    public function normalize(): array
    {
        return [
            'engine' => $this->engine,
            'order_by' => $this->orderBy,
            'primary_key' => $this->primaryKey,
            'partition_by' => $this->partitionBy,
            'sample_by' => $this->sampleBy,
            'ttl' => $this->ttl,
            'settings' => $this->settings,
            'indexes' => $this->indexes,
            'checks' => $this->checks,
            'projections' => $this->projections,
            'comment' => $this->comment,
        ];
    }

    public function withEngine(string $engine): self
    {
        return new self(
            $engine,
            $this->orderBy,
            $this->primaryKey,
            $this->partitionBy,
            $this->sampleBy,
            $this->ttl,
            $this->settings,
            $this->indexes,
            $this->checks,
            $this->projections,
            $this->comment,
        );
    }
}
