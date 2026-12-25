<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Extractor;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\Transport;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\Key;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\KeySetPage;
use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\Pagination;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\IO\Extractor;
use Flow\ETL\IO\Extractor\BatchableExtractor;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\IO\Extractor\Statistics;
use Flow\ETL\Values\BatchSize;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Generator;

use function array_map;
use function count;
use function implode;
use function iterator_to_array;
use function min;
use function sprintf;

/**
 * @import-type Parameter from Transport
 */
final class ClickHousePagedExtractor implements BatchableExtractor, Extractor
{
    private BatchSize $batchSize;

    private readonly DescribedQuery $described;

    private ?int $maximum = null;

    private ?Schema $schema = null;

    private ?Statistics $statistics = null;

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        private readonly Client $client,
        private readonly string $query,
        private readonly Pagination $pagination,
        private readonly array $parameters = [],
    ) {
        $pagination->keySet()->refuseReservedNames($parameters);
        $this->batchSize = new BatchSize(1_000);
        $this->described = new DescribedQuery($client, $query, $parameters, self::class);
    }

    /**
     * @return int<1, max>
     */
    public function batchSize(): int
    {
        return $this->batchSize->size;
    }

    /**
     * @return Generator<int, Rows, Signal|null, void>
     */
    public function extract(Backend $backend, Criteria $criteria): Generator
    {
        $schema = $this->schema();
        $maximum = $this->described->maximum($this->maximum, $criteria->limit);

        $columns = $this->described->columns();
        $keySet = $this->pagination->keySet();
        $keySet->refuseUnorderedKeys($columns);
        $subquery = new OuterLevelSplitter()->asSubquery($this->query);
        $nullKeys = $this->pagination->nullKeysStatement($subquery, $columns);

        if ($nullKeys !== null && $this->client->fetch($nullKeys, $this->parameters) !== null) {
            throw new RuntimeException(sprintf(
                'Pagination requires non-null keys, but a row has NULL in the key column(s) %s; filter them out with IS NOT NULL or choose non-null keys',
                implode(', ', array_map(static fn(Key $key): string => '"' . $key->column . '"', $keySet->keys)),
            ));
        }

        $page = null;
        $yielded = 0;

        do {
            $size = $maximum === null ? $this->batchSize->size : min($this->batchSize->size, $maximum - $yielded);
            $page = KeySetPage::of(
                $keySet,
                iterator_to_array(
                    $this->client
                        ->transport()
                        ->stream(
                            $this->pagination->pageStatement($subquery, $columns, $page),
                            [
                                ...$this->parameters,
                                ...$this->pagination->pageParameters($columns, $size + 1, $yielded, $page),
                            ],
                            $columns,
                        )
                        ->rows,
                    false,
                ),
                $size,
                $page?->lookahead,
            );

            if ($page->rows === []) {
                return;
            }

            $yielded += count($page->rows);

            if ((yield $this->described->build($page->rows, $schema, $backend)) === Signal::STOP) {
                return;
            }
        } while ($page->cursor !== null && ($maximum === null || $yielded < $maximum));
    }

    public function isRepeatable(): bool
    {
        return true;
    }

    public function schema(): Schema
    {
        return $this->schema ?? $this->described->schema();
    }

    public function statistics(): Statistics
    {
        return $this->statistics ??= new Statistics(rows: $this->described->rows($this->maximum));
    }

    public function withBatchSize(int $batchSize): static
    {
        $this->batchSize = new BatchSize($batchSize);

        return $this;
    }

    public function withMaximum(int $maximum): self
    {
        if ($maximum <= 0) {
            throw new InvalidArgumentException('Maximum must be greater than 0, got ' . $maximum);
        }

        $this->maximum = $maximum;
        $this->statistics = null;

        return $this;
    }

    public function withSchema(Schema $schema): static
    {
        $this->schema = $schema;

        return $this;
    }
}
