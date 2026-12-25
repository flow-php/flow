<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\IO\Extractor;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\Transport;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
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

use function count;
use function min;

/**
 * @import-type Parameter from Transport
 */
final class ClickHouseStreamExtractor implements BatchableExtractor, Extractor
{
    private BatchSize $batchSize;

    private readonly DescribedQuery $described;

    private ?int $maximum = null;

    private ?Schema $schema = null;

    private ?Statistics $statistics = null;

    /**
     * @param array<string, Parameter> $parameters
     */
    public function __construct(
        private readonly Client $client,
        private readonly string $query,
        private readonly array $parameters = [],
    ) {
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

        $rawBatch = [];
        $yielded = 0;

        foreach ($this->client
            ->transport()
            ->stream($this->query, $this->parameters, $this->described->describedColumns())
            ->rows as $row) {
            $rawBatch[] = $row;

            if (
                count($rawBatch)
                < ($maximum === null ? $this->batchSize->size : min($this->batchSize->size, $maximum - $yielded))
            ) {
                continue;
            }

            $rows = $this->described->build($rawBatch, $schema, $backend);
            $rawBatch = [];
            $yielded += $rows->count();

            // leaving the loop closes the connection, and the server cancels the rest of the query
            if ((yield $rows) === Signal::STOP || ($maximum !== null && $yielded >= $maximum)) {
                return;
            }
        }

        if ($rawBatch !== []) {
            yield $this->described->build($rawBatch, $schema, $backend);
        }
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
