<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Functions\ScalarFunction;
use Flow\ETL\IO\Extractor\BatchableExtractor;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\File\FileExtractor;
use Flow\ETL\IO\Extractor\Reader;
use Flow\ETL\IO\Extractor\SplittableExtractor;
use Flow\ETL\IO\Extractor\Statistics;
use Flow\ETL\IO\Floe\FloeExtractor;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Schema;
use Flow\Filesystem\Path;
use Generator;

final class SplitCountingExtractor implements BatchableExtractor, FileExtractor, SplittableExtractor
{
    public int $splits = 0;

    /**
     * @var list<int>
     */
    public array $targetBytes = [];

    public function __construct(
        private readonly FloeExtractor $inner,
    ) {}

    public function batchSize(): int
    {
        return $this->inner->batchSize();
    }

    public function partitionSchema(): Schema
    {
        return $this->inner->partitionSchema();
    }

    public function prunes(ScalarFunction $conjunct): bool
    {
        return $this->inner->prunes($conjunct);
    }

    public function reader(): Reader
    {
        return $this->inner->reader();
    }

    public function extract(Backend $backend, Criteria $criteria): Generator
    {
        yield from $this->inner->extract($backend, $criteria);
    }

    public function schema(): Schema
    {
        return $this->inner->schema();
    }

    public function refresh(): void
    {
        $this->inner->refresh();
    }

    /**
     * @return non-empty-list<Path>
     */
    public function sources(): array
    {
        return $this->inner->sources();
    }

    public function splits(Criteria $criteria, int $targetSplitBytes): array
    {
        $this->splits++;
        $this->targetBytes[] = $targetSplitBytes;

        return $this->inner->splits($criteria, $targetSplitBytes);
    }

    public function statistics(): Statistics
    {
        return $this->inner->statistics();
    }

    public function withBatchSize(int $batchSize): static
    {
        $this->inner->withBatchSize($batchSize);

        return $this;
    }

    public function withSchema(Schema $schema): static
    {
        $this->inner->withSchema($schema);

        return $this;
    }

    public function isRepeatable(): bool
    {
        return $this->inner->isRepeatable();
    }
}
