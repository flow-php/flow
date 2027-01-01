<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Reader;
use Flow\ETL\IO\Extractor\Split;
use Flow\ETL\IO\Extractor\SplittableExtractor;
use Flow\ETL\IO\Extractor\Statistics;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Schema;
use Generator;

final readonly class FixedSplitsExtractor implements SplittableExtractor
{
    /**
     * @param non-empty-list<Split> $splits
     */
    public function __construct(
        private Reader $reader,
        private array $splits,
    ) {}

    public function extract(Backend $backend, Criteria $criteria): Generator
    {
        yield from $this->reader->extract($backend, $criteria);
    }

    public function isRepeatable(): bool
    {
        return true;
    }

    public function reader(): Reader
    {
        return $this->reader;
    }

    public function schema(): Schema
    {
        return new Schema();
    }

    public function splits(Criteria $criteria, int $targetSplitBytes): array
    {
        return $this->splits;
    }

    public function statistics(): Statistics
    {
        return new Statistics();
    }

    public function withSchema(Schema $schema): static
    {
        return $this;
    }
}
