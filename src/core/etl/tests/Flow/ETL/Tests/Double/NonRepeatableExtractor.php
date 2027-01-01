<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\IO\Extractor;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Statistics;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Schema;
use Generator;

final readonly class NonRepeatableExtractor implements Extractor
{
    public function __construct(
        private Extractor $inner,
    ) {}

    public function extract(Backend $backend, Criteria $criteria): Generator
    {
        yield from $this->inner->extract($backend, $criteria);
    }

    public function isRepeatable(): bool
    {
        return false;
    }

    public function schema(): Schema
    {
        return $this->inner->schema();
    }

    public function statistics(): Statistics
    {
        return $this->inner->statistics();
    }

    public function withSchema(Schema $schema): static
    {
        return new self($this->inner->withSchema($schema));
    }
}
