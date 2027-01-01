<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Functions\ScalarFunction;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\File\FileExtractor;
use Flow\ETL\IO\Extractor\File\FileSplit;
use Flow\ETL\IO\Extractor\Reader;
use Flow\ETL\IO\Extractor\SplittableExtractor;
use Flow\ETL\IO\Extractor\Statistics;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Schema;
use Flow\Filesystem\Path;
use Generator;

use function Flow\Types\DSL\type_instance_of;
use function max;

final class ReaderSwappedExtractor implements FileExtractor, SplittableExtractor
{
    public function __construct(
        private readonly FileExtractor&SplittableExtractor $inner,
        private readonly Reader $reader,
        private readonly int $splitBytes = 200,
    ) {}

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
        return $this->reader;
    }

    public function extract(Backend $backend, Criteria $criteria): Generator
    {
        foreach ($this->inner->splits($criteria, max(1, $this->splitBytes)) as $split) {
            yield from $this->reader->extract(
                $backend,
                $criteria->withSplit(type_instance_of(FileSplit::class)->assert($split)),
            );
        }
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
        return $this->inner->splits($criteria, $targetSplitBytes);
    }

    public function statistics(): Statistics
    {
        return $this->inner->statistics();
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
