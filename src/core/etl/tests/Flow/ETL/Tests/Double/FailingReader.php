<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Reader;
use Flow\ETL\Values\Column\Backend;
use Generator;
use RuntimeException;
use SensitiveParameter;

use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_string;
use function str_ends_with;

final readonly class FailingReader implements Describable, Reader
{
    public function __construct(
        private Reader&Describable $inner,
        private int $afterBatches,
        private string $failingUri,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        $inner = $rebuild->of($data['inner'] ?? null, Reader::class);

        if (!$inner instanceof Describable) {
            throw new InvalidArgumentException('FailingReader wraps a Describable reader');
        }

        return new self(
            $inner,
            type_integer()->assert($data['after_batches'] ?? null),
            type_string()->assert($data['failing_uri'] ?? null),
        );
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, [
            'inner' => $this->inner,
            'after_batches' => $this->afterBatches,
            'failing_uri' => $this->failingUri,
        ]);
    }

    public function extract(Backend $backend, Criteria $criteria): Generator
    {
        $failing =
            $criteria->split !== null
            && str_ends_with($criteria->split->path->uri(), $this->failingUri)
            && $criteria->split->isFirst();
        $batches = 0;

        foreach ($this->inner->extract($backend, $criteria) as $rows) {
            if ($failing && $batches === $this->afterBatches) {
                throw new RuntimeException('reader failed');
            }

            $batches++;

            yield $rows;
        }
    }
}
