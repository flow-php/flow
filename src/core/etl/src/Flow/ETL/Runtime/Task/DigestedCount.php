<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Runtime\Executor\OutputHasher;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\Metrics\DatasetHash;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Generator;
use SensitiveParameter;

final readonly class DigestedCount implements TaskOutput
{
    public function __construct(
        private OutputHasher $hasher,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self($rebuild->of($data['hasher'] ?? null, OutputHasher::class));
    }

    public function collect(
        array $written,
        TaskCounts $counts,
        RowsStorage $storage,
        Backend $backend,
        ?RunCounts $run,
    ): Generator {
        $run?->absorbOutputHash(DatasetHash::fromArray($written));

        return (
            $counts->outputRows > 0
            && (yield Rows::fromColumns(new Schema(), [], $counts->outputRows)) === Signal::STOP
        );
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, ['hasher' => $this->hasher]);
    }

    public function ids(): array
    {
        return [];
    }

    /**
     * @return array{algorithm: string, total: array{rows: int, value: string}, partitions: list<array{partitions: array<string, ?string>, hash: array{rows: int, value: string}}>}
     */
    public function write(Generator $rows, RowsStorage $storage, Backend $backend): array
    {
        foreach ($rows as $batch) {
            $this->hasher->add($batch, $backend);
        }

        return $this->hasher->hash()->normalize();
    }
}
