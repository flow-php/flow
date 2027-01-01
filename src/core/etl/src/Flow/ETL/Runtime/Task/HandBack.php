<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Generator;
use SensitiveParameter;

use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;

final readonly class HandBack implements TaskOutput
{
    public function __construct(
        private ?string $bucket,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(type_optional(type_string())->assert($data['bucket'] ?? null));
    }

    public function collect(
        array $written,
        TaskCounts $counts,
        RowsStorage $storage,
        Backend $backend,
        ?RunCounts $run,
    ): Generator {
        if ($this->bucket === null) {
            return (
                $counts->outputRows > 0
                && (yield Rows::fromColumns(new Schema(), [], $counts->outputRows)) === Signal::STOP
            );
        }

        $stopped = false;

        foreach ($storage->get($this->bucket) as $rows) {
            if ((yield $rows->adoptedBy($backend)) === Signal::STOP) {
                $stopped = true;

                break;
            }
        }

        $storage->remove($this->bucket);

        return $stopped;
    }

    public function describe(): ?Description
    {
        return new Description(self::class, ['bucket' => $this->bucket]);
    }

    public function ids(): array
    {
        return $this->bucket === null ? [] : [$this->bucket];
    }

    /**
     * @return array{}
     */
    public function write(Generator $rows, RowsStorage $storage, Backend $backend): array
    {
        try {
            foreach ($rows as $batch) {
                if ($this->bucket !== null) {
                    $storage->append($this->bucket, $batch);
                }
            }
        } finally {
            if ($this->bucket !== null) {
                $storage->close($this->bucket);
            }
        }

        return [];
    }
}
