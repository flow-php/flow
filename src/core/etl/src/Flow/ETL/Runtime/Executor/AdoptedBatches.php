<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Executor;

use Flow\ETL\Foundation\Exception\CorruptedRecordException;
use Flow\ETL\Functions\Evaluation\Filter;
use Flow\ETL\Functions\ReferencedColumns;
use Flow\ETL\Functions\ScalarFunction;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Generator;

use function array_diff;

final readonly class AdoptedBatches
{
    public function __construct(
        private Backend $backend,
        private Criteria $criteria,
    ) {}

    /**
     * Every batch of $batches in the backend's storage with the columns the pushed conjuncts prove not null, a
     * corrupted record as it is; a stop ends $batches.
     *
     * @template T of CorruptedRecordException|Rows
     *
     * @param Generator<T> $batches what an extractor yields
     *
     * @return Generator<int, T, null|Signal, void>
     */
    public function of(Generator $batches): Generator
    {
        $schema = null;
        $target = null;

        foreach ($batches as $batch) {
            if ($batch instanceof Rows) {
                $batch = $batch->adoptedBy($this->backend);

                if ($this->criteria->conjuncts !== []) {
                    if ($schema === null || !$batch->schema()->isSame($schema)) {
                        $schema = $batch->schema();
                        $narrowed = Filter::bind($schema, ...$this->heldConjuncts($schema))->narrow($schema);
                        $target = $narrowed === $schema ? null : $narrowed;
                    }

                    if ($target !== null) {
                        $batch = $batch->matchTo($target, $this->backend);
                    }
                }
            }

            /** @var T $batch Rows adopted are Rows: T is kept */
            $signal = yield $batch;

            if ($signal === Signal::STOP) {
                return;
            }
        }
    }

    /**
     * @return list<ScalarFunction>
     */
    private function heldConjuncts(Schema $schema): array
    {
        $held = [];
        $referenced = new ReferencedColumns();

        foreach ($this->criteria->conjuncts as $conjunct) {
            // a source may omit the columns of a conjunct it proves for the whole file
            if (array_diff($referenced->in($conjunct)->names(), $schema->names()) === []) {
                $held[] = $conjunct;
            }
        }

        return $held;
    }
}
