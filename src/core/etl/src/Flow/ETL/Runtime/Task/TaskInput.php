<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Exception\CorruptedRecordException;
use Flow\ETL\IO\Extractor\Reader;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\Rows;
use Generator;

interface TaskInput extends Describable
{
    /**
     * @return list<string>
     */
    public function ids(): array;

    /**
     * @return Generator<int, CorruptedRecordException|Rows, null|Signal, null|array{class: string, output: string}>
     */
    public function rows(RowsStorage $storage, FlowContext $context, WorkerContext $launch): Generator;

    // the reader itself, so its corrupted records reach its reject loader; null for an input that reads buckets
    public function source(WorkerContext $launch): ?Reader;
}
