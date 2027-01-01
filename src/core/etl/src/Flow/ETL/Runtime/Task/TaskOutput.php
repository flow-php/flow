<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Generator;

interface TaskOutput extends Describable
{
    /**
     * @param array<array-key, mixed> $written what write() answered
     *
     * @return Generator<int, Rows, null|Signal, bool> true when a STOP arrived
     */
    public function collect(
        array $written,
        TaskCounts $counts,
        RowsStorage $storage,
        Backend $backend,
        ?RunCounts $run,
    ): Generator;

    /**
     * @return list<string>
     */
    public function ids(): array;

    /**
     * @param Generator<Rows> $rows
     *
     * @return array<string, mixed>
     */
    public function write(Generator $rows, RowsStorage $storage, Backend $backend): array;
}
