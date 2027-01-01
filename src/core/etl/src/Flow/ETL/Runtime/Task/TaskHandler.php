<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Worker\WorkerContext;

interface TaskHandler extends Describable
{
    /**
     * @return array<string, mixed> JSON-encodable
     */
    public function handle(FlowContext $context, WorkerContext $launch): array;
}
