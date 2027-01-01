<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\TaskHandler;
use Flow\ETL\Runtime\Worker\WorkerContext;
use RuntimeException;
use SensitiveParameter;

final readonly class FailingTask implements TaskHandler
{
    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self();
    }

    public function describe(): Description
    {
        return new Description(self::class, []);
    }

    public function handle(FlowContext $context, WorkerContext $launch): array
    {
        throw new RuntimeException('boom');
    }
}
