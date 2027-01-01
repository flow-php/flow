<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\TaskHandler;
use Flow\ETL\Runtime\Worker\WorkerContext;
use SensitiveParameter;

use function fwrite;

use const STDERR;

final readonly class ExitingTask implements TaskHandler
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
        fwrite(STDERR, 'worker gave up');

        exit(3);
    }
}
