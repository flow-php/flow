<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\TaskHandler;
use Flow\ETL\Runtime\Worker\WorkerContext;
use SensitiveParameter;

use function Flow\ETL\DSL\data_frame;
use function Flow\ETL\DSL\from_array;

final readonly class NestedRunTask implements TaskHandler
{
    public function __construct(
        private Progress $progress = new VoidProgress(),
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self($rebuild->progress(StageName::sort, $data['progress'] ?? null));
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, [
            'progress' => $this->progress instanceof Describable ? $this->progress : new VoidProgress(),
        ]);
    }

    public function handle(FlowContext $context, WorkerContext $launch): array
    {
        $this->progress->advanced(5);
        data_frame($context->config)->read(from_array([['id' => 1], ['id' => 2], ['id' => 3]]))->fetch();
        $this->progress->advanced(5);

        return [];
    }
}
