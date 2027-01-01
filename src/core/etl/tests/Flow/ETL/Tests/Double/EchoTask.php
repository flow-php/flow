<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\TaskHandler;
use Flow\ETL\Runtime\Worker\WorkerContext;
use SensitiveParameter;

use function Flow\Types\DSL\type_string;
use function getmypid;

final readonly class EchoTask implements TaskHandler
{
    public function __construct(
        private string $value,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(type_string()->assert($data['value'] ?? null));
    }

    public function describe(): Description
    {
        return new Description(self::class, ['value' => $this->value]);
    }

    public function handle(FlowContext $context, WorkerContext $launch): array
    {
        return ['value' => $this->value, 'pid' => getmypid()];
    }
}
