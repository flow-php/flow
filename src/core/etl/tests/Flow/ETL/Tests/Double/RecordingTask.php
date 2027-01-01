<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\TaskHandler;
use Flow\ETL\Runtime\Worker\WorkerContext;
use SensitiveParameter;

use function file_put_contents;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_string;
use function getmypid;

use const FILE_APPEND;
use const LOCK_EX;

final readonly class RecordingTask implements TaskHandler
{
    public function __construct(
        private string $log,
        private int $index,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(type_string()->assert($data['log'] ?? null), type_integer()->assert($data['index'] ?? null));
    }

    public function describe(): ?Description
    {
        return new Description(self::class, ['log' => $this->log, 'index' => $this->index]);
    }

    public function handle(FlowContext $context, WorkerContext $launch): array
    {
        file_put_contents($this->log, $this->index . ' ' . (getmypid() ?: 0) . "\n", FILE_APPEND | LOCK_EX);

        return ['index' => $this->index];
    }
}
