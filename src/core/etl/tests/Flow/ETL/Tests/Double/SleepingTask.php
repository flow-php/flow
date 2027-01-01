<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Task\TaskHandler;
use Flow\ETL\Runtime\Worker\WorkerContext;
use SensitiveParameter;

use function Flow\Types\DSL\type_integer;
use function max;
use function microtime;
use function usleep;

final readonly class SleepingTask implements TaskHandler
{
    /**
     * @param int<0, max> $milliseconds
     */
    public function __construct(
        private int $milliseconds,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(max(0, type_integer()->assert($data['milliseconds'] ?? null)));
    }

    public function describe(): Description
    {
        return new Description(self::class, ['milliseconds' => $this->milliseconds]);
    }

    public function handle(FlowContext $context, WorkerContext $launch): array
    {
        $started = microtime(true);
        usleep($this->milliseconds * 1000);

        return ['started' => $started, 'finished' => microtime(true)];
    }
}
