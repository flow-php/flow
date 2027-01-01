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
use Flow\ETL\Values\Rows;
use Generator;
use SensitiveParameter;

use function array_map;
use function Flow\ETL\DSL\array_to_rows;
use function Flow\ETL\DSL\int_schema;
use function Flow\ETL\DSL\schema;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_string;
use function iterator_to_array;
use function max;
use function range;
use function usleep;

final readonly class ReportingTask implements TaskHandler
{
    /**
     * @param int<1, max> $rows
     * @param int<0, max> $milliseconds the task stays alive after its rows were counted
     */
    public function __construct(
        private StageName $stage,
        private int $rows,
        private int $milliseconds = 0,
        private Progress $progress = new VoidProgress(),
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        $stage = StageName::from(type_string()->assert($data['stage'] ?? null));

        return new self(
            $stage,
            max(1, type_integer()->assert($data['rows'] ?? null)),
            max(0, type_integer()->assert($data['milliseconds'] ?? null)),
            $rebuild->progress($stage, $data['progress'] ?? null),
        );
    }

    /**
     * @return Generator<int, Rows>
     */
    public static function batch(int $rows): Generator
    {
        yield array_to_rows(
            array_map(static fn(int $id): array => ['id' => $id], range(1, $rows)),
            schema(int_schema('id')),
        );
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, [
            'stage' => $this->stage->value,
            'rows' => $this->rows,
            'milliseconds' => $this->milliseconds,
            'progress' => $this->progress instanceof Describable ? $this->progress : new VoidProgress(),
        ]);
    }

    public function handle(FlowContext $context, WorkerContext $launch): array
    {
        $heartbeat = $context->config->heartbeat();
        $batches = self::batch($this->rows);
        iterator_to_array(
            $heartbeat === null ? $batches : $heartbeat->reading($batches, $heartbeat->stage(StageName::read)),
            false,
        );
        $this->progress->advanced($this->rows);
        usleep($this->milliseconds * 1000);

        return ['stage' => $this->stage->value];
    }
}
