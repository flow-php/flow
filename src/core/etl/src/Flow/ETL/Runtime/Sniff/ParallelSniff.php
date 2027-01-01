<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Sniff;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Exception\RemoteStepException;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\IO\Inference\Sample;
use Flow\ETL\IO\Inference\Sniffer;
use Flow\ETL\Runtime\Launcher\TaskLauncher;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\TaskSet;
use Flow\ETL\Runtime\Worker\WorkerContext;
use JsonException;

use function array_key_exists;
use function array_values;
use function count;
use function Flow\Types\DSL\type_array;
use function max;
use function min;

final readonly class ParallelSniff
{
    public function __construct(
        private TaskLauncher $launcher,
    ) {}

    /**
     * @param int<0, max> $units
     *
     * @throws RemoteStepException
     *
     * @return null|list<Sample> in unit order
     */
    public function samples(Sniffer $sniffer, int $units, Progress $progress): ?array
    {
        $capacity = $this->launcher->capacity();
        $bytes = 0;

        for ($unit = 0; $unit < $units; $unit++) {
            $bytes += $sniffer->bytes($unit);
        }

        $target = $capacity->splitBytes(max(0, $bytes), min($capacity->slots, $capacity->maxWorkers));
        $tasks = [];
        /** @var list<int> $unitOf task index => unit */
        $unitOf = [];

        for ($unit = 0; $unit < $units; $unit++) {
            foreach ($sniffer->parts($unit, $target) as $part) {
                if (!$part instanceof Describable || $part->describe() === null) {
                    return null;
                }

                try {
                    $tasks[] = Task::of(new SniffTask($part, $progress), count($tasks));
                } catch (JsonException) {
                    return null;
                }

                $unitOf[] = $unit;
            }
        }

        $set = TaskSet::of(
            $this->launcher,
            WorkerContext::readOnly($progress),
            $tasks,
            max(0, $bytes),
            'sniff',
            $progress,
        );

        if ($set === null) {
            return null;
        }

        /** @var array<int, Sample> $samples */
        $samples = [];

        foreach ($set->results() as $result) {
            $sample = Sample::fromArray(type_array()->assert($result->message['sample'] ?? null));
            $unit = $unitOf[$result->index];
            $samples[$unit] = array_key_exists($unit, $samples) ? $samples[$unit]->merge($sample) : $sample;
        }

        return array_values($samples);
    }
}
