<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Task;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\CorruptedRecordException;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\Foundation\StageName;
use Flow\ETL\Foundation\VoidProgress;
use Flow\ETL\IO\Extractor\Signal;
use Flow\ETL\IO\Loader;
use Flow\ETL\Operators\Processor;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Planning\Physical\PipelineSteps;
use Flow\ETL\Runtime\Executor\SourceCount;
use Flow\ETL\Runtime\Executor\StepRunner;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Heartbeat\HeartbeatThrottle;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Storage\RowsStorage;
use Flow\ETL\Values\Rows;
use Generator;
use SensitiveParameter;
use SplObjectStorage;

use function array_key_exists;
use function Flow\Types\DSL\type_array;
use function max;

final readonly class PipelineTask implements TaskHandler
{
    /**
     * @param PipelineSteps $steps every step Describable, a Limit only as the last
     */
    public function __construct(
        private TaskInput $input,
        private PipelineSteps $steps,
        private TaskOutput $output,
        private RowsStorage&Describable $storage,
        private Progress $read,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        $storage = $rebuild->of($data['storage'] ?? null, RowsStorage::class);

        if (!$storage instanceof Describable) {
            throw new InvalidArgumentException('A PipelineTask is rebuilt only from a Describable storage');
        }

        $steps = self::steps($rebuild, $data['steps'] ?? null);
        /** @var SplObjectStorage<Loader, Progress> $writes */
        $writes = new SplObjectStorage();

        $described = type_array()->assert($data['writes'] ?? []);

        foreach ($steps as $index => $step) {
            if ($step instanceof Loader && array_key_exists($index, $described)) {
                $writes->offsetSet($step, $rebuild->progress(StageName::write, $described[$index]));
            }
        }

        return new self(
            $rebuild->of($data['input'] ?? null, TaskInput::class),
            new PipelineSteps($steps, null, null, $writes->count() === 0 ? null : $writes),
            $rebuild->of($data['output'] ?? null, TaskOutput::class),
            $storage,
            $rebuild->progress(StageName::read, $data['read'] ?? null),
        );
    }

    /**
     * @param Generator<int, CorruptedRecordException|Rows, null|Signal, void> $batches
     *
     * @return Generator<int, CorruptedRecordException|Rows, null|Signal, void>
     */
    private static function batchesWhileBusy(Generator $batches, HeartbeatThrottle $heartbeat): Generator
    {
        foreach ($batches as $key => $batch) {
            $signal = yield $key => $batch;
            $heartbeat->busy();

            if ($signal === Signal::STOP) {
                $batches->send(Signal::STOP);

                return;
            }
        }
    }

    /**
     * @return list<Loader|Processor|Transformer>
     */
    public static function steps(Rebuild $rebuild, mixed $descriptions): array
    {
        $steps = [];

        foreach ($rebuild->all($descriptions, Describable::class) as $step) {
            if (!$step instanceof Loader && !$step instanceof Transformer && !$step instanceof Processor) {
                throw new InvalidArgumentException($step::class
                . ' is neither a Loader, a Transformer nor a Processor');
            }

            $steps[] = $step;
        }

        return $steps;
    }

    public function describe(): ?Description
    {
        $writes = [];

        foreach ($this->steps->steps as $index => $step) {
            $write = $step instanceof Loader && $this->steps->writes?->offsetExists($step)
                ? $this->steps->writes->offsetGet($step)
                : null;

            if ($write instanceof Describable) {
                $writes[$index] = $write;
            }
        }

        return Description::compose(self::class, [
            'input' => $this->input,
            'steps' => $this->steps->steps,
            'writes' => $writes,
            'output' => $this->output,
            'storage' => $this->storage,
            'read' => $this->read instanceof Describable ? $this->read : new VoidProgress(),
        ]);
    }

    /**
     * @return array{counts: array<string, mixed>, written: array<string, mixed>, read_failure: null|array{class: string, output: string}}
     */
    public function handle(FlowContext $context, WorkerContext $launch): array
    {
        $read = new SourceCount();
        $read->opened(false);
        $source = $this->input->source($launch);
        $rows = $this->input->rows($this->storage, $context, $launch);
        $sourceStarted = false;
        // a stop resumes the input under a user frame through the root; the read failure stays the input's return
        $started = new StepRunner()->started($rows, $sourceStarted);
        $heartbeat = $context->config->heartbeat();
        // bucket rows were read once already, in the wave that wrote them
        $readFromSource = match (true) {
            $heartbeat === null => $started,
            $source === null => self::batchesWhileBusy($started, $heartbeat),
            default => $heartbeat->reading($started, $this->read),
        };
        $output = new SourceCount();
        $written = $this->output->write(
            $output->count(new StepRunner()->steps($this->steps, $read->count($readFromSource), $context, $source)),
            $this->storage,
            $context->backend(),
        );
        $readFailure = $rows->valid() ? null : $rows->getReturn();

        return [
            'counts' => new TaskCounts(
                max(0, $read->rows()),
                $readFailure === null && $read->isComplete(),
                max(0, $output->rows()),
                $readFailure === null && !$read->isComplete(),
            )->normalize(),
            'written' => $written,
            'read_failure' => $readFailure,
        ];
    }
}
