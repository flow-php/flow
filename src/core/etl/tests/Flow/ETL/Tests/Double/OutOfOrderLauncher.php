<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Progress;
use Flow\ETL\IO\Extractor\Criteria;
use Flow\ETL\IO\Extractor\SplittableExtractor;
use Flow\ETL\IO\Inference\Sniffer;
use Flow\ETL\Planning\Physical\PhysicalPlan;
use Flow\ETL\Runtime\Executor\RunCounts;
use Flow\ETL\Runtime\FlowContext;
use Flow\ETL\Runtime\Launcher\Capacity;
use Flow\ETL\Runtime\Launcher\Launch;
use Flow\ETL\Runtime\Launcher\Launcher;
use Flow\ETL\Runtime\Launcher\TaskLauncher;
use Flow\ETL\Runtime\Launcher\WorkerReports;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Worker\ExchangeHeartbeat;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Runtime\Worker\WorkerLoop;
use Generator;
use RuntimeException;

use function array_reverse;
use function count;
use function Flow\ETL\DSL\config_builder;
use function getmypid;
use function max;
use function min;

final class OutOfOrderLauncher implements Launcher, TaskLauncher
{
    /**
     * @var list<int>
     */
    public array $published = [];

    public int $launches = 0;

    /**
     * @var list<int> the concurrency of each launch, in launch order
     */
    public array $concurrency = [];

    /**
     * @var list<WorkerContext>
     */
    public array $contexts = [];

    public bool $destroyed = false;

    /**
     * @var list<WorkerReports> the reports each launch was given, in launch order
     */
    public array $reports = [];

    /**
     * @var list<MemoryExchange> the exchange of each launch, in launch order
     */
    public array $exchanges = [];

    /**
     * @var list<non-empty-list<Task>> the tasks of each launch, in launch order
     */
    public array $tasks = [];

    public function __construct(
        private readonly Capacity $capacity,
        private readonly bool $reversed = false,
    ) {}

    public function read(
        PhysicalPlan $plan,
        SplittableExtractor $source,
        Criteria $criteria,
        FlowContext $context,
        ?RunCounts $counts = null,
    ): ?Launch {
        return null;
    }

    public function sniff(Sniffer $sniffer, int $units, Progress $progress): ?array
    {
        return null;
    }

    public function capacity(): Capacity
    {
        return $this->capacity;
    }

    public function launch(
        array $tasks,
        WorkerContext $context,
        int $concurrency,
        int $window,
        WorkerReports $reports,
    ): Generator {
        // @mago-ignore analysis:docblock-type-contradiction,redundant-condition-given-docblock-type
        if ($tasks === []) {
            throw new InvalidArgumentException('A launch needs at least one task');
        }

        $this->launches++;
        $this->concurrency[] = $concurrency;
        $this->reports[] = $reports;
        $this->destroyed = false;
        $exchange = new MemoryExchange($context);
        $this->exchanges[] = $exchange;
        $this->tasks[] = $tasks;
        $worker = new Rebuild()->object($exchange->context(), WorkerContext::class);
        $this->contexts[] = $worker;
        $builder = config_builder()->backend($worker->backend);
        // as bin/worker.php: a worker reports only when somebody listens
        $config = ($worker->heartbeatSeconds === null
            ? $builder
            : $builder->heartbeatToParent(
                new ExchangeHeartbeat($exchange, getmypid() ?: 0),
                everySeconds: $worker->heartbeatSeconds,
            ))->build();
        $reports->watch($exchange);
        $next = 0;
        $total = count($tasks);

        try {
            while ($next < $total) {
                $batch = [];

                while ($next < $total && count($batch) < min($window, $concurrency, $this->capacity->slots)) {
                    $exchange->publish($tasks[$next]);
                    $this->published[] = $tasks[$next]->index;
                    $batch[] = $tasks[$next]->index;
                    $next++;
                }

                new WorkerLoop()->run($exchange, $config, $worker, max(1, count($batch)), $this->capacity->slots);
                $reports->foldWhenDue();

                foreach ($this->reversed ? array_reverse($batch) : $batch as $index) {
                    $envelope = $exchange->result($index) ?? throw new RuntimeException('no result');

                    yield Result::fromEnvelope($index, $envelope);
                }
            }

            $exchange->close();
        } finally {
            $reports->end();
            $this->destroyed = true;
        }
    }
}
