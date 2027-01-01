<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Runtime\ErrorHandler\ThrowError;
use Flow\ETL\Runtime\Exchange\Claim;
use Flow\ETL\Runtime\Exchange\Exchange;
use Flow\ETL\Runtime\Task\Task;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Values\Column\AdaptiveBackend;
use RuntimeException;

use function array_key_exists;
use function array_keys;
use function count;
use function min;
use function spl_object_id;
use function sprintf;

final class MemoryExchange implements Exchange
{
    public bool $failReports = false;

    public int $reportReads = 0;

    /**
     * @var array<int, string>
     */
    public array $published = [];

    /**
     * @var array<int, int> index => owner
     */
    public array $running = [];

    /**
     * @var array<int, string>
     */
    public array $results = [];

    /**
     * @var array<int, string> pid => last report
     */
    public array $reports = [];

    private bool $closed = false;

    public function __construct(
        private readonly WorkerContext $context = new WorkerContext(new AdaptiveBackend(), new ThrowError()),
    ) {}

    public function address(): string
    {
        return 'memory://' . spl_object_id($this);
    }

    public function claim(int $workerPid): ?Claim
    {
        if ($this->published === []) {
            return null;
        }

        $index = min(array_keys($this->published));
        $envelope = $this->published[$index];
        unset($this->published[$index]);
        $this->running[$index] = $workerPid;

        return new Claim($index, $envelope);
    }

    public function claimedBy(int $index): ?int
    {
        return $this->running[$index] ?? null;
    }

    public function close(): void
    {
        $this->closed = true;
    }

    public function closed(): bool
    {
        return $this->closed;
    }

    public function complete(int $index, string $envelope): void
    {
        unset($this->running[$index]);
        $this->results[$index] = $envelope;
    }

    public function context(): Description
    {
        return Description::fromArray(
            ($this->context->describe() ?? throw new RuntimeException(
                'The launch context does not describe',
            ))->normalize(),
        );
    }

    public function destroy(): void
    {
        $this->published = [];
        $this->running = [];
        $this->results = [];
        $this->reports = [];
    }

    public function publish(Task $task): void
    {
        $index = $task->index;

        if (
            array_key_exists($index, $this->published)
            || array_key_exists($index, $this->running)
            || array_key_exists($index, $this->results)
        ) {
            throw new InvalidArgumentException('Task ' . $index . ' was already published');
        }

        $next = count($this->published) + count($this->running) + count($this->results);

        if ($index !== $next) {
            throw new InvalidArgumentException(sprintf(
                'Task %d cannot be published before task %d: an exchange takes tasks in index order from 0, '
                . 'so publish task %d next',
                $index,
                $next,
                $next,
            ));
        }

        $this->published[$index] = $task->envelope;
    }

    public function report(int $workerPid, string $envelope): void
    {
        $this->reports[$workerPid] = $envelope;
    }

    public function reports(): array
    {
        $this->reportReads++;

        if ($this->failReports) {
            throw new RuntimeException('the reports cannot be read');
        }

        return $this->reports;
    }

    public function result(int $index): ?string
    {
        return $this->results[$index] ?? null;
    }
}
