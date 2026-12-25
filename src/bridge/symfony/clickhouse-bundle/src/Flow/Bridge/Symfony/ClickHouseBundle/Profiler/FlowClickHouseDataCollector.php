<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Profiler;

use Flow\ClickHouse\Sql\OuterLevelSplitter;
use Override;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\DataCollector\DataCollector;
use Symfony\Component\HttpKernel\DataCollector\LateDataCollectorInterface;
use Throwable;

use function array_keys;
use function count;
use function in_array;
use function is_float;

/**
 * @type QueryRow = array{statement: string, parameters: array<string, null|scalar|list<mixed>>, returnedRows: ?int, durationMs: float, failed: bool, error: ?string, connection: string, caller: ?string, explainable: bool, runCount: int, isDuplicate: bool, parametersTruncated: bool, statementTruncated: bool}
 */
final class FlowClickHouseDataCollector extends DataCollector implements LateDataCollectorInterface
{
    private const array EXPLAINABLE_KEYWORDS = ['SELECT', 'WITH'];

    public function __construct(
        private readonly QueryRecorder $recorder,
    ) {}

    #[Override]
    public function collect(Request $request, Response $response, ?Throwable $exception = null): void {}

    #[Override]
    public function getName(): string
    {
        return 'flow_clickhouse';
    }

    #[Override]
    public function lateCollect(): void
    {
        $queries = $this->recorder->queries();
        $runCounts = [];

        foreach ($queries as $query) {
            $runCounts[$query->sql] = ($runCounts[$query->sql] ?? 0) + 1;
        }

        $byConnection = [];
        $splitter = new OuterLevelSplitter();

        foreach ($queries as $query) {
            $byConnection[$query->connection][] = [
                'statement' => $query->sql,
                'parameters' => $query->parameters,
                'returnedRows' => $query->rowCount,
                'durationMs' => $query->durationMs,
                'failed' => $query->failed,
                'error' => $query->error,
                'connection' => $query->connection,
                'caller' => $query->caller,
                'explainable' =>
                    !$query->failed
                        && !$query->parametersTruncated
                        && !$query->statementTruncated
                        && in_array($splitter->firstKeyword($query->sql), self::EXPLAINABLE_KEYWORDS, true),
                'runCount' => $runCounts[$query->sql],
                'isDuplicate' => $runCounts[$query->sql] > 1,
                'parametersTruncated' => $query->parametersTruncated,
                'statementTruncated' => $query->statementTruncated,
            ];
        }

        $this->data = [
            'queries' => $byConnection,
            'queryCount' => $this->recorder->recordedCount(),
            'retainedCount' => $this->recorder->retainedCount(),
            'failedCount' => $this->recorder->failedCount(),
            'totalDurationMs' => $this->recorder->totalDurationMs(),
            'duplicateCount' => $this->recorder->retainedCount() - count($runCounts),
        ];
    }

    #[Override]
    public function reset(): void
    {
        $this->data = [];
        $this->recorder->reset();
    }

    /**
     * @return list<string>
     */
    public function getConnections(): array
    {
        return array_keys($this->getQueries());
    }

    public function getDuplicateCount(): int
    {
        return (int) ($this->data['duplicateCount'] ?? 0);
    }

    public function getFailedCount(): int
    {
        return (int) ($this->data['failedCount'] ?? 0);
    }

    /**
     * @return array<string, list<QueryRow>>
     */
    public function getQueries(): array
    {
        // @mago-expect analysis:mixed-return-statement
        return $this->data['queries'] ?? [];
    }

    public function getQueryCount(): int
    {
        return (int) ($this->data['queryCount'] ?? 0);
    }

    public function getRetainedCount(): int
    {
        return (int) ($this->data['retainedCount'] ?? 0);
    }

    public function getTotalDurationMs(): float
    {
        // @mago-expect analysis:mixed-assignment
        $value = $this->data['totalDurationMs'] ?? 0.0;

        return is_float($value) ? $value : 0.0;
    }
}
