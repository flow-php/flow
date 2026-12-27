<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client\Telemetry;

use BackedEnum;
use Closure;
use DateTimeInterface;
use Flow\ClickHouse\Client\ConnectionParameters;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Client\Result;
use Flow\ClickHouse\Client\Transport;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use Flow\Telemetry\Logger\Logger;
use Flow\Telemetry\Meter\Instrument\Histogram;
use Flow\Telemetry\PackageVersion;
use Flow\Telemetry\SemConvAttributes;
use Flow\Telemetry\SemConvMetrics;
use Flow\Telemetry\Tracer\GenericEvent;
use Flow\Telemetry\Tracer\Span;
use Flow\Telemetry\Tracer\SpanKind;
use Flow\Telemetry\Tracer\SpanStatus;
use Flow\Telemetry\Tracer\Tracer;
use Generator;
use Stringable;
use Throwable;

use function array_slice;
use function get_debug_type;
use function hrtime;
use function implode;
use function is_array;
use function is_bool;
use function is_scalar;
use function json_encode;

use const JSON_INVALID_UTF8_SUBSTITUTE;
use const JSON_PARTIAL_OUTPUT_ON_ERROR;

/**
 * @import-type Parameter from Transport
 */
final readonly class TraceableTransport implements Transport
{
    public const string DB_QUERY_ID = 'flow.db.query.id';

    public const string DB_RESPONSE_WRITTEN_ROWS = 'flow.db.response.written_rows';

    private const string SCOPE = 'flow_php_clickhouse';

    private ?Histogram $duration;

    private ?Logger $logger;

    private ?Histogram $returnedRows;

    private ?Tracer $tracer;

    public function __construct(
        private Transport $transport,
        private ClickHouseTelemetryConfig $config,
    ) {
        $version = PackageVersion::get('flow-php/clickhouse');
        $options = $config->options;
        $meter = $options->collectMetrics ? $config->telemetry->meter(self::SCOPE, $version) : null;

        $this->tracer = $options->traceQueries ? $config->telemetry->tracer(self::SCOPE, $version) : null;
        $this->logger = $options->logQueries ? $config->telemetry->logger(self::SCOPE, $version) : null;
        $this->duration = $meter?->createHistogram(
            SemConvMetrics::DB_CLIENT_OPERATION_DURATION,
            's',
            'Duration of database client operations',
            [0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0],
        );
        $this->returnedRows = $meter?->createHistogram(
            SemConvMetrics::DB_CLIENT_RESPONSE_RETURNED_ROWS,
            '{row}',
            'Number of rows returned by database operations',
            [1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1000.0, 2000.0, 5000.0, 10000.0],
        );
    }

    public function describe(string $sql, array $parameters = []): array
    {
        $this->log($this->operation($sql), null, $sql, $parameters);

        return $this->transport->describe($sql, $parameters);
    }

    public function execute(string $sql, array $parameters = []): QuerySummary
    {
        return $this->summarized(
            $this->operation($sql),
            null,
            $sql,
            $parameters,
            fn(): QuerySummary => $this->transport->execute($sql, $parameters),
        );
    }

    public function insert(string $table, array $columns, iterable $rows): QuerySummary
    {
        return $this->summarized(
            'INSERT',
            $table,
            'INSERT INTO ' . $table . ' (' . implode(', ', $columns) . ')',
            [],
            fn(): QuerySummary => $this->transport->insert($table, $columns, $rows),
        );
    }

    public function isConnected(): bool
    {
        return $this->transport->isConnected();
    }

    public function parameters(): ConnectionParameters
    {
        return $this->transport->parameters();
    }

    public function stream(string $sql, array $parameters = [], array $columns = []): Result
    {
        $operation = $this->operation($sql);
        $this->log($operation, null, $sql, $parameters);

        if ($this->tracer === null && $this->duration === null) {
            return $this->transport->stream($sql, $parameters, $columns);
        }

        $startedAt = (int) hrtime(true);
        $span = $this->span($operation, null, $sql, $parameters);

        try {
            $result = $this->transport->stream($sql, $parameters, $columns);
        } catch (Throwable $e) {
            $this->finish($span, $startedAt, $operation, null, $e);

            throw $e;
        }

        if ($result->queryId !== null) {
            $span?->setAttribute(self::DB_QUERY_ID, $result->queryId);
        }

        $rows = $this->rows($result->rows, $span, $startedAt, $operation);

        // valid() starts the generator: without it, the span of an unread result never ends
        if ($rows->valid()) {
            return new Result($result->columns, $rows, $result->queryId);
        }

        // PHP refuses to iterate a finished generator
        return new Result($result->columns, (static fn(): Generator => yield from [])(), $result->queryId);
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @return array<string, int|string>
     */
    private function attributes(?string $operation, ?string $table, string $sql, array $parameters): array
    {
        $connection = $this->transport->parameters();
        $options = $this->config->options;
        $attributes = [
            SemConvAttributes::DB_SYSTEM_NAME => 'clickhouse',
            SemConvAttributes::DB_NAMESPACE => $connection->database(),
            SemConvAttributes::SERVER_ADDRESS => $connection->host(),
        ];

        $port = $connection->port();

        if ($port !== null) {
            $attributes[SemConvAttributes::SERVER_PORT] = $port;
        }

        if ($operation !== null) {
            $attributes[SemConvAttributes::DB_OPERATION_NAME] = $operation;
        }

        if ($table !== null) {
            $attributes[SemConvAttributes::DB_COLLECTION_NAME] = $table;
        }

        $attributes[SemConvAttributes::DB_QUERY_TEXT] = $this->cut($sql, $options->maxQueryLength);

        if ($options->includeParameters) {
            foreach (array_slice($parameters, 0, $options->maxParameters, preserve_keys: true) as $name => $value) {
                $attributes[SemConvAttributes::DB_QUERY_PARAMETER_PREFIX . $name] = $this->cut(
                    $this->text($value),
                    $options->maxParameterLength,
                );
            }
        }

        return $attributes;
    }

    private function cut(string $text, ?int $length): string
    {
        return $length === null ? $text : QueryException::shorten($text, $length);
    }

    private function fail(Span $span, Throwable $error): void
    {
        // the message can quote a parameter value
        if ($this->config->options->includeParameters) {
            $span->recordException($error, $this->config->clock->now());
            $span->setStatus(SpanStatus::error($error->getMessage()));
        } else {
            $span->recordEvent(GenericEvent::create('exception', $this->config->clock->now(), [
                'exception.type' => $error::class,
            ]));
            $span->setStatus(SpanStatus::error());
        }

        $span->setAttribute(SemConvAttributes::ERROR_TYPE, $error::class);

        if ($error instanceof QueryException) {
            if ($error->getCode() !== 0) {
                $span->setAttribute(SemConvAttributes::DB_RESPONSE_STATUS_CODE, (string) $error->getCode());
            }

            if ($error->queryId !== null) {
                $span->setAttribute(self::DB_QUERY_ID, $error->queryId);
            }
        }
    }

    private function finish(
        ?Span $span,
        int $startedAt,
        ?string $operation,
        ?string $table,
        ?Throwable $error,
        ?int $returnedRows = null,
    ): void {
        if ($this->duration !== null) {
            $attributes = [
                SemConvAttributes::DB_SYSTEM_NAME => 'clickhouse',
                SemConvAttributes::DB_NAMESPACE => $this->transport->parameters()->database(),
            ];

            if ($operation !== null) {
                $attributes[SemConvAttributes::DB_OPERATION_NAME] = $operation;
            }

            if ($table !== null) {
                $attributes[SemConvAttributes::DB_COLLECTION_NAME] = $table;
            }

            $this->duration->record(((int) hrtime(true) - $startedAt) / 1_000_000_000, $attributes);

            if ($returnedRows !== null) {
                $this->returnedRows?->record($returnedRows, $attributes);
            }
        }

        if ($span === null) {
            return;
        }

        if ($returnedRows !== null) {
            $span->setAttribute(SemConvAttributes::DB_RESPONSE_RETURNED_ROWS, $returnedRows);
        }

        if ($error !== null) {
            $this->fail($span, $error);
        }

        $this->tracer?->complete($span);
    }

    /**
     * @param array<string, Parameter> $parameters
     */
    private function log(?string $operation, ?string $table, string $sql, array $parameters): void
    {
        $this->logger?->debug('Executing query', $this->attributes($operation, $table, $sql, $parameters));
    }

    private function operation(string $sql): ?string
    {
        return new OuterLevelSplitter()->firstKeyword($sql);
    }

    /**
     * @param Generator<int, array<string, mixed>> $rows
     *
     * @return Generator<int, array<string, mixed>>
     */
    private function rows(Generator $rows, ?Span $span, int $startedAt, ?string $operation): Generator
    {
        $returnedRows = 0;
        $error = null;

        try {
            foreach ($rows as $position => $row) {
                $returnedRows++;

                yield $position => $row;
            }
        } catch (Throwable $e) {
            $error = $e;

            throw $e;
        } finally {
            $this->finish($span, $startedAt, $operation, null, $error, $returnedRows);
        }
    }

    /**
     * @param array<string, Parameter> $parameters
     */
    private function span(?string $operation, ?string $table, string $sql, array $parameters): ?Span
    {
        return $this->tracer?->span(
            ($operation ?? 'query') . ($table === null ? '' : ' ' . $table),
            SpanKind::CLIENT,
            $this->attributes($operation, $table, $sql, $parameters),
        );
    }

    /**
     * @param array<string, Parameter> $parameters
     * @param Closure(): QuerySummary $request
     */
    private function summarized(
        ?string $operation,
        ?string $table,
        string $sql,
        array $parameters,
        Closure $request,
    ): QuerySummary {
        $this->log($operation, $table, $sql, $parameters);
        $startedAt = (int) hrtime(true);
        $span = $this->span($operation, $table, $sql, $parameters);

        try {
            $summary = $request();
        } catch (Throwable $e) {
            $this->finish($span, $startedAt, $operation, $table, $e);

            throw $e;
        }

        if ($summary->queryId !== null) {
            $span?->setAttribute(self::DB_QUERY_ID, $summary->queryId);
        }

        if ($operation === 'INSERT' && $summary->writtenRows !== null) {
            $span?->setAttribute(self::DB_RESPONSE_WRITTEN_ROWS, $summary->writtenRows);
        }

        $this->finish($span, $startedAt, $operation, $table, null);

        return $summary;
    }

    private function text(mixed $value): string
    {
        return match (true) {
            $value === null => 'NULL',
            is_bool($value) => $value ? 'true' : 'false',
            is_scalar($value), $value instanceof Stringable => (string) $value,
            // a text that json_encode() refuses must not stop the query
            is_array($value) => (string) json_encode(
                $value,
                JSON_INVALID_UTF8_SUBSTITUTE | JSON_PARTIAL_OUTPUT_ON_ERROR,
            ),
            $value instanceof BackedEnum => (string) $value->value,
            $value instanceof DateTimeInterface => $value->format('c'),
            default => get_debug_type($value),
        };
    }
}
