<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client\Telemetry;

final readonly class ClickHouseTelemetryOptions
{
    /**
     * @param null|int $maxQueryLength null: no limit
     * @param null|int $maxParameters null: no limit
     * @param null|int $maxParameterLength null: no limit
     */
    public function __construct(
        public bool $traceQueries = true,
        public bool $collectMetrics = true,
        public bool $logQueries = false,
        public ?int $maxQueryLength = 1000,
        public bool $includeParameters = false,
        public ?int $maxParameters = 10,
        public ?int $maxParameterLength = 100,
    ) {}

    public function collectMetrics(bool $collect = true): self
    {
        return new self(
            $this->traceQueries,
            $collect,
            $this->logQueries,
            $this->maxQueryLength,
            $this->includeParameters,
            $this->maxParameters,
            $this->maxParameterLength,
        );
    }

    public function includeParameters(bool $include = true): self
    {
        return new self(
            $this->traceQueries,
            $this->collectMetrics,
            $this->logQueries,
            $this->maxQueryLength,
            $include,
            $this->maxParameters,
            $this->maxParameterLength,
        );
    }

    public function logQueries(bool $log = true): self
    {
        return new self(
            $this->traceQueries,
            $this->collectMetrics,
            $log,
            $this->maxQueryLength,
            $this->includeParameters,
            $this->maxParameters,
            $this->maxParameterLength,
        );
    }

    public function maxParameterLength(?int $length): self
    {
        return new self(
            $this->traceQueries,
            $this->collectMetrics,
            $this->logQueries,
            $this->maxQueryLength,
            $this->includeParameters,
            $this->maxParameters,
            $length,
        );
    }

    public function maxParameters(?int $max): self
    {
        return new self(
            $this->traceQueries,
            $this->collectMetrics,
            $this->logQueries,
            $this->maxQueryLength,
            $this->includeParameters,
            $max,
            $this->maxParameterLength,
        );
    }

    public function maxQueryLength(?int $length): self
    {
        return new self(
            $this->traceQueries,
            $this->collectMetrics,
            $this->logQueries,
            $length,
            $this->includeParameters,
            $this->maxParameters,
            $this->maxParameterLength,
        );
    }

    public function traceQueries(bool $trace = true): self
    {
        return new self(
            $trace,
            $this->collectMetrics,
            $this->logQueries,
            $this->maxQueryLength,
            $this->includeParameters,
            $this->maxParameters,
            $this->maxParameterLength,
        );
    }
}
