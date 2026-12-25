<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use Flow\ClickHouse\Exception\QueryException;
use Generator;

use function preg_match;
use function str_contains;
use function str_ends_with;
use function str_starts_with;
use function strpos;
use function strrpos;
use function substr;

use const CURLE_OPERATION_TIMEDOUT;

final class ResponseLines
{
    private const int REFUSED_BODY_START = 1024;

    private string $buffer = '';

    private int $offset = 0;

    public function __construct(
        private readonly string $url,
        private readonly string $query,
    ) {}

    public function append(string $chunk): void
    {
        $this->buffer .= $chunk;
    }

    /**
     * @throws QueryException
     */
    public function finish(
        int $status,
        int $curlCode,
        bool $connected,
        int $rows,
        CurlOptions $options,
        ?string $queryId,
    ): void {
        if ($status !== 200 && ($status >= 200 || $curlCode === 0)) {
            $this->dropRefusedRows();

            throw QueryException::refused($status, $this->buffer, $this->query, $queryId);
        }

        $matches = [];

        if (
            preg_match(
                '/__exception__\r\n\S+\r\n(Code: .*?)(?:\n\d+ \S+\r\n__exception__\r\n|\z)/s',
                $this->buffer,
                $matches,
                0,
                $this->offset,
            ) === 1
        ) {
            throw QueryException::stopped($matches[1], $rows, $this->query, $queryId);
        }

        if ($curlCode === CURLE_OPERATION_TIMEDOUT) {
            $timeoutMs = $options->timeoutMs();
            $connectTimeoutMs = $options->connectTimeoutMs();

            throw match (true) {
                $connected,
                $timeoutMs > 0 && ($connectTimeoutMs === 0 || $timeoutMs < $connectTimeoutMs),
                    => QueryException::timedOut($this->url, $timeoutMs, $this->query, $queryId),
                $connectTimeoutMs === 0 => QueryException::cannotConnect($this->url, $curlCode, $this->query),
                default => QueryException::connectTimedOut($this->url, $connectTimeoutMs, $this->query),
            };
        }

        if ($curlCode !== 0 && !$connected) {
            throw QueryException::cannotConnect($this->url, $curlCode, $this->query);
        }

        if (
            $curlCode !== 0
            || ($this->buffer !== '' && !str_ends_with($this->buffer, "\n"))
            || str_contains($this->buffer, "__exception__\r\n")
        ) {
            throw QueryException::cut($this->url, $rows, $curlCode, $this->query, $queryId);
        }
    }

    /**
     * @return Generator<int, string>
     */
    public function lines(int $status): Generator
    {
        if ($status !== 200) {
            $this->dropRefusedRows();

            return;
        }

        while (($end = strpos($this->buffer, "\n", $this->offset)) !== false) {
            $line = substr($this->buffer, $this->offset, $end - $this->offset);

            // JSON escapes \r, so a raw one is always the start of the failure block, also inside a row that it cuts
            if (str_ends_with($line, "\r")) {
                break;
            }

            $this->offset = $end + 1;

            yield $line;
        }

        $this->buffer = substr($this->buffer, $this->offset);
        $this->offset = 0;
    }

    private function dropRefusedRows(): void
    {
        $message = strrpos($this->buffer, "\nCode: ");

        if ($message !== false) {
            $this->buffer = substr($this->buffer, $message + 1);

            return;
        }

        $lastLine = strrpos($this->buffer, "\n");

        if ($lastLine !== false && $lastLine > self::REFUSED_BODY_START && !str_starts_with($this->buffer, 'Code: ')) {
            $this->buffer = substr($this->buffer, 0, self::REFUSED_BODY_START) . substr($this->buffer, $lastLine);
        }
    }
}
