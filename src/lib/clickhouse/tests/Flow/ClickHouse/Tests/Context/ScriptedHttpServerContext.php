<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Context;

use Flow\ClickHouse\Client\CurlTransport;
use RuntimeException;

use function array_filter;
use function array_map;
use function count;
use function fclose;
use function fgets;
use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function Flow\ClickHouse\DSL\clickhouse_curl_options;
use function Flow\ClickHouse\DSL\clickhouse_curl_transport;
use function fwrite;
use function implode;
use function is_resource;
use function json_decode;
use function proc_close;
use function proc_open;
use function proc_terminate;
use function stream_get_contents;
use function strlen;
use function trim;

use const JSON_THROW_ON_ERROR;
use const PHP_BINARY;

final class ScriptedHttpServerContext
{
    /** @var array<int, resource> */
    private array $pipes = [];

    /** @var null|resource */
    private mixed $process = null;

    /**
     * @return list<string> the text of each request
     */
    public function requests(): array
    {
        $requests = [];

        while (($line = fgets($this->pipes[1])) !== false) {
            $requests[] = (string) json_decode($line, true, 512, JSON_THROW_ON_ERROR);
        }

        $failure = trim((string) stream_get_contents($this->pipes[2]));

        if ($failure !== '') {
            throw new RuntimeException(
                'The server of the test failed after ' . count($requests) . ' requests: ' . $failure,
            );
        }

        return $requests;
    }

    public function sendRest(string $rest): void
    {
        fwrite($this->pipes[0], $rest);
        fclose($this->pipes[0]);
    }

    public function start(string ...$responses): CurlTransport
    {
        $transport = $this->startWithoutTheRest(...$responses);
        $this->sendRest('');

        return $transport;
    }

    public function startWithoutTheRest(string ...$responses): CurlTransport
    {
        $this->process = proc_open(
            [
                PHP_BINARY,
                '-n',
                '-d',
                'display_errors=stderr',
                '-d',
                'log_errors=0',
                __DIR__ . '/../Fixtures/scripted_http_server.php',
            ],
            [['pipe', 'r'], ['pipe', 'w'], ['pipe', 'w']],
            $this->pipes,
        ) ?: throw new RuntimeException('The server of the test did not start.');

        fwrite($this->pipes[0], implode(',', array_map(strlen(...), $responses)) . "\n" . implode('', $responses));

        return clickhouse_curl_transport(
            clickhouse_connection_params(
                host: '127.0.0.1',
                port: (int) fgets($this->pipes[1]),
                user: 'secret-user',
                password: 'secret-password',
            ),
            clickhouse_curl_options()->withTimeout(2_000),
        );
    }

    public function stop(): void
    {
        if (is_resource($this->process)) {
            array_map(fclose(...), array_filter($this->pipes, is_resource(...)));
            proc_terminate($this->process);
            proc_close($this->process);
        }
    }
}
