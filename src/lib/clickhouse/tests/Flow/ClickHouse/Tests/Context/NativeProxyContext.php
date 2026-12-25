<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Context;

use Flow\ClickHouse\Client\ConnectionParameters;
use RuntimeException;

use function array_filter;
use function array_map;
use function fclose;
use function fgets;
use function is_resource;
use function proc_close;
use function proc_open;
use function proc_terminate;

use const PHP_BINARY;

final class NativeProxyContext
{
    /** @var array<int, resource> */
    private array $pipes = [];

    /** @var null|resource */
    private mixed $process = null;

    public function closingAt(string $marker, ConnectionParameters $server): ConnectionParameters
    {
        return $this->start($server, 'close', $marker);
    }

    public function neverAnswering(ConnectionParameters $server): ConnectionParameters
    {
        return $this->start($server, 'silent', '');
    }

    public function neverReadingTheDataAfter(string $marker, ConnectionParameters $server): ConnectionParameters
    {
        return $this->start($server, 'stall', $marker);
    }

    public function stop(): void
    {
        if (is_resource($this->process)) {
            array_map(fclose(...), array_filter($this->pipes, is_resource(...)));
            proc_terminate($this->process);
            proc_close($this->process);
        }
    }

    private function start(ConnectionParameters $server, string $mode, string $marker): ConnectionParameters
    {
        $this->process = proc_open(
            [
                PHP_BINARY,
                '-n',
                __DIR__ . '/../Fixtures/native_proxy.php',
                $mode,
                $server->host() . ':' . ($server->port() ?? 9000),
                $marker,
            ],
            [['pipe', 'r'], ['pipe', 'w'], ['pipe', 'w']],
            $this->pipes,
        ) ?: throw new RuntimeException('The proxy of the test did not start.');

        return $server->withHost('127.0.0.1')->withPort((int) fgets($this->pipes[1]));
    }
}
