<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Worker;

use Flow\ETL\Foundation\Exception\RuntimeException;

use function fclose;
use function is_resource;
use function proc_close;
use function proc_get_status;
use function proc_open;
use function proc_terminate;
use function stream_get_contents;
use function stream_set_blocking;

final class WorkerProcess
{
    /**
     * @var resource
     */
    private $process;

    /**
     * @var resource
     */
    private $stderr;

    private string $output = '';

    private ?int $exitCode = null;

    private int $pid;

    /**
     * @param list<string> $argv
     * @param array<string, string> $environment
     *
     * @throws RuntimeException
     */
    public function __construct(array $argv, array $environment)
    {
        /** @var array<int, resource> $pipes */
        $pipes = [];
        $process = proc_open(
            $argv,
            [0 => ['file', '/dev/null', 'r'], 1 => ['file', '/dev/null', 'w'], 2 => ['pipe', 'w']],
            $pipes,
            null,
            $environment,
        );

        if (!is_resource($process)) {
            throw new RuntimeException('Failed to start a worker process');
        }

        $this->process = $process;
        $this->stderr = $pipes[2];
        $this->pid = proc_get_status($process)['pid'];
        stream_set_blocking($this->stderr, false);
    }

    public function pid(): int
    {
        return $this->pid;
    }

    public function close(): int
    {
        if ($this->exitCode !== null) {
            return $this->exitCode;
        }

        $this->stderr();
        fclose($this->stderr);

        return $this->exitCode = proc_close($this->process);
    }

    public function exited(): ?int
    {
        if ($this->exitCode !== null) {
            return $this->exitCode;
        }

        $this->stderr();
        $status = proc_get_status($this->process);

        if ($status['running']) {
            return null;
        }

        // proc_get_status() reports the real code once, then -1: close() takes it from here
        $this->stderr();
        fclose($this->stderr);
        proc_close($this->process);

        return $this->exitCode = $status['exitcode'];
    }

    public function stderr(): string
    {
        if (is_resource($this->stderr)) {
            $this->output .= (string) stream_get_contents($this->stderr);
        }

        return $this->output;
    }

    public function terminate(): void
    {
        if ($this->exitCode === null) {
            proc_terminate($this->process);
        }
    }
}
