<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Flow\ETL\Runtime\Worker\WorkerCommandLine;
use RuntimeException;

use function array_merge;
use function fclose;
use function getenv;
use function proc_close;
use function proc_open;
use function stream_get_contents;

final class WorkerScript
{
    /**
     * @param list<string> $arguments
     * @param array<string, string> $environment
     *
     * @return array{int, string} exit status, stderr
     */
    public static function run(array $arguments, array $environment): array
    {
        $command = WorkerCommandLine::locate() ?? throw new RuntimeException('no worker command line in this SAPI');

        return self::runAt($command->script, $arguments, $environment);
    }

    /**
     * @param list<string> $arguments
     * @param array<string, string> $environment
     *
     * @return array{int, string} exit status, stderr
     */
    public static function runAt(string $script, array $arguments, array $environment): array
    {
        $command = WorkerCommandLine::locate() ?? throw new RuntimeException('no worker command line in this SAPI');
        /** @var array<int, resource> $pipes */
        $pipes = [];
        $process = proc_open(
            [...$command->php, $script, ...$arguments],
            [1 => ['pipe', 'w'], 2 => ['pipe', 'w']],
            $pipes,
            null,
            array_merge(getenv(), $environment),
        );

        if ($process === false) {
            throw new RuntimeException('failed to start the worker');
        }

        $stdout = $pipes[1];
        $stderrPipe = $pipes[2];
        $stderr = (string) stream_get_contents($stderrPipe);
        fclose($stdout);
        fclose($stderrPipe);

        return [proc_close($process), $stderr];
    }
}
