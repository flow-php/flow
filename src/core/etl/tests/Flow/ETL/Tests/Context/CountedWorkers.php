<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Flow\ETL\Runtime\Worker\WorkerCommandLine;
use RuntimeException;

use function array_filter;
use function array_map;
use function array_values;
use function chmod;
use function escapeshellarg;
use function explode;
use function file_get_contents;
use function file_put_contents;
use function is_file;
use function max;
use function str_replace;
use function str_split;
use function trim;
use function var_export;

use const PHP_BINARY;

final readonly class CountedWorkers
{
    public function __construct(
        private string $log,
        private string $aliveLog,
        public WorkerCommandLine $command,
    ) {}

    public static function in(string $directory): self
    {
        $real = WorkerCommandLine::locate() ?? throw new RuntimeException('no worker command line in this SAPI');
        $log = $directory . '/workers.log';
        $aliveLog = $directory . '/alive.log';
        $tracker = $directory . '/alive-tracker.php';
        $wrapper = $directory . '/php-wrapper.sh';
        file_put_contents(
            $tracker,
            '<?php file_put_contents('
            . var_export($aliveLog, true)
            . ', "+\n", FILE_APPEND | LOCK_EX); '
            . 'register_shutdown_function(static fn() => file_put_contents('
            . var_export($aliveLog, true)
            . ', "-\n", FILE_APPEND | LOCK_EX));',
        );
        file_put_contents(
            $wrapper,
            "#!/bin/sh\necho \"$*\" >> "
            . escapeshellarg($log)
            . "\nexec "
            . escapeshellarg(PHP_BINARY)
            . ' -d auto_prepend_file='
            . escapeshellarg($tracker)
            . " \"$@\"\n",
        );
        chmod($wrapper, 0700);

        return new self($log, $aliveLog, new WorkerCommandLine([$wrapper], $real->script, $real->inis));
    }

    public function peakAlive(): int
    {
        if (!is_file($this->aliveLog)) {
            return 0;
        }

        $alive = 0;
        $peak = 0;

        foreach (str_split(str_replace("\n", '', (string) file_get_contents($this->aliveLog))) as $event) {
            $alive += $event === '+' ? 1 : -1;
            $peak = max($peak, $alive);
        }

        return $peak;
    }

    /**
     * @return list<string> one argv per process started
     */
    public function started(): array
    {
        if (!is_file($this->log)) {
            return [];
        }

        return array_values(array_filter(array_map(trim(...), explode("\n", (string) file_get_contents($this->log)))));
    }
}
