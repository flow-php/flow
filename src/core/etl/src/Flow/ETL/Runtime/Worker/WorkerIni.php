<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Worker;

use function addcslashes;
use function basename;
use function date_default_timezone_get;
use function file_get_contents;
use function in_array;
use function is_file;
use function is_string;
use function parse_ini_file;
use function preg_match_all;
use function strtolower;

use const INI_SCANNER_NORMAL;
use const PREG_SET_ORDER;

final readonly class WorkerIni
{
    // the SAPI hardcodes these over php.ini but -d beats it: register_argc_argv = Off would cost the worker its $argv
    private const array SAPI_HARDCODED = [
        'html_errors',
        'register_argc_argv',
        'implicit_flush',
        'output_buffering',
        'max_execution_time',
        'max_input_time',
    ];

    /**
     * @param array<string, string> $extensionLines
     * @param array<string, string> $settings
     */
    private function __construct(
        private array $extensionLines,
        private array $settings,
    ) {}

    /**
     * @param list<string> $inis in load order
     * @param array<string, string> $declared
     * @param array<string, string> $user
     */
    public static function resolve(array $inis, array $declared, array $user, string $memoryLimit): self
    {
        $extensionLines = [];
        $fromInis = [];

        foreach ($inis as $ini) {
            if (!is_file($ini)) {
                continue;
            }

            $matches = [];
            preg_match_all(
                '/^\s*(zend_)?extension\s*=\s*"?([^"\s;]+)/m',
                (string) file_get_contents($ini),
                $matches,
                PREG_SET_ORDER,
            );

            foreach ($matches as $match) {
                $extensionLines[strtolower(basename($match[2], '.so'))] = $match[1] . 'extension=' . $match[2];
            }

            // INI_SCANNER_NORMAL yields the literal string ini_get() returns: constants, booleans and quotes evaluated
            // @mago-ignore analysis:mixed-assignment
            foreach (parse_ini_file($ini, false, INI_SCANNER_NORMAL) ?: [] as $key => $value) {
                if (
                    $key !== 'extension'
                    && $key !== 'zend_extension'
                    && !in_array($key, self::SAPI_HARDCODED, true)
                    && is_string($value)
                ) {
                    $fromInis[(string) $key] = $value;
                }
            }
        }

        $launcher = [
            'memory_limit' => $memoryLimit,
            'date.timezone' => date_default_timezone_get(),
            'display_errors' => 'stderr',
            'html_errors' => '0',
        ];
        $settings = [];

        foreach ([$fromInis, $launcher, $declared, $user] as $layer) {
            foreach ($layer as $key => $value) {
                unset($settings[$key]);
                $settings[$key] = $value;
            }
        }

        return new self($extensionLines, $settings);
    }

    /**
     * @return list<string>
     */
    public function arguments(): array
    {
        $arguments = [];

        foreach ($this->settings as $key => $value) {
            $arguments[] = '-d';
            // quoted, so the worker's ini parser reads the value back literally
            $arguments[] = $key . '="' . addcslashes($value, '"\\$') . '"';
        }

        return $arguments;
    }

    /**
     * @return array<string, string> lower-case module name => its extension= line
     */
    public function extensionLines(): array
    {
        return $this->extensionLines;
    }

    /**
     * @return array<string, string> in precedence order
     */
    public function settings(): array
    {
        return $this->settings;
    }
}
