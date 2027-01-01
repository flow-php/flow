<?php

declare(strict_types=1);

namespace Flow\ETL\Runtime\Worker;

use Flow\ETL\Runtime\Exchange\SodiumCipher;

use function array_filter;
use function array_map;
use function array_unique;
use function array_values;
use function dirname;
use function explode;
use function extension_loaded;
use function implode;
use function in_array;
use function is_file;
use function php_ini_loaded_file;
use function php_ini_scanned_files;
use function sort;
use function str_starts_with;
use function trim;

use const PHP_BINARY;
use const PHP_SAPI;

final readonly class WorkerCommandLine
{
    // comma-separated, read back by bin/worker.php
    public const string EXTENSIONS = 'FLOW_WORKER_EXTENSIONS';

    // php -n drops shared builds, and the steps' string handling and its polyfill need mbstring and iconv
    private const array INHERITED = ['arrow', 'flow_php', 'iconv', 'mbstring', 'sodium'];

    /**
     * @param non-empty-list<string> $php
     * @param list<string> $inis in load order
     * @param array<string, string> $settings win over every other setting
     * @param list<string> $extensions
     */
    public function __construct(
        public array $php,
        public string $script,
        public array $inis = [],
        public array $settings = [],
        public array $extensions = [],
    ) {}

    /**
     * @param null|list<string> $inis null = this process's loaded and scanned ini files
     * @param array<string, string> $settings
     * @param list<string> $extensions
     */
    public static function locate(
        string $sapi = PHP_SAPI,
        string $binary = PHP_BINARY,
        ?array $inis = null,
        array $settings = [],
        array $extensions = [],
    ): ?self {
        if (str_starts_with(__DIR__, 'phar://') || $binary === '') {
            return null;
        }

        $php = match ($sapi) {
            'cli' => [$binary],
            'phpdbg' => [$binary, '-qrr'],
            default => null,
        };

        if ($php === null) {
            return null;
        }

        $script = dirname(__DIR__, 5) . '/bin/worker.php';

        if (!is_file($script)) {
            return null;
        }

        if ($inis === null) {
            $inis = array_values(array_filter(
                [
                    (string) php_ini_loaded_file(),
                    ...array_map(trim(...), explode(',', (string) php_ini_scanned_files())),
                ],
                static fn(string $ini): bool => $ini !== '',
            ));
        }

        return new self($php, $script, $inis, $settings, $extensions);
    }

    /**
     * @param list<string> $declared
     *
     * @return list<string> sorted, unique
     */
    public function required(array $declared): array
    {
        $required = array_values(array_unique([
            ...array_filter(self::INHERITED, extension_loaded(...)),
            ...$this->extensions,
            ...$declared,
        ]));
        sort($required);

        return $required;
    }

    /**
     * @param int<1, max> $memoryShare
     * @param list<string> $required from required()
     *
     * @return list<string>
     */
    public function argv(string $address, int $maxTasks, int $memoryShare, WorkerIni $ini, array $required): array
    {
        $extensions = [];

        // the ini files' order loads an extension after the ones it links against
        foreach ($ini->extensionLines() as $extension => $line) {
            if (in_array($extension, $required, true)) {
                $extensions[] = '-d';
                $extensions[] = $line;
            }
        }

        // argv is visible to other processes, so nothing secret goes here: the key travels in the environment
        return [
            ...$this->php,
            '-n',
            ...$extensions,
            ...$ini->arguments(),
            $this->script,
            $address,
            (string) $maxTasks,
            (string) $memoryShare,
        ];
    }

    /**
     * @param array<string, string> $base
     * @param list<string> $required from required()
     *
     * @return array<string, string>
     */
    public function environment(array $base, SodiumCipher $cipher, array $required): array
    {
        return [
            ...$base,
            SodiumCipher::ENVIRONMENT => $cipher->environmentValue(),
            self::EXTENSIONS => implode(',', $required),
        ];
    }
}
