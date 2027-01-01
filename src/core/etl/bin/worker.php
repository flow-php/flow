#!/usr/bin/env php
<?php

declare(strict_types=1);

use Flow\ETL\API\Config\ConfigBuilder;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Runtime\Exchange\DiskExchange;
use Flow\ETL\Runtime\Exchange\SodiumCipher;
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Worker\ExchangeHeartbeat;
use Flow\ETL\Runtime\Worker\WorkerCommandLine;
use Flow\ETL\Runtime\Worker\WorkerContext;
use Flow\ETL\Runtime\Worker\WorkerLoop;

(static function (array $argv): void {
    if (is_file($autoload = dirname(__DIR__, 3) . '/autoload.php')) {
        require $autoload;
    } elseif (is_file($autoload = dirname(__DIR__, 6) . '/autoload.php')) {
        require $autoload;
    } elseif (is_file($autoload = dirname(__DIR__, 4) . '/vendor/autoload.php')) {
        require $autoload;
    } elseif (is_file($autoload = dirname(__DIR__) . '/vendor/autoload.php')) {
        require $autoload;
    } else {
        fwrite(STDERR, "flow-php/etl worker: composer autoloader not found\n");

        exit(2);
    }

    // @mago-ignore analysis:mixed-assignment
    $address = $argv[1] ?? null;
    // @mago-ignore analysis:mixed-assignment
    $maxTasks = $argv[2] ?? null;
    // @mago-ignore analysis:mixed-assignment
    $memoryShare = $argv[3] ?? null;

    if (!is_string($address) || !is_string($maxTasks) || !is_string($memoryShare)) {
        fwrite(STDERR, "usage: worker.php <exchange address> <max tasks> <memory share>\n");

        exit(2);
    }

    foreach (array_filter(explode(',', (string) getenv(WorkerCommandLine::EXTENSIONS))) as $extension) {
        if (!extension_loaded($extension)) {
            fwrite(
                STDERR,
                "extension {$extension} is required by this launch but not loaded in the worker; it is neither compiled into "
                . PHP_BINARY
                . " nor named by an extension= line of the parent's php.ini\n",
            );

            exit(2);
        }
    }

    $cipher = SodiumCipher::fromEnvironment();

    if ($cipher === null) {
        fwrite(STDERR, SodiumCipher::ENVIRONMENT . " is not set\n");

        exit(2);
    }

    putenv(SodiumCipher::ENVIRONMENT);
    unset($_ENV[SodiumCipher::ENVIRONMENT], $_SERVER[SodiumCipher::ENVIRONMENT]);

    try {
        $exchange = DiskExchange::open($address, $cipher);
        $context = new Rebuild()->object($exchange->context(), WorkerContext::class);
        $builder = new ConfigBuilder()->backend($context->backend);
        // a parent without a heartbeat reads no reports, so the worker writes none
        $config = ($context->heartbeatSeconds === null
            ? $builder
            : $builder->heartbeatToParent(
                new ExchangeHeartbeat($exchange, getmypid() ?: 0),
                everySeconds: $context->heartbeatSeconds,
            ))->build();

        new WorkerLoop()->run($exchange, $config, $context, max(1, (int) $maxTasks), max(1, (int) $memoryShare));

        exit(0);
    } catch (Throwable $e) {
        fwrite(STDERR, Result::output($e));

        exit(1);
    }
})($argv);
