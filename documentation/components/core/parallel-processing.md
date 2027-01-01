# Parallel Processing

[DOC_LINK:/documentation/components/core/core.md]

[TOC]

A launcher runs parts of a data frame in worker processes. The workers read the splits of a file source, run the
steps that can run per split, and give the rows back in split order. The rows are the same as the rows of a run in one
process.

## Turn it on

Nothing runs in parallel by default. Pass a launcher with more than one slot to `config_builder()`:

```php
<?php

use function Flow\ETL\Adapter\CSV\from_csv;
use function Flow\ETL\DSL\{capacity, config_builder, data_frame, lit, process_launcher, ref, to_output};

data_frame(config_builder()->launcher(process_launcher(capacity(slots: 4))))
    ->read(from_csv('orders/*.csv'))
    ->filter(ref('status')->equals(lit('paid')))
    ->write(to_output())
    ->run();
```

One launcher serves the whole run, joined frames included. Without a launcher, or with `slots: 1`, everything runs in
one process.

## Requirements

- `ext-sodium` is recommended. The launcher ciphers every message between the parent and the workers.
  `flow-php/etl` brings `paragonie/sodium_compat` for that. With `ext-sodium` the cipher is faster.
- A POSIX system. On Windows, `process_launcher()` throws a `RuntimeException`.
- A PHP binary that can start a worker. From the command line, the launcher starts workers with the PHP binary of
  the parent process. A web request (for example PHP-FPM) and a phar have no such binary, so
  `process_launcher()` throws a `RuntimeException` there. If you need workers there, pass your own `command`.
  [Your own worker script](#your-own-worker-script) shows how.

The `flow_php` extension is optional. If the parent process loads it, every worker loads it too. If a worker cannot
load an extension that the launch needs, the worker stops at once and names the extension.

## `capacity()`

```php ignore
function capacity(
    int $slots = 1,
    int $split_bytes = 128 << 20,
    int $threshold_bytes = 8 << 20,
    int $max_workers = PHP_INT_MAX,
): Capacity
```

| Parameter         | Meaning                                                            |
|-------------------|--------------------------------------------------------------------|
| `slots`           | the worker processes that one launcher runs at the same time       |
| `split_bytes`     | the largest split that a read asks its source for                  |
| `threshold_bytes` | the bytes of work per worker                                       |
| `max_workers`     | the largest number of workers per launch                           |

A launch gets one worker per `threshold_bytes` of input, up to `slots` and `max_workers`. An input smaller than
`split_bytes * slots` is cut into smaller splits, so that every worker gets one. A split is never cut below 4 MiB.

## `process_launcher()`

```php ignore
function process_launcher(
    Capacity $capacity = new Capacity(),
    ?WorkerCommandLine $command = null,
    ?Path $exchange_root = null,
    int $max_tasks_per_worker = 1000,
    ?RowsStorage $rows = null,
    int $rows_batch_size = 2048,
): ProcessLauncher
```

| Parameter              | Meaning                                                                                      |
|------------------------|----------------------------------------------------------------------------------------------|
| `capacity`             | see `capacity()`                                                                             |
| `command`              | how a worker starts. Null: the `bin/worker.php` of `flow-php/etl`, with the parent's PHP     |
| `exchange_root`        | the directory in which each launch creates its exchange. Null: the system temp directory     |
| `max_tasks_per_worker` | a worker exits after this number of tasks. The launcher replaces it while tasks remain       |
| `rows`                 | the storage through which workers give rows back. Null: the local filesystem cache directory |
| `rows_batch_size`      | the batch size of the rows that the parent reads back                                        |

```php
<?php

use function Flow\ETL\Adapter\Parquet\from_parquet;
use function Flow\ETL\DSL\{capacity, config_builder, data_frame, process_launcher, to_output};
use function Flow\Filesystem\DSL\path;

$launcher = process_launcher(
    capacity(slots: 4, split_bytes: 64 << 20),
    exchange_root: path('/var/run/flow'),
    max_tasks_per_worker: 500,
);

data_frame(config_builder()->launcher($launcher))
    ->read(from_parquet('events/*.parquet'))
    ->write(to_output())
    ->run();
```

## Sources

| Source                                                     | Split                                            | Parallel read |
|------------------------------------------------------------|--------------------------------------------------|---------------|
| `from_csv()`                                               | byte ranges, moved to the start of a record      | yes           |
| `from_json_lines()`                                        | byte ranges, moved to the start of a line        | yes           |
| `from_parquet()`                                           | byte ranges, each with the row groups it owns    | yes           |
| `from_floe()`                                              | byte ranges, each with the sections it owns      | yes           |
| `from_json()`, `from_text()`, `from_xml()`, `from_excel()` | one split per file                               | yes           |
| `files()`                                                  | one split per file                               | no            |
| `from_array()`, `from_rows()`, database and HTTP sources   | no splits                                        | no            |

A worker rebuilds the read from plain data. These reads stay in the parent process:

- a filesystem that you build from a live client, for example `aws_s3_filesystem($bucket, $s3Client)`. Pass the
  options of the client as an array instead.
- `memory_filesystem()` and `stdout_filesystem()`.
- a source with a pushed `offset()`, because the offset counts rows across files.
- a source that gives one split only.

## What runs in workers

A worker also runs the steps after the read, as far as each step can run per split:

```php
<?php

use function Flow\ETL\Adapter\CSV\from_csv;
use function Flow\ETL\Adapter\Parquet\to_parquet;
use function Flow\ETL\DSL\{capacity, config_builder, data_frame, lit, process_launcher, ref, sum};

data_frame(config_builder()->launcher(process_launcher(capacity(slots: 4))))
    ->read(from_csv('orders/*.csv'))
    ->filter(ref('status')->equals(lit('paid')))
    ->withColumn('total', ref('price')->multiply(ref('qty')))
    ->groupBy(ref('country'))
    ->aggregate(sum(ref('total')))
    ->write(to_parquet('out/totals-{part}.parquet'))
    ->run();
```

In this example the workers run the filter, the new column, the group by and the write. The parent only starts the
workers and commits the files.

- Transformations such as `filter()`, `withColumn()`, `select()` and `drop()` run in the workers.
- `limit()` and `until()` run in the workers and again in the parent. Each split stops early, and the parent applies
  the limit to the rows that come back.
- A step that a worker cannot rebuild stays in the parent, with every step after it. Examples are a custom error
  handler, a `hash()` with a custom algorithm and a function that holds a DOM node.

### Group by, join and sort

These steps need rows from every split, so they run in two rounds of tasks. The first round reads the splits and
writes its rows into buckets. The second round reads the buckets.

- `groupBy()`: the first round aggregates each split. The second round merges the groups. The values are the values
  of a run in one process. The rows come back in bucket order, not in the group order of a run in one process.
- `aggregate()` without a key: every worker gives back one row, and the parent merges these rows.
- `sortBy()`: the first round sorts each split. The second round merges ranges of keys. The rows come back in sorted
  order.
- `join()`: if the right side is smaller than `hash_join()->broadcastLimit()`, every worker joins its split against
  it. If the right side is larger and comes from a parallel source, both sides go to buckets by their keys.
- `dropDuplicates()`, `pivot()` and a window function with `partitionBy()` also go to buckets.

A step that goes to buckets returns rows in bucket order. If a `limit()`, `until()`, `addRowIndex()` or `offset()`
follows with no `sortBy()` between them, the step stays in the parent.

The second round needs the default storage of the launcher. If you pass another `rows` storage, these steps run in
the parent.

### Writes

If the destination of a file loader holds `{part}`, each task writes its own part. The parent then applies the
`SaveMode` once and moves the parts into place.

| Destination                              | Workers write                                            |
|------------------------------------------|----------------------------------------------------------|
| `out/orders.parquet/part-{part}.parquet` | `out/orders.parquet/part-00000.parquet`, `part-00001`... |
| `out/orders-{part}.parquet`              | `out/orders-00000.parquet`, `out/orders-00001.parquet`...|
| `out/orders.parquet`                     | nothing. One file has one writer, the parent             |

- The number of parts follows the number of splits, not `slots`.
- A split with no rows writes no part, so the part numbers can have gaps.
- With `SaveMode::Append`, every part name also holds the id of the run.
- A failed run leaves no part and no temporary files.

The Parquet, CSV, JSON, Text, XML and Floe loaders write from workers. A `DbalLoader` that you build from connection
parameters also writes from workers. Other loaders write from the parent.

A loader of `withCorruptedRecords()` follows the same rule. With `{part}` in its destination, each task writes the
corrupted records of its split. Without `{part}`, the whole read stays in the parent.

### Schema inference

`everyRow()` schema inference reads every file. Name a launcher with `sniffWith()`, and the workers read the files:

```php
<?php

use function Flow\ETL\Adapter\CSV\from_csv;
use function Flow\ETL\DSL\{capacity, data_frame, infer_schema, process_launcher, to_output};

data_frame()
    ->read(from_csv('orders/*.csv')
        ->inferSchema(infer_schema()->everyRow()->sniffWith(process_launcher(capacity(slots: 4)))))
    ->write(to_output())
    ->run();
```

### Errors

- A worker decides a failure of a transformation with the built-in error handler of the run (`throw_error_handler()`,
  `ignore_error_handler()`, `skip_rows_handler()`).
- A failure that stops the run arrives in the parent as `RemoteStepException`. `remoteClass()` gives the class that
  the worker threw.
- A worker that crashes always fails the run. `remoteClass()` is then null.
- A corrupted record fails the run with `CorruptedRecordException`, as it does in one process.

## Memory

A memory limit is for the whole run. Each worker takes the limit of every sort, join, group by and repartition,
divided by the `slots` of the launcher. The parent keeps the full limit. With `FLOW_MAX_MEMORY=4G` and 8 slots, each
worker gets 512 MiB for each operation.

The broadcast limit of a join is not divided. The `memory_limit` of PHP stays a cap for each process.
[Memory limit](/documentation/components/core/sort.md#memory-limit) describes the limit itself.

## Your own worker script

By default, a worker runs the `bin/worker.php` script of `flow-php/etl`. If your code needs its own bootstrap before
a task runs, pass your own script as the `command` of `process_launcher()`:

```php
<?php

use Flow\ETL\Runtime\Worker\WorkerCommandLine;
use function Flow\ETL\Adapter\CSV\from_csv;
use function Flow\ETL\DSL\{capacity, config_builder, data_frame, process_launcher, to_output};

$command = new WorkerCommandLine(
    php: [PHP_BINARY],
    script: __DIR__ . '/bin/my-worker.php',
    inis: ['/usr/local/etc/php/php.ini'],
    settings: ['memory_limit' => '1G'],
    extensions: ['intl'],
);

data_frame(config_builder()->launcher(process_launcher(capacity(slots: 4), command: $command)))
    ->read(from_csv('orders/*.csv'))
    ->write(to_output())
    ->run();
```

| Parameter    | Meaning                                                                           |
|--------------|-----------------------------------------------------------------------------------|
| `php`        | the PHP binary and its arguments                                                  |
| `script`     | the path of the worker script                                                     |
| `inis`       | the ini files of the worker, in load order                                        |
| `settings`   | ini settings. They win over the settings of the ini files and of the launcher     |
| `extensions` | extensions that every worker must load                                            |

The launcher starts PHP with `-n`, so a worker loads no ini file by itself. The launcher reads the files of `inis`.
It passes their settings to the worker, and the `extension=` line of each extension that the launch needs.

The launcher calls the script with three arguments and two environment variables:

| Input                           | Value                                                                |
|---------------------------------|----------------------------------------------------------------------|
| argument 1                      | the address of the exchange                                          |
| argument 2                      | the number of tasks after which the worker exits                     |
| argument 3                      | the memory share, the number by which the worker divides a limit     |
| `SodiumCipher::ENVIRONMENT`     | the key of the exchange (`FLOW_EXCHANGE_KEY`)                        |
| `WorkerCommandLine::EXTENSIONS` | the extensions of the launch, with commas (`FLOW_WORKER_EXTENSIONS`) |

A minimal script:

```php
<?php

declare(strict_types=1);

use Flow\ETL\API\Config\ConfigBuilder;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Runtime\Exchange\{DiskExchange, SodiumCipher};
use Flow\ETL\Runtime\Task\Result;
use Flow\ETL\Runtime\Worker\{ExchangeHeartbeat, WorkerCommandLine, WorkerContext, WorkerLoop};

require __DIR__ . '/../vendor/autoload.php';

// your own bootstrap goes here

[, $address, $maxTasks, $memoryShare] = $argv;

foreach (array_filter(explode(',', (string) getenv(WorkerCommandLine::EXTENSIONS))) as $extension) {
    if (!extension_loaded($extension)) {
        fwrite(STDERR, "extension {$extension} is not loaded in the worker\n");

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

    if ($context->heartbeatSeconds !== null) {
        $builder = $builder->heartbeatToParent(
            new ExchangeHeartbeat($exchange, getmypid() ?: 0),
            everySeconds: $context->heartbeatSeconds,
        );
    }

    new WorkerLoop()->run($exchange, $builder->build(), $context, max(1, (int) $maxTasks), max(1, (int) $memoryShare));

    exit(0);
} catch (Throwable $e) {
    fwrite(STDERR, Result::output($e));

    exit(1);
}
```

The script removes the key from the environment before it runs a task. The exit code is 0 after a clean stop, 1 after
a failure and 2 for a wrong start. The launcher reports the text on `STDERR` as the failure of the worker.

[Launcher](/documentation/components/core/parallel-launcher.md) describes the exchange, the worker and the task.
