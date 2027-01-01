# Launcher

[DOC_LINK:/documentation/components/core/core.md]

[TOC]

This page describes how `process_launcher()` works inside.
[Parallel Processing](/documentation/components/core/parallel-processing.md) describes how you use it.

## Capacity and slots

`ProcessLauncher` starts workers per launch. A launch is one set of tasks, for example the splits of one read.

- `slots` is the number of workers that one launcher runs at the same time, across all its launches.
- A launch gets `ceil(bytes / threshold_bytes)` workers. The number is at least 1, and at most the number of tasks,
  `slots` and `max_workers`.
- A worker takes tasks until the exchange of its launch is closed and empty.
- A worker exits after `max_tasks_per_worker` tasks. The launcher starts a new worker while tasks remain.

## How a read is cut

If `config_builder()->launcher()` names a launcher, the executor gives it each plan with a `SplittableExtractor` source:

```php
<?php

interface Launcher extends Sniffs
{
    public function read(
        PhysicalPlan $plan,
        SplittableExtractor $source,
        Criteria $criteria,
        FlowContext $context,
        ?RunCounts $counts = null,
    ): ?Launch;
}

final readonly class Launch
{
    public function __construct(public int $consumed, public PipelineSteps $rest, public Generator $rows) {}
}
```

- A `null` answer runs the plan in the parent process.
- A `Launch` gives the rows after the launched steps, in split order. The parent then runs the steps of `$rest`.

The launcher asks the source for splits of at most `split_bytes`. If the input is smaller than
`split_bytes * slots`, the split size is `max(4 MiB, ceil(bytes / slots))`.

The launcher then walks the steps of the plan. Each step that a worker can rebuild and run per split goes to the
workers. `CutReason` names why the walk stopped:

| Case            | Value                                         | The walk stopped at                                       |
|-----------------|-----------------------------------------------|-----------------------------------------------------------|
| `processor`     | `processor`                                   | a group by, sort, join or another processor               |
| `end`           | `end of pipeline`                             | the end. The parent runs no step after the read           |
| `undescribable` | `not describable`                             | a step that a worker cannot rebuild                       |
| `unsafe`        | `per-split unsafe`                            | a step that cannot run per split, such as `addRowIndex()` |
| `limit`         | `limit`                                       | a `limit()` or `until()`. The parent applies it again     |
| `context`       | `worker context not describable`              | a custom backend or error handler                         |
| `loader`        | `loader before a limit`                       | a loader before a `limit()` or `until()`                  |
| `single`        | `single-file destination`                     | a file loader without `{part}`                            |
| `raw`           | `schema not derivable`                        | a loader in a plan with no derivable schema               |
| `gather`        | `merge partials`                              | an aggregate without a key. The parent merges the rows    |
| `ordered`       | `hash shuffle before an order-sensitive step` | a bucket step before a step that depends on row order     |

`sniff()` comes from `Sniffs`. It runs the `everyRow()` schema inference in workers. A `null` answer runs it in the
parent.

## The exchange

Each launch has one `DiskExchange`. It is a `flow-run-<16 hex>` directory under `exchange_root`, on the local
filesystem. Its directories have the mode `0700` and its files have the mode `0600`.

| Who    | Call                       | On disk                                                          |
|--------|----------------------------|------------------------------------------------------------------|
| parent | `create()`                 | the directory and `context`, the `WorkerContext` of the launch   |
| parent | `publish($task)`           | `tasks/{index}`. An index that exists is refused                 |
| worker | `claim($pid)`              | `running/{index}` for the lowest task that nobody took           |
| worker | `complete($index, $r)`     | `results/{index}`                                                |
| parent | `result($index)`           | reads `results/{index}`. Null until the file exists              |
| worker | `report($pid, $report)`    | `progress/{pid}`, replaced by a rename                           |
| parent | `reports()`                | reads every `progress/{pid}`                                     |
| parent | `close()`                  | `closed`. No task is published after it                          |
| parent | `destroy()`                | removes the files of the exchange, then its directories          |

`SodiumCipher` ciphers every message with XChaCha20-Poly1305. The launcher makes a new key for each launch. A worker
gets the key only through the environment variable `SodiumCipher::ENVIRONMENT`, never through its arguments. The name
of a message, for example `tasks/3`, is part of the ciphered data, so a message cannot move to another name.

## The worker

`bin/worker.php <exchange address> <max tasks> <memory share>` does these steps:

1. It makes sure that every extension of `WorkerCommandLine::EXTENSIONS` is loaded.
2. It reads the key from the environment and removes it from the environment.
3. It opens the exchange and rebuilds the `WorkerContext` of the launch: the backend, the error handler, the report
   interval and the shared readers.
4. It runs `WorkerLoop`: claim a task, rebuild its `TaskHandler`, handle it, complete it.
5. It stops after `<max tasks>` tasks, or at the time that the exchange is closed and empty.

The launcher starts the worker with `-n` and passes each ini setting as a `-d` argument. The settings of the ini
files come first. Then come `memory_limit`, `date.timezone`, `display_errors` and `html_errors` from the launcher,
then the settings of `WorkerCommandLine`. A later setting wins.

If the parent loads `arrow`, `flow_php`, `iconv` or `mbstring`, every worker must load it too.

## The task

A `Task` is a `TaskHandler` that is described as JSON: `Task::of($handler, $index)`. Every task of a parallel read is
one `PipelineTask`:

```php ignore
new PipelineTask(
    TaskInput $input,
    PipelineSteps $steps,
    TaskOutput $output,
    RowsStorage&Describable $storage,
    Progress $read,
);
```

| Part       | Types                                        | Meaning                                       |
|------------|----------------------------------------------|-----------------------------------------------|
| `$input`   | `SplitInput`, `HashedInputs`, `RangeInputs`  | one split, one hash bucket or one key range   |
| `$steps`   | `PipelineSteps`                              | the steps that the worker runs                |
| `$output`  | `HandBack`, `HashPartition`, `SortedRun`     | where the rows of the task go                 |
| `$storage` | `RowsStorage&Describable`                    | the buckets that the parent and workers share |
| `$read`    | `Progress`                                   | the read stage of the parent                  |

A group by, join or sort runs in two rounds. The first round reads splits and writes hash partitions or sorted runs.
The second round reads each bucket or range and gives the rows back.

## Progress reports

If the run has a [heartbeat](/documentation/components/core/heartbeat.md), its workers report progress. Without a
heartbeat, a worker writes no report. The interval is the interval of the heartbeat, and never less than
`WorkerContext::FASTEST_REPORT_SECONDS` (0.25 seconds).

`ExchangeHeartbeat` writes each report to `progress/{pid}`. The parent reads the reports at most one time per
interval and adds the stages of all workers to the stages of the run.

## Failures

- A task that fails does not stop its worker. The failure completes as a `Result` with the class and the text of the
  exception.
- The tasks of a worker that crashed come back as results with its exit code and its `STDERR` text.
- The parent throws `RemoteStepException` for a failed result. `remoteClass()` gives the class that the worker threw.
  It is null for a worker that crashed.
- At the end of a launch, failed or not, the launcher stops the workers of the launch and destroys its exchange.

## Your own launcher

`TaskLauncher` is the contract for another transport:

```php
<?php

interface TaskLauncher
{
    public function capacity(): Capacity;

    /**
     * @param non-empty-list<Task> $tasks
     *
     * @return Generator<int, Result> in completion order
     */
    public function launch(
        array $tasks,
        WorkerContext $context,
        int $concurrency,
        int $window,
        WorkerReports $reports,
    ): Generator;
}
```

A launcher makes these calls on `WorkerReports`:

1. `watch($exchange)` one time, after the exchange of the launch exists.
2. During the launch: `live($pids)` with the workers that are alive, then `foldWhenDue()`. If `listens()` is false,
   skip both calls.
3. `end()` one time, before the exchange is destroyed.

A task can hold secrets, for example the credentials of a filesystem. Such a task crosses only an exchange whose
cipher protects it. `PlainCipher` is for a launcher that runs nothing secret.
