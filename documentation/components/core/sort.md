# Sort

[DOC_LINK:/documentation/components/core/core.md]

## Order

Nulls sort first in ascending order and last in descending order. NaN sorts after all other numbers, and strings sort
by bytes. Rows with equal keys keep their input order. Both algorithms below produce the same order.

```php
<?php

data_frame()
    ->read(from_array([['code' => '9'], ['code' => null], ['code' => '10']]))
    ->sortBy([ref('code')->asc()]) // null, '10', '9'
    ->run();
```

Each reference can move its nulls to the other end:

```php
<?php

use Flow\ETL\Values\NullsOrder;

data_frame()
    ->read(from_array([['code' => '9'], ['code' => null], ['code' => '10']]))
    ->sortBy([ref('code')->asc(NullsOrder::LAST)]) // '10', '9', null
    ->run();

data_frame()
    ->read(from_array([['code' => '9'], ['code' => null], ['code' => '10']]))
    ->sortBy([ref('code')->desc(NullsOrder::FIRST)]) // null, '9', '10'
    ->run();
```

## Sort Algorithm

Configure the sort algorithm through `config_builder()->sort()`. All options are on the builder of the algorithm:

- `external_sort()`: the default. It sorts in memory while it stays under its [memory limit](#memory-limit). After the
  limit, it spills each sorted run as a bucket through a `RowsStorage`. [Join](/documentation/components/core/join.md)
  and [group by](/documentation/components/core/group-by.md) use the same abstraction. Then it k-way merges the runs
  back into one sorted stream.
- `memory_sort()`: buffers the full dataset and sorts it in one pass. It is the fastest, but everything must fit in
  RAM. It has no options.

```php
<?php

data_frame(
    config_builder()->sort(memory_sort())
)
    ->read(from_parquet('orders.parquet'))
    ->sortBy([ref('total')->desc()])
    ->run();
```

### External sort options

| Buckets storage                       | Behavior                                                                                     |
|---------------------------------------|----------------------------------------------------------------------------------------------|
| `FilesystemRowsStorage` (default)     | Sorted runs are spilled to disk (Floe files).                                                |
| `MemoryRowsStorage`                   | Runs stay in memory. Use `memory_sort()` instead. It sorts once and skips the merge.         |
| `PsrRowsStorage`                      | Runs are spilled into each PSR-16 cache.                                                     |

```php
<?php

data_frame(
    config_builder()
        ->sort(
            external_sort()
                ->memoryLimit(Unit::fromMb(256))  // memory the sort adds before sorted runs are spilled
                ->bucketsCount(100)               // the most runs merged at once (at least 2); under a tight memory limit the merge opens fewer
                ->batchSize(1000)                 // rows per output batch
        )
)
    ->read(from_parquet('orders.parquet'))
    ->sortBy([ref('total')->desc()])
    ->run();
```

To change the storage implementation, use `external_sort()->storage(RowsStorage $storage)`. It covers both phases:
the sorted runs and the runs that the merge writes.

`sortBy()` followed by `limit(n)` keeps only the top `n` rows while it reads. After the same memory limit, it gives
the rows that it kept and the rest of the stream to the external sort. The merge of the external sort stops after `n`
rows.

## Memory limit

`memoryLimit()` counts only the memory an operation adds after it starts: a sort, group by or repartition after its
first input batch, a join when it begins. Each live operation gets its own limit. The limit and the process cap
compare live memory, `memory_get_usage()` plus native backend bytes.

- The default is `FLOW_MAX_MEMORY`, else 70% of the `memory_limit` of PHP, or 4 GiB for a `memory_limit` of `-1`.
- With a [launcher](/documentation/components/core/parallel-processing.md), each worker process takes the limit
  divided by the launcher's `slots`, and the parent keeps the full limit. `FLOW_MAX_MEMORY=4G` and 8 slots give each
  worker 512 MiB for each operation.
- After every spill and after its last run, a sort returns freed memory to the system through the backend. With
  `flow_php` on Linux (glibc) that is `malloc_trim(0)`. On other systems nothing happens. On macOS the system
  allocator keeps freed large blocks. If you start PHP with `MallocLargeCache=0` in the environment, the process
  returns them. In the 10gb sort this lowered the memory of the process tree by about a third and made the sort 14%
  to 28% slower.
- With a finite `memory_limit`, the process cap is 70% of it, or `FLOW_MAX_MEMORY`. A `FLOW_MAX_MEMORY` above
  `memory_limit` throws when the config is built.
- A process over its cap also makes the operation spill once it added `min(128 MiB, cap / 16)`, and each sorted run
  then takes up to that floor instead of one batch. Close to `memory_limit`, that floor can still pass it.
- A sort that would take the process past the cap spills in smaller runs.
- With `memory_limit = -1` there is no process cap, so k operations running at once in one process can use k x the
  limit. Set a finite `memory_limit`, or a lower `memoryLimit()`, to bound it.

## Overriding the algorithm for one sort

`sortBy()` takes an optional second argument. One sort can therefore use a different algorithm than the
configuration. All other steps in the pipeline keep the configured default:

```php
<?php

data_frame()
    ->read(from_parquet('orders.parquet'))
    ->sortBy([ref('total')->desc()], external_sort()->storage(new MemoryRowsStorage()))
    ->write(to_output())
    ->run();
```

`null`, or no argument, uses the configured algorithm.

To keep merged runs in a different place, add `external_sort()->mergeStorage(RowsStorage $storage)`. Its default
is the spill storage, so `storage()` alone is still sufficient:

```php
external_sort()
    ->storage(new MemoryRowsStorage())                                                       // spill runs
    ->mergeStorage(new FilesystemRowsStorage($fs, path('/tmp/merge'), new AdaptiveBackend())); // merged runs only
```

`FilesystemRowsStorage` reads runs back into the [column backend](/documentation/components/core/column-backend.md) that it gets.

## Example

```php
<?php 

data_frame()
    ->read(from_sequence_number('id', 1, 10))
    ->sortBy([ref('id')->desc()])
    ->collect()
    ->write(to_output(false))
    ->run();
```

Output:

```console
+----+
| id |
+----+
| 10 |
| 9  |
| 8  |
| 7  |
| 6  |
| 5  |
| 4  |
| 3  |
| 2  |
| 1  |
+----+
10 rows
```