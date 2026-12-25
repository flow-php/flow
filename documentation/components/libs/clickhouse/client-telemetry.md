# Telemetry

[DOC_LINK:/documentation/components/libs/clickhouse.md]

[TOC]

`traceable_clickhouse_client()` adds traces, metrics and logs to a client:

```php
<?php

use Flow\Telemetry\Provider\Clock\SystemClock;

use function Flow\ClickHouse\DSL\{
    clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport, clickhouse_telemetry_config,
    traceable_clickhouse_client
};
use function Flow\Telemetry\DSL\{resource, telemetry};

$client = traceable_clickhouse_client(
    clickhouse_client(clickhouse_curl_transport(
        clickhouse_connection_dsn('http://user:password@localhost:8123/analytics'),
    )),
    clickhouse_telemetry_config(
        telemetry(resource(['service.name' => 'my-app'])),
        new SystemClock(), // any PSR-20 clock
    ),
);

$client->fetchAll('SELECT 1 AS id');
```

## Options

```php
<?php

use function Flow\ClickHouse\DSL\clickhouse_telemetry_options;

$options = clickhouse_telemetry_options(logQueries: true, includeParameters: true);

// the same
$options = clickhouse_telemetry_options()
    ->logQueries()
    ->includeParameters();
```

Give the options to `clickhouse_telemetry_config()` as the third argument.

| Option               | Default | Description                                                          |
|----------------------|---------|----------------------------------------------------------------------|
| `traceQueries`       | `true`  | A span for each query                                                |
| `collectMetrics`     | `true`  | Histograms of the duration and the returned rows                     |
| `logQueries`         | `false` | A debug log entry before each query                                  |
| `maxQueryLength`     | `1000`  | Longest query text in a signal, in bytes. `null` = no limit          |
| `includeParameters`  | `false` | Add parameter values and error messages. They can hold personal data |
| `maxParameters`      | `10`    | Largest number of parameters in a signal. `null` = no limit          |
| `maxParameterLength` | `100`   | Longest parameter value, in bytes. `null` = no limit                 |

## Signals

The name of a span is the operation, for example `SELECT`. A span of `insert()` has the table too: `INSERT visits`. The
span of a read ends after the last row.

| Span attribute                          | Value                                                 |
|-----------------------------------------|-------------------------------------------------------|
| `db.system.name`                        | `clickhouse`                                          |
| `db.namespace`                          | the database of the connection                        |
| `server.address`, `server.port`         | the host and the port. No port without one in the DSN |
| `db.operation.name`                     | `SELECT`, `INSERT`, `ALTER`, and so on                |
| `db.collection.name`                    | the table, only for `insert()`                        |
| `db.query.text`                         | the query                                             |
| `db.response.returned_rows`             | the number of rows of a read                          |
| `db.response.status_code`, `error.type` | the ClickHouse error code and the exception class     |
| `flow.db.query.id`                      | the `query_id` in `system.query_log`                  |
| `flow.db.response.written_rows`         | the known number of rows of an INSERT                 |

| Metric                             | Unit    |
|------------------------------------|---------|
| `db.client.operation.duration`     | `s`     |
| `db.client.response.returned_rows` | `{row}` |
