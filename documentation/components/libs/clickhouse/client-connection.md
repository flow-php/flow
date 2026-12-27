# Connection

[DOC_LINK:/documentation/components/libs/clickhouse.md]

[TOC]

The client uses the HTTP interface of ClickHouse, or its native protocol with a PHP extension. It opens the connection
with the first query.

## DSN

```php
<?php

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_transport};

$client = clickhouse_client(clickhouse_curl_transport(
    clickhouse_connection_dsn('http://user:password@localhost:8123/analytics'),
));

$client->isConnected(); // true
```

- `https://` turns TLS on.
- Encode special characters of the user and the password, for example `@` as `%40`. Letters that are not ASCII, such as
  `ł`, work with and without encoding.
- Without a port, the client uses 8123 for `http://` and 8443 for `https://`.
- A control character, such as a line break or a tab, in the user, the password, the database or the host throws
  `InvalidArgumentException`. Look for a line break at the end of a secret that you read from a file.
- A raw control character in a setting of the DSN throws too. If the setting needs the character, encode it, for example
  a tab as `%09`.

### isConnected()

```php
<?php

use function Flow\ClickHouse\DSL\{
    clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_options, clickhouse_curl_transport
};

$client = clickhouse_client(clickhouse_curl_transport(
    clickhouse_connection_dsn('http://user:password@localhost:8123/analytics'),
    clickhouse_curl_options()->withConnectTimeout(1_000),
));

$client->isConnected(); // false after 1 second, if the server does not answer
```

- It gives `false` for a closed port and for a server that does not answer in time. An error of the server, such as a
  wrong password (code 516) or an unknown database (code 81), throws `QueryException`.
- Over HTTP, the limit is the connect timeout, 5000 ms by default, or `withTimeout()` if that is shorter.
- Over the native protocol, the limit is the `connect_timeout` setting, or 5 seconds without it.
- The limit is only for this check, not for queries.

## Native Protocol

The PHP extension `clickhouse` speaks the native protocol of the server. Install it with
`pie install iliaal/php_clickhouse`.

```php
<?php

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_extension_transport};

$client = clickhouse_client(clickhouse_extension_transport(
    clickhouse_connection_dsn('clickhouse://user:password@localhost:9000/analytics'),
));
```

| Scheme           | Protocol | TLS | Default port | Transport                          |
|------------------|----------|-----|--------------|------------------------------------|
| `http://`        | HTTP     | no  | 8123         | `clickhouse_curl_transport()`      |
| `https://`       | HTTP     | yes | 8443         | `clickhouse_curl_transport()`      |
| `clickhouse://`  | native   | no  | 9000         | `clickhouse_extension_transport()` |
| `clickhouses://` | native   | yes | 9440         | `clickhouse_extension_transport()` |

- `clickhouses://` is the convention of this library. The official clients write `clickhouse://...?secure=true`.
  This library refuses `secure` and `s` in a native DSN, because each query field is a setting.
- A transport refuses parameters of the other protocol with `InvalidArgumentException`, before it connects.
- For explicit parameters of the native protocol, use `clickhouse_native_connection_params()`. It takes the same
  arguments as `clickhouse_connection_params()`.

### When to Use It

The gain depends on the column types. Time for 1,000,000 rows with the same PHP and a local server:

| Operation                                                 | Native | HTTP   |
|-----------------------------------------------------------|--------|--------|
| Read `Int64`, `String` and `Float64` columns              | 320 ms | 746 ms |
| Read with `UInt64`, `Decimal` and `DateTime` columns too  | 623 ms | 714 ms |
| Write in one `insert()`                                   | 731 ms | 823 ms |

Both transports return the same values. The native one converts `UInt64`, `Decimal` and `DateTime` in PHP, which takes
time.

### Many Inserts

A server of version 26.2 or later has `async_insert = 1` and `wait_for_async_insert = 1` by default. Each native
`insert()` then waits at least 50 ms for the queue of the server, about 64 ms in our measurement. With many batches, this
makes the native transport slower than HTTP. Time for 100 batches of 10,000 rows on a local 26.8 server:

| Transport                       | Time   |
|---------------------------------|--------|
| Native, default of the server   | 6.66 s |
| HTTP                            | 1.97 s |
| Native, `async_insert` set to 0 | 0.77 s |

If you write large batches one after the other, turn the queue off:

```php
<?php

use function Flow\ClickHouse\DSL\{
    clickhouse_client, clickhouse_extension_transport, clickhouse_native_connection_params
};

$client = clickhouse_client(clickhouse_extension_transport(clickhouse_native_connection_params(
    database: 'analytics',
    host: 'localhost',
    user: 'user',
    password: 'password',
    settings: ['async_insert' => '0'],
)));
```

In a DSN, write `?async_insert=0`. If many processes send small inserts, keep the default: the server joins them into
fewer parts.

### Native Timeouts

`clickhouse_curl_options()` is for HTTP only. The native transport takes its timeouts from four ClickHouse settings, in
seconds:

```php
<?php

use function Flow\ClickHouse\DSL\clickhouse_native_connection_params;

$parameters = clickhouse_native_connection_params(settings: [
    'connect_timeout' => '1',
    'send_timeout' => '30',
    'receive_timeout' => '30',
    'max_execution_time' => '60',
]);
```

### Limits

The native transport cannot read or write columns of these types:

- `Int256`, `UInt256`, `BFloat16`, and `Decimal` with more than 38 digits
- `JSON`, `Dynamic`, `Variant`, `Nested`
- `Geometry`, `LineString`, `MultiLineString`
- `Interval*`, `AggregateFunction`
- `LowCardinality`, except of `String`, `Nullable(String)` and `FixedString`
- `Map`, except of `String`, `UUID` and integers up to 64 bits. The values, but not the keys, can also be `Float32` and
  `Float64`

It also refuses an `Array`, a `Tuple` or a `Nullable` that contains one of them:

```text
Column "v" has ClickHouse type "Int256", which the clickhouse extension does not support. Cast the column in the query, or use clickhouse_curl_transport().
```

It cannot write these values. Use `clickhouse_curl_transport()` for them, with `NAN` and `INF` as the texts `'nan'` and
`'inf'`:

| Value                                                    | Error                                                                                                                    |
|----------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------|
| `Array(Array(T))`                                        | `Column "v" has ClickHouse type "Array(Array(UInt8))", which the clickhouse extension cannot write.`                     |
| `null` for `Nullable(Tuple(...))`                        | `Column "v" has a NULL for the type Nullable(Tuple(a UInt8)), which the clickhouse extension cannot write.`              |
| `Date32` before `1900-01-01` or after `2299-12-31`       | `Column "v" has the date 1850-01-02, and the clickhouse extension writes a Date32 only from 1900-01-01 to 2299-12-31.`   |
| `NAN` and `INF`                                          | `Column "v" has NaN or an infinite value, which the clickhouse extension cannot write.`                                  |

It cannot read the result of `SHOW`, `EXISTS` and `CHECK`:

```text
The clickhouse extension cannot read the result of the statement SHOW: its native protocol gives no column types for it. Read the same from a system table with SELECT (for example system.tables or system.columns), or use clickhouse_curl_transport().
```

Read a system table, or use the HTTP transport for the statement:

```php
<?php

use function Flow\ClickHouse\DSL\{clickhouse_client, clickhouse_connection_dsn, clickhouse_extension_transport};

$client = clickhouse_client(clickhouse_extension_transport(
    clickhouse_connection_dsn('clickhouse://user:password@localhost:9000/analytics'),
));

// instead of SHOW TABLES
$tables = $client->fetchAll('SELECT name FROM system.tables WHERE database = currentDatabase()');
```

## Explicit Parameters

```php
<?php

use function Flow\ClickHouse\DSL\clickhouse_connection_params;

$parameters = clickhouse_connection_params(
    database: 'analytics',
    host: 'clickhouse.example.com',
    port: 8443,
    user: 'app',
    password: 'secret',
    secure: true,
);
```

## Changing Parameters

Each `with*()` method returns new parameters:

```php
<?php

use function Flow\ClickHouse\DSL\clickhouse_connection_dsn;

$parameters = clickhouse_connection_dsn('http://user:password@localhost:8123/analytics')
    ->withDatabase('reports')
    ->withUser('reader')
    ->withPassword('other');

$parameters->withDatabaseSuffix('_test')->database(); // 'reports_test'
```

The other ones are `withHost()`, `withPort()`, `withSecure()` and `withSettings()`.

## ClickHouse Settings

The client sends these settings with every query:

```php
<?php

use function Flow\ClickHouse\DSL\{clickhouse_connection_dsn, clickhouse_connection_params};

$parameters = clickhouse_connection_dsn('http://user:password@localhost:8123/analytics?max_threads=4');

$parameters = clickhouse_connection_params(settings: ['max_threads' => '4', 'max_execution_time' => '60']);
```

The client controls the settings that decide how values are written and read, for example `readonly` and
`date_time_output_format`. It throws `InvalidArgumentException` for them.

## Timeouts, Compression, TLS and Proxy

```php
<?php

use function Flow\ClickHouse\DSL\{
    clickhouse_client, clickhouse_connection_dsn, clickhouse_curl_options, clickhouse_curl_transport
};

$client = clickhouse_client(clickhouse_curl_transport(
    clickhouse_connection_dsn('https://user:password@clickhouse.example.com/analytics'),
    clickhouse_curl_options()
        ->withConnectTimeout(1_000)
        ->withTimeout(60_000)
        ->withCompression()
        ->withCaInfo('/etc/ssl/clickhouse-ca.pem')
        ->withSslCertificate('/etc/ssl/client.pem', '/etc/ssl/client.key')
        ->withProxy('http://proxy.example.com:3128'),
));
```

| Method                                          | Default | Description                                              |
|-------------------------------------------------|---------|----------------------------------------------------------|
| `withConnectTimeout($milliseconds)`             | `5000`  | Time to open the connection                              |
| `withTimeout($milliseconds)`                    | `0`     | Time for the whole query with its result. `0` = no limit |
| `withCompression($enabled)`                     | off     | Ask the server for compressed results                    |
| `withCaInfo($path)`                             | system  | File with the certificate authorities                    |
| `withSslCertificate($certPath, $keyPath)`       | none    | Client certificate                                       |
| `withSslVerification($verifyPeer, $verifyHost)` | `true`  | Turn the checks off only for a local server              |
| `withProxy($proxy)`                             | none    | HTTP proxy. It must pass responses unchanged             |
