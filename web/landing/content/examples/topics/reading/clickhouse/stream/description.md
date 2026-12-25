`from_clickhouse_stream()` runs one query and reads its result as a stream, so memory holds one batch
of rows. Query parameters have a name and a ClickHouse type: `{from:DateTime}`.
