`from_clickhouse_limit_offset()` pages through the result of your own query. The key set gives the
order, so the query has no `ORDER BY`. Use it for small results: each page reads the rows before it again.
