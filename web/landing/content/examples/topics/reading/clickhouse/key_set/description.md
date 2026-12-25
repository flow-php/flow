`from_clickhouse_key_set()` runs one query per page, and each page starts after the last key of the page
before. The keys must be unique together. A ClickHouse primary key is not unique by itself.
