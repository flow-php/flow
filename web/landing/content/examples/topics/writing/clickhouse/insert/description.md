`to_clickhouse_table()` sends each batch as one INSERT. Batches of 10,000 to 100,000 rows are good: set
the size with `batchSize()`. `to_clickhouse_schema_table()` creates the table from a Flow schema.
