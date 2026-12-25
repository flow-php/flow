`Operation::UPDATE` finds the rows by the columns of `clickhouse_update_options()` and changes the other
columns of the batch. An update rewrites parts of the table, so use large batches.
