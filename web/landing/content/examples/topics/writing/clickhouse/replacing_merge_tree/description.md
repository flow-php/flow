ClickHouse has no `ON CONFLICT`. Insert the new version of a row into a `ReplacingMergeTree`: rows with the same
`ORDER BY` key are versions of one row. Read with `FINAL`, so the second load leaves five rows, not seven.
