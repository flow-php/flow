<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Infrastructure\PgSql;

use Flow\PostgreSql\Client\Exception\QueryException;
use Flow\PostgreSql\Client\Types\ValueConverters;
use Generator;
use PgSql\Connection;

use function pg_cancel_query;
use function pg_fetch_all;
use function pg_free_result;
use function pg_get_result;
use function pg_result_status;
use function pg_send_query_params;
use function pg_set_chunked_rows_size;

use const PGSQL_COMMAND_OK;
use const PGSQL_COPY_IN;
use const PGSQL_COPY_OUT;
use const PGSQL_EMPTY_QUERY;
use const PGSQL_FATAL_ERROR;
use const PGSQL_NONFATAL_ERROR;

final class PgSqlStream
{
    private bool $completed = false;

    private bool $resultsPending = false;

    /**
     * @param array<int, null|string> $parameters converted by PgSqlClient::convertParameters()
     * @param array<int, string> $typeNames oid => type name, from PgSqlClient::streamedTypeNames()
     */
    public function __construct(
        private readonly Connection $connection,
        public readonly string $query,
        private readonly array $parameters,
        private readonly array $typeNames,
        private readonly ValueConverters $valueConverters,
    ) {}

    public function cancel(): void
    {
        if ($this->resultsPending) {
            $this->resultsPending = false;
            // false is ignored: pg_cancel_query() reads the remaining results either way
            @pg_cancel_query($this->connection);
        }
    }

    public function completed(): bool
    {
        return $this->completed;
    }

    /**
     * @return Generator<int, array<string, mixed>, mixed, void>
     */
    public function rows(): Generator
    {
        $results = new PgSqlResults($this->connection);

        if (@pg_send_query_params($this->connection, $this->query, $this->parameters) === false) {
            throw QueryException::executionFailed($this->query, $results->error(null));
        }

        $this->resultsPending = true;
        // chunked mode applies only between the send and the first pg_get_result()
        pg_set_chunked_rows_size($this->connection, 1_000);
        $columns = null;

        // cancel() from rollBack() or close() ends the loop while a chunk is yielded
        while ($this->resultsPending) {
            $chunk = pg_get_result($this->connection);

            if ($chunk === false) {
                $this->resultsPending = false;
                $this->completed = true;

                return;
            }

            $status = pg_result_status($chunk);

            if ($status === PGSQL_FATAL_ERROR || $status === PGSQL_NONFATAL_ERROR) {
                $error = $results->error($chunk);
                pg_free_result($chunk);
                $results->drain();
                $this->resultsPending = false;

                throw QueryException::executionFailed($this->query, $error);
            }

            if ($status === PGSQL_COPY_OUT || $status === PGSQL_COPY_IN) {
                pg_free_result($chunk);
                $results->endCopy($status);
                $this->resultsPending = false;

                throw QueryException::copyNotSupported($this->query);
            }

            if ($status === PGSQL_COMMAND_OK || $status === PGSQL_EMPTY_QUERY) {
                pg_free_result($chunk);
                $results->drain();
                $this->resultsPending = false;

                throw QueryException::streamWithoutRows($this->query);
            }

            $columns ??= ConvertingColumns::byOid($chunk, $this->typeNames, $this->valueConverters);

            foreach (pg_fetch_all($chunk) ?: [] as $row) {
                yield $columns->convert($row);
            }

            pg_free_result($chunk);
        }
    }
}
