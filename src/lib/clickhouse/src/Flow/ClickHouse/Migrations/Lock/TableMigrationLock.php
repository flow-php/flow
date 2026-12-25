<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Lock;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Sql\Identifier;

use function bin2hex;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\Types\DSL\type_string;
use function gethostname;
use function getmypid;
use function gmdate;
use function preg_replace;
use function random_bytes;
use function sprintf;
use function str_ends_with;

final readonly class TableMigrationLock implements MigrationLock
{
    private const int DISTRIBUTED_DDL_TIMEOUT = 159;

    private const int NO_ANSWER = 0;

    private const int TABLE_ALREADY_EXISTS = 57;

    private string $token;

    public function __construct(
        private Client $client,
    ) {
        $this->token = ' (token ' . bin2hex(random_bytes(8)) . ')';
    }

    public static function tableNameFor(string $versionTable): string
    {
        return $versionTable . '_lock';
    }

    public function acquire(string $name): bool
    {
        $this->refuseSeparateServers($name);

        try {
            $this->client->execute($this->table($name)->toSql());
        } catch (QueryException $e) {
            return match ($e->getCode()) {
                self::TABLE_ALREADY_EXISTS => false,
                self::DISTRIBUTED_DDL_TIMEOUT => $this->isOwn($this->comment($name) ?? ''),
                self::NO_ANSWER => $this->isOwn($this->comment($name) ?? throw $e),
                default => throw $e,
            };
        }

        return true;
    }

    public function holder(string $name): ?string
    {
        $comment = $this->comment($name);

        if ($comment === null) {
            return null;
        }

        return sprintf(
            '%s. If it does not run any more: DROP TABLE %s.',
            $comment === '' ? 'a table without a comment' : preg_replace('/ \(token \w+\)$/D', '', $comment),
            $this->quotedTable($name),
        );
    }

    public function release(string $name): void
    {
        if (!$this->isOwn($this->comment($name) ?? '')) {
            throw MigrationException::lockNotHeld($name, $this->quotedTable($name));
        }

        try {
            $this->client->execute($this->table($name)->toDropSql());
        } catch (QueryException $e) {
            $comment = $this->comment($name);

            // the server can remove the table and still answer with an error
            if ($comment !== null) {
                throw $this->isOwn($comment)
                    ? MigrationException::lockStillHeld($name, $this->quotedTable($name), $e)
                    : MigrationException::lockNotHeld($name, $this->quotedTable($name));
            }
        }
    }

    private function comment(string $name): ?string
    {
        $row = $this->client->fetch(
            'SELECT comment FROM system.tables WHERE database = {database:String} AND name = {table:String}',
            $this->databaseAndTable($name),
        );

        return $row === null ? null : type_string()->assert($row['comment']);
    }

    /**
     * @return array{database: string, table: string}
     */
    private function databaseAndTable(string $name): array
    {
        return Identifier::databaseAndTable(self::tableNameFor($name), $this->client->parameters()->database());
    }

    private function isOwn(string $comment): bool
    {
        return str_ends_with($comment, $this->token);
    }

    private function quotedTable(string $name): string
    {
        $lock = $this->databaseAndTable($name);

        return Identifier::name($lock['database']) . '.' . Identifier::name($lock['table']);
    }

    private function refuseSeparateServers(string $name): void
    {
        $hosts = $this->client->fetchScalarInt(
            'SELECT max(hosts) AS hosts FROM (SELECT uniqExact(host_name, port) AS hosts FROM system.clusters GROUP BY cluster HAVING max(is_local) = 1)',
        );

        if ($hosts <= 1) {
            return;
        }

        $database = Identifier::databaseAndTable($name, $this->client->parameters()->database())['database'];
        $row = $this->client->fetch('SELECT engine FROM system.databases WHERE name = {database:String}', [
            'database' => $database,
        ]);

        if ($row !== null && $row['engine'] !== 'Replicated') {
            throw MigrationException::lockOnSeparateServers($hosts, $database, type_string()->assert($row['engine']));
        }
    }

    private function table(string $name): Table
    {
        $lock = $this->databaseAndTable($name);

        return clickhouse_table(
            $lock['table'],
            [clickhouse_column('id', 'UInt8')],
            clickhouse_table_options('Memory', comment: sprintf(
                '%s, process %d, since %s UTC%s',
                (string) gethostname(),
                (int) getmypid(),
                gmdate('Y-m-d H:i:s'),
                $this->token,
            )),
            $lock['database'],
        );
    }
}
