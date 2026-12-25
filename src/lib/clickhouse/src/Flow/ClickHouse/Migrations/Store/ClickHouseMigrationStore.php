<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations\Store;

use DateTimeImmutable;
use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Sql\Identifier;

use function array_map;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function Flow\ClickHouse\DSL\clickhouse_table_options;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_enum;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;

final readonly class ClickHouseMigrationStore implements MigrationStore
{
    public function __construct(
        private Configuration $configuration,
    ) {}

    public function executedMigrations(): ExecutedMigrations
    {
        if (!$this->isInitialized()) {
            return new ExecutedMigrations();
        }

        $rows = type_list(type_structure([
            'version' => type_string(),
            'state' => type_string(),
            'direction' => type_enum(Direction::class),
            'executed_at' => type_datetime(),
            'execution_time_ms' => type_integer(),
            'statements' => type_integer(),
            'error' => type_string(),
        ]))
            ->cast($this->configuration->client->fetchAll(
                "SELECT version, state, direction, executed_at, execution_time_ms, statements, error FROM {$this->identifier()} ORDER BY position",
            ));

        return new ExecutedMigrations(...array_map(static function (array $row): ExecutedMigration {
            $version = Version::fromString($row['version']);
            $at = DateTimeImmutable::createFromInterface($row['executed_at']);
            $time = $row['execution_time_ms'];

            return match ($row['state']) {
                'started' => ExecutedMigration::started($row['direction'], $version, $at),
                'executed' => ExecutedMigration::executed($version, $at, $time, $row['statements']),
                'failed' => ExecutedMigration::failed(
                    $row['direction'],
                    $version,
                    $at,
                    $time,
                    $row['statements'],
                    $row['error'],
                ),
                'reverted' => ExecutedMigration::reverted($version, $at, $time, $row['statements']),
                default => throw MigrationException::unknownState($row['version'], $row['state']),
            };
        }, $rows));
    }

    public function initialize(): void
    {
        $name = Identifier::databaseAndTable($this->table(), $this->database());

        $this->configuration->client->execute(
            clickhouse_table(
                $name['table'],
                [
                    clickhouse_column('position', 'UInt64'),
                    clickhouse_column('version', 'String'),
                    clickhouse_column('state', 'String'),
                    clickhouse_column('direction', 'String'),
                    clickhouse_column('executed_at', "DateTime64(6, 'UTC')"),
                    clickhouse_column('execution_time_ms', 'UInt64'),
                    clickhouse_column('statements', 'UInt32'),
                    clickhouse_column('error', 'String'),
                ],
                clickhouse_table_options(orderBy: ['position', 'version']),
                $name['database'],
            )->toSqlIfNotExists(),
        );
    }

    public function isInitialized(): bool
    {
        return $this->configuration->client->fetch('SELECT 1 AS found FROM system.tables WHERE database = {database:String} AND name = {table:String}', [
            'database' => $this->database(),
            'table' => $this->configuration->tableName,
        ]) !== null;
    }

    public function record(ExecutedMigration $migration): void
    {
        $client = $this->configuration->client;
        $version = (string) $migration->version;
        $position = $client->fetchScalarInt("SELECT max(position) FROM {$this->identifier()}") + 1;

        $client->insert(
            $this->table(),
            ['position', 'version', 'state', 'direction', 'executed_at', 'execution_time_ms', 'statements', 'error'],
            [[
                $position,
                $version,
                $migration->state,
                $migration->direction->value,
                $migration->executedAt,
                $migration->executionTimeMs ?? 0,
                $migration->statements,
                $migration->error ?? '',
            ]],
        );

        if (
            $client->fetch(
                "SELECT 1 AS found FROM {$this->identifier()} WHERE position = {position:UInt64} AND version = {version:String} AND state = {state:String}",
                ['position' => $position, 'version' => $version, 'state' => $migration->state],
            ) === null
        ) {
            throw MigrationException::rowNotReadBack($migration);
        }
    }

    public function reset(): void
    {
        $this->configuration->client->execute("TRUNCATE TABLE {$this->identifier()}");
    }

    private function database(): string
    {
        return $this->configuration->versionTableDatabase();
    }

    private function identifier(): string
    {
        return Identifier::table($this->table());
    }

    private function table(): string
    {
        return $this->database() . '.' . $this->configuration->tableName;
    }
}
