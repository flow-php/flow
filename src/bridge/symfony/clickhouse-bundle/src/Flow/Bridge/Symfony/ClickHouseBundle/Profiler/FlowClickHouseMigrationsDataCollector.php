<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Profiler;

use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\MigrationStatus;
use Flow\ClickHouse\Migrations\Migrator;
use Override;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\HttpKernel\DataCollector\DataCollector;
use Throwable;

use function array_map;
use function array_values;
use function count;
use function iterator_to_array;

/**
 * @type MigrationRow = array{version: string, name: string, state: string, executedAt: null|string, executionTimeMs: null|int, error: null|string, direction: null|string}
 * @type ConfigurationData = array{tableName: string, tableDatabase: string, directory: string, namespace: string, mode: string}
 */
final class FlowClickHouseMigrationsDataCollector extends DataCollector
{
    public function __construct(
        private readonly string $connection,
        private readonly Migrator $migrator,
        private readonly Configuration $configuration,
    ) {}

    #[Override]
    public function collect(Request $request, Response $response, ?Throwable $exception = null): void
    {
        if ($this->data !== []) {
            return;
        }

        try {
            $status = $this->migrator->status();

            $this->data = [
                'connection' => $this->connection,
                'total' => count($status),
                'executed' => count($status->executed()),
                'failed' => count($status->failed()),
                'pending' => count($status->pending()),
                'unavailable' => count($status->unavailable()),
                'migrations' => array_map(static fn(MigrationStatus $migration): array => [
                    'version' => (string) $migration->version,
                    'name' => $migration->name,
                    'state' => $migration->state->value,
                    'executedAt' => $migration->executedAt?->format('Y-m-d H:i:s'),
                    'executionTimeMs' => $migration->executionTimeMs,
                    'error' => $migration->error,
                    'direction' => $migration->direction?->value,
                ], array_values(iterator_to_array($status))),
                'configuration' => [
                    'tableName' => $this->configuration->tableName,
                    'tableDatabase' => $this->configuration->versionTableDatabase(),
                    'directory' => $this->configuration->migrationsDirectory,
                    'namespace' => $this->configuration->migrationsNamespace,
                    'mode' => $this->configuration->mode->value,
                ],
                'error' => null,
            ];
        } catch (Throwable $e) {
            $this->data = ['connection' => $this->connection, 'error' => $e->getMessage()];
        }
    }

    #[Override]
    public function getName(): string
    {
        return 'flow_clickhouse_migrations';
    }

    #[Override]
    public function reset(): void
    {
        $this->data = [];
    }

    /**
     * @return null|ConfigurationData
     */
    public function getConfiguration(): ?array
    {
        // @mago-expect analysis:mixed-return-statement
        return $this->data['configuration'] ?? null;
    }

    public function getConnection(): string
    {
        // @mago-expect analysis:mixed-return-statement
        return $this->data['connection'] ?? '';
    }

    public function getError(): ?string
    {
        // @mago-expect analysis:mixed-return-statement
        return $this->data['error'] ?? null;
    }

    public function getExecutedCount(): int
    {
        return (int) ($this->data['executed'] ?? 0);
    }

    public function getFailedCount(): int
    {
        return (int) ($this->data['failed'] ?? 0);
    }

    /**
     * @return list<MigrationRow>
     */
    public function getMigrations(): array
    {
        // @mago-expect analysis:mixed-return-statement
        return $this->data['migrations'] ?? [];
    }

    public function getPendingCount(): int
    {
        return (int) ($this->data['pending'] ?? 0);
    }

    public function getTotalCount(): int
    {
        return (int) ($this->data['total'] ?? 0);
    }

    public function getUnavailableCount(): int
    {
        return (int) ($this->data['unavailable'] ?? 0);
    }
}
