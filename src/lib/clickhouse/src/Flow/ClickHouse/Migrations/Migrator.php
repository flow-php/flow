<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

use DateTimeImmutable;
use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Exception\MigrationLockedException;
use Flow\ClickHouse\Exception\UnresolvedMigrationException;
use Flow\ClickHouse\Migrations\Repository\AvailableMigration;
use Flow\ClickHouse\Migrations\Repository\MigrationRepository;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Store\ExecutedMigrations;
use Flow\ClickHouse\Migrations\Store\MigrationStore;
use Throwable;

use function array_reverse;
use function count;
use function hrtime;
use function intdiv;

final readonly class Migrator
{
    public function __construct(
        private MigrationRepository $repository,
        private MigrationStore $store,
        private Configuration $configuration,
    ) {}

    /**
     * @throws MigrationException
     */
    public function executeVersion(Version $version, Direction $direction, bool $dryRun = false): ExecutionResult
    {
        if ($dryRun) {
            return $this->dryRun($this->planVersion($version, $direction));
        }

        return $this->locked(function () use ($version, $direction): ExecutionResult {
            $this->store->initialize();

            return $this->run($this->planVersion($version, $direction));
        });
    }

    /**
     * @throws MigrationException
     *
     * @return list<ExecutionResult> the last one has the error of a migration that failed
     */
    public function migrate(?Version $to = null, bool $dryRun = false): array
    {
        if ($dryRun) {
            return $this->untilFailure($this->plans($to), $this->dryRun(...));
        }

        return $this->locked(function () use ($to): array {
            $this->store->initialize();

            return $this->untilFailure($this->plans($to), $this->run(...));
        });
    }

    /**
     * @param MigrationState $state PENDING or EXECUTED
     *
     * @throws MigrationException
     */
    public function resolve(Version $version, MigrationState $state): void
    {
        if ($state !== MigrationState::PENDING && $state !== MigrationState::EXECUTED) {
            throw MigrationException::cannotResolveTo($state);
        }

        $this->locked(function () use ($version, $state): null {
            $executed = $this->store->executedMigrations();

            if (!$executed->has($version)) {
                throw MigrationException::nothingToResolve($version, false);
            }

            $row = $executed->get($version);

            if ($row->state === 'executed') {
                throw MigrationException::nothingToResolve($version, true);
            }

            $time = $row->executionTimeMs ?? 0;

            $this->store->record(
                $state === MigrationState::PENDING
                    ? ExecutedMigration::reverted($version, new DateTimeImmutable(), $time, $row->statements)
                    : ExecutedMigration::executed($version, new DateTimeImmutable(), $time, $row->statements),
            );

            return null;
        });
    }

    public function status(): MigrationStatusList
    {
        $available = $this->repository->all();
        $executed = $this->store->executedMigrations();
        $statuses = [];

        foreach ($available as $migration) {
            $statuses[] = $executed->has($migration->version)
                ? $this->statusOf($executed->get($migration->version), $migration->name, MigrationState::EXECUTED)
                : new MigrationStatus($migration->version, $migration->name, MigrationState::PENDING, null);
        }

        foreach ($executed as $row) {
            if (!$available->has($row->version)) {
                $statuses[] = $this->statusOf($row, (string) $row->version, MigrationState::UNAVAILABLE);
            }
        }

        return new MigrationStatusList(...$statuses);
    }

    private function dryRun(MigrationPlan $plan): ExecutionResult
    {
        $log = new StatementLog();
        $client = $this->configuration->client;

        return $this->execute(
            $plan,
            new MigrationContext(
                $client->withTransport(new ReadOnlyTransport($client->transport(), $log)),
                $this->configuration->attributes,
            ),
            $log,
        );
    }

    private function execute(MigrationPlan $plan, MigrationContext $context, StatementLog $log): ExecutionResult
    {
        $start = (int) hrtime(true);
        $error = null;

        try {
            match ($plan->direction) {
                Direction::UP => $plan->migration->migrate($context),
                Direction::DOWN => $plan->rollback === null
                    ? throw MigrationException::irreversibleMigration($plan->version)
                    : $plan->rollback->rollback($context),
            };
        } catch (Throwable $e) {
            $error = $e;
        }

        return new ExecutionResult(
            $plan->version,
            $plan->direction,
            intdiv((int) hrtime(true) - $start, 1_000_000),
            $log->statements(),
            $error,
        );
    }

    /**
     * @template T
     *
     * @param callable(): T $run
     *
     * @return T
     */
    private function locked(callable $run): mixed
    {
        $lock = $this->configuration->lock;
        $name = $this->configuration->versionTableDatabase() . '.' . $this->configuration->tableName;

        if (!$lock->acquire($name)) {
            throw MigrationLockedException::heldBy($name, $lock->holder($name));
        }

        try {
            $result = $run();
        } catch (Throwable $e) {
            try {
                $lock->release($name);
            } catch (Throwable) {
            }

            throw $e;
        }

        $lock->release($name);

        return $result;
    }

    /**
     * @return list<MigrationPlan>
     */
    private function plans(?Version $to): array
    {
        $available = $this->repository->all();
        $executed = $this->store->executedMigrations();
        $this->refuseUnresolved($executed);
        $latest = $executed->latest()?->version;
        $newest = $available->last()?->version;
        $target = $to ?? $newest;

        if ($target === null) {
            return [];
        }

        if ($newest !== null && $newest->isAfter($target) && $latest !== null && $latest->isAfter($target)) {
            $rollbacks = [];

            foreach ($executed as $row) {
                if ($row->version->isAfter($target)) {
                    $rollbacks[] = $this->plan($this->repository->get($row->version), Direction::DOWN);
                }
            }

            return array_reverse($rollbacks);
        }

        $pending = [];
        $outOfOrder = [];

        foreach ($available->upTo($target) as $migration) {
            if ($executed->has($migration->version)) {
                continue;
            }

            $pending[] = $this->plan($migration, Direction::UP);

            if ($latest !== null && $latest->isAfter($migration->version)) {
                $outOfOrder[] = $migration->version;
            }
        }

        if ($latest !== null && $outOfOrder !== [] && $this->configuration->mode === MigrationMode::STRICT_ORDER) {
            throw MigrationException::outOfOrder($latest, ...$outOfOrder);
        }

        return $pending;
    }

    private function plan(AvailableMigration $migration, Direction $direction): MigrationPlan
    {
        return new MigrationPlan($migration->version, $migration->migration, $migration->rollback, $direction);
    }

    private function planVersion(Version $version, Direction $direction): MigrationPlan
    {
        $available = $this->repository->get($version);
        $executed = $this->store->executedMigrations();
        $this->refuseUnresolved($executed);

        if ($direction === Direction::UP && $executed->has($version)) {
            throw MigrationException::alreadyExecuted($version);
        }

        if ($direction === Direction::DOWN && !$executed->has($version)) {
            throw MigrationException::notExecuted($version);
        }

        return $this->plan($available, $direction);
    }

    private function refuseUnresolved(ExecutedMigrations $executed): void
    {
        foreach ($executed as $row) {
            if ($row->state === 'started') {
                throw UnresolvedMigrationException::started($row->direction, $row->version, $row->executedAt);
            }

            if ($row->state === 'failed') {
                throw UnresolvedMigrationException::failed(
                    $row->direction,
                    $row->version,
                    $row->statements,
                    (string) $row->error,
                );
            }
        }
    }

    private function run(MigrationPlan $plan): ExecutionResult
    {
        $log = new StatementLog();
        $client = $this->configuration->client;
        $context = new MigrationContext(
            $client->withTransport(new LoggedTransport($client->transport(), $log)),
            $this->configuration->attributes,
        );

        // nothing runs without a rollback, so nothing blocks the next run
        if ($plan->direction === Direction::DOWN && $plan->rollback === null) {
            return $this->execute($plan, $context, $log);
        }

        $this->store->record(ExecutedMigration::started($plan->direction, $plan->version, new DateTimeImmutable()));
        $result = $this->execute($plan, $context, $log);
        $statements = count($result->statements);
        $time = $result->executionTimeMs;

        if ($result->error === null) {
            $this->store->record(match ($plan->direction) {
                Direction::UP => ExecutedMigration::executed(
                    $plan->version,
                    new DateTimeImmutable(),
                    $time,
                    $statements,
                ),
                Direction::DOWN => ExecutedMigration::reverted(
                    $plan->version,
                    new DateTimeImmutable(),
                    $time,
                    $statements,
                ),
            });

            return $result;
        }

        $message = $result->error->getMessage() === '' ? $result->error::class : $result->error->getMessage();

        // the row "started" blocks the next run too, and the first error must come out
        try {
            $this->store->record(ExecutedMigration::failed(
                $plan->direction,
                $plan->version,
                new DateTimeImmutable(),
                $time,
                $statements,
                $message,
            ));
        } catch (Throwable) {
        }

        return new ExecutionResult(
            $plan->version,
            $plan->direction,
            $time,
            $result->statements,
            UnresolvedMigrationException::failed(
                $plan->direction,
                $plan->version,
                $statements,
                $message,
                $result->error,
            ),
        );
    }

    private function statusOf(ExecutedMigration $row, string $name, MigrationState $finished): MigrationStatus
    {
        return new MigrationStatus(
            $row->version,
            $name,
            $row->state === 'executed' ? $finished : MigrationState::FAILED,
            $row->executedAt,
            $row->executionTimeMs,
            $row->error,
            $row->direction,
        );
    }

    /**
     * @param list<MigrationPlan> $plans
     * @param callable(MigrationPlan): ExecutionResult $execute
     *
     * @return list<ExecutionResult>
     */
    private function untilFailure(array $plans, callable $execute): array
    {
        $results = [];

        foreach ($plans as $plan) {
            $result = $execute($plan);
            $results[] = $result;

            if (!$result->isSuccessful()) {
                break;
            }
        }

        return $results;
    }
}
