<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations;

use Closure;
use DateTimeImmutable;
use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Exception\MigrationLockedException;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Exception\UnresolvedMigrationException;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\ExecutionResult;
use Flow\ClickHouse\Migrations\MigrationContext;
use Flow\ClickHouse\Migrations\MigrationMode;
use Flow\ClickHouse\Migrations\MigrationState;
use Flow\ClickHouse\Migrations\MigrationStatus;
use Flow\ClickHouse\Migrations\Migrator;
use Flow\ClickHouse\Migrations\Repository\AvailableMigration;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Tests\Context\MigratorContext;
use Flow\ClickHouse\Tests\Double\CallbackMigration;
use Flow\ClickHouse\Tests\Mother\AvailableMigrationMother;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use stdClass;

use function array_map;
use function Flow\Types\DSL\type_instance_of;
use function iterator_to_array;

final class MigratorTest extends TestCase
{
    /**
     * @return iterable<string, array{Closure(Migrator): mixed}>
     */
    public static function runs(): iterable
    {
        yield 'migrate' => [static fn(Migrator $migrator): array => $migrator->migrate()];
        yield 'migrate, dry run' => [static fn(Migrator $migrator): array => $migrator->migrate(dryRun: true)];
        yield 'one version' => [
            static fn(Migrator $migrator): ExecutionResult => $migrator->executeVersion(
                Version::fromString('2'),
                Direction::UP,
            ),
        ];
        yield 'one version, dry run' => [
            static fn(Migrator $migrator): ExecutionResult => $migrator->executeVersion(
                Version::fromString('2'),
                Direction::UP,
                true,
            ),
        ];
    }

    /**
     * @return iterable<string, array{ExecutedMigration, string}>
     */
    public static function unresolved(): iterable
    {
        $at = new DateTimeImmutable('2027-01-04 13:00:00 +01:00');
        $version = Version::fromString('1');
        $advice = "\nRepair the database, then call \$migrator->resolve() with PENDING to run it again, or with EXECUTED to go on.";

        yield 'started' => [
            ExecutedMigration::started(Direction::UP, $version, $at),
            'Migration "1" started at 2027-01-04 12:00:00 UTC and has no end. Look at the database, then call $migrator->resolve().',
        ];
        yield 'failed at statement 1' => [
            ExecutedMigration::failed(Direction::UP, $version, $at, 5, 0, 'The error.'),
            "Migration \"1\" failed at statement 1: The error.\nNo statement before it is applied." . $advice,
        ];
        yield 'failed at statement 2' => [
            ExecutedMigration::failed(Direction::UP, $version, $at, 5, 1, 'The error.'),
            "Migration \"1\" failed at statement 2: The error.\nStatement 1 is applied, and ClickHouse cannot roll it back."
                . $advice,
        ];
        yield 'failed at statement 4' => [
            ExecutedMigration::failed(Direction::UP, $version, $at, 5, 3, 'The error.'),
            "Migration \"1\" failed at statement 4: The error.\nStatements 1 to 3 are applied, and ClickHouse cannot roll them back."
                . $advice,
        ];
    }

    public function test_attributes_are_in_the_context(): void
    {
        $service = new stdClass();
        $context = new MigratorContext();
        $context
            ->migrator([
                new AvailableMigration(
                    Version::fromString('1'),
                    'name',
                    new CallbackMigration(static function (MigrationContext $migration) use ($service): void {
                        static::assertSame($service, $migration->attribute('service'));
                        static::assertSame('shop', $migration->client->parameters()->database());
                    }),
                    null,
                ),
            ], attributes: ['service' => $service])
            ->migrate();

        static::assertSame(['started 1', 'executed 1'], $context->states());
    }

    public function test_calls_in_their_order(): void
    {
        $context = new MigratorContext();
        $results = $context->migrator([
            new AvailableMigration(
                Version::fromString('1'),
                'name',
                new CallbackMigration(static function () use ($context): void {
                    $context->calls->append('statements');
                }),
                null,
            ),
        ])->migrate();

        static::assertSame(
            [
                'acquire shop.flow_migrations',
                'initialize',
                'started 1',
                'statements',
                'executed 1',
                'release shop.flow_migrations',
            ],
            $context->calls->getArrayCopy(),
        );
        static::assertCount(1, $results);
        static::assertTrue($results[0]->isSuccessful());
    }

    public function test_dry_run(): void
    {
        $context = new MigratorContext();
        $context->transport->willStream([], [])->willStream([], [])->willStream([], []);
        $results = $context->migrator([
            AvailableMigrationMother::withStatements('1', ['CREATE TABLE a', 'CREATE TABLE b']),
            AvailableMigrationMother::withStatements('2', ['DROP TABLE a']),
        ])->migrate(dryRun: true);

        static::assertSame(
            [['CREATE TABLE a', 'CREATE TABLE b'], ['DROP TABLE a']],
            array_map(static fn(ExecutionResult $result): array => $result->statements, $results),
        );
        static::assertTrue($results[0]->isSuccessful());
        static::assertTrue($results[1]->isSuccessful());
        static::assertSame([], $context->calls->getArrayCopy());
        static::assertSame(['stream', 'stream', 'stream'], $context->transport->calls);
        static::assertSame('EXPLAIN AST CREATE TABLE a', $context->transport->queries[0]['sql']);
    }

    public function test_dry_run_of_one_version(): void
    {
        $context = new MigratorContext();
        $context->executed('1');
        $context->transport->willStream([], []);

        static::assertSame(
            ['DROP TABLE a'],
            $context->migrator([
                AvailableMigrationMother::withStatements('1', down: ['DROP TABLE a']),
            ])->executeVersion(Version::fromString('1'), Direction::DOWN, true)->statements,
        );
        static::assertSame([], $context->calls->getArrayCopy());
        static::assertSame(['stream'], $context->transport->calls);
    }

    public function test_dry_run_with_a_syntax_error(): void
    {
        $context = new MigratorContext();
        $error = QueryException::refused(400, 'Code: 62. DB::Exception: Syntax error.', 'CREAT', null);
        $context->transport->willStream([], [])->willRefuse($error);
        $results = $context->migrator([
            AvailableMigrationMother::withStatements('1', ['CREATE TABLE a']),
            AvailableMigrationMother::withStatements('2', ['CREAT TABLE b']),
            AvailableMigrationMother::withStatements('3', ['CREATE TABLE c']),
        ])->migrate(dryRun: true);

        static::assertCount(2, $results);
        static::assertSame($error, $results[1]->error);
        static::assertSame([], $results[1]->statements);
        static::assertSame([], $context->calls->getArrayCopy());
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function test_execute_version_down_of_a_version_that_is_not_executed(bool $dryRun): void
    {
        $this->expectExceptionObject(
            new MigrationException('Migration "1" is not executed, there is nothing to roll back.'),
        );

        new MigratorContext()->migrator([AvailableMigrationMother::withStatements('1')])->executeVersion(
            Version::fromString('1'),
            Direction::DOWN,
            $dryRun,
        );
    }

    public function test_execute_version_down(): void
    {
        $context = new MigratorContext();
        $context->executed('1');
        $context->willRunStatements(1);
        $result = $context->migrator([
            AvailableMigrationMother::withStatements('1', down: ['DROP TABLE a']),
        ])->executeVersion(Version::fromString('1'), Direction::DOWN);

        static::assertTrue($result->isSuccessful());
        static::assertSame(Direction::DOWN, $result->direction);
        static::assertSame(['DROP TABLE a'], $result->statements);
        static::assertSame(['executed 1', 'started 1', 'reverted 1'], $context->states());
        static::assertSame(1, $context->store->records[2]->statements);
    }

    public function test_execute_version_that_does_not_exist(): void
    {
        $this->expectExceptionObject(new MigrationException('Migration version "1" not found.'));

        new MigratorContext()
            ->migrator()
            ->executeVersion(Version::fromString('1'), Direction::DOWN);
    }

    public function test_execute_version_up(): void
    {
        $context = new MigratorContext();
        $context->willRunStatements(2);

        static::assertSame(
            ['CREATE TABLE a', 'CREATE TABLE b'],
            $context->migrator([
                AvailableMigrationMother::withStatements('1', ['CREATE TABLE a', 'CREATE TABLE b']),
                AvailableMigrationMother::withStatements('2'),
            ])->executeVersion(Version::fromString('1'), Direction::UP)->statements,
        );
        static::assertSame(
            ['acquire shop.flow_migrations', 'initialize', 'started 1', 'executed 1', 'release shop.flow_migrations'],
            $context->calls->getArrayCopy(),
        );
        static::assertSame(2, $context->store->records[1]->statements);
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function test_execute_version_up_of_an_executed_version(bool $dryRun): void
    {
        $context = new MigratorContext();
        $context->executed('1');

        $this->expectExceptionObject(
            new MigrationException('Migration "1" is already executed. Roll it back first to execute it again.'),
        );

        $context->migrator([AvailableMigrationMother::withStatements('1')])->executeVersion(
            Version::fromString('1'),
            Direction::UP,
            $dryRun,
        );
    }

    public function test_failure_at_the_third_statement(): void
    {
        $context = new MigratorContext();
        $error = QueryException::refused(404, 'Code: 60. DB::Exception: Unknown table.', 'DROP TABLE c', null);
        $context->willRunStatements(2);
        $context->transport->willRefuse($error);
        $results = $context->migrator([
            AvailableMigrationMother::withStatements('1', ['CREATE TABLE a', 'CREATE TABLE b', 'DROP TABLE c']),
            AvailableMigrationMother::withStatements('2', ['CREATE TABLE d']),
        ])->migrate();

        static::assertCount(1, $results);
        static::assertFalse($results[0]->isSuccessful());
        static::assertSame(['CREATE TABLE a', 'CREATE TABLE b'], $results[0]->statements);
        static::assertInstanceOf(UnresolvedMigrationException::class, $results[0]->error);
        static::assertSame(
            "Migration \"1\" failed at statement 3: ClickHouse refused the query (code 60): Unknown table. Query: DROP TABLE c\nStatements 1 to 2 are applied, and ClickHouse cannot roll them back.\nRepair the database, then call \$migrator->resolve() with PENDING to run it again, or with EXECUTED to go on.",
            $results[0]->error->getMessage(),
        );
        static::assertSame($error, $results[0]->error->getPrevious());
        static::assertSame(['started 1', 'failed 1'], $context->states());
        static::assertSame(2, $context->store->records[1]->statements);
        static::assertSame($error->getMessage(), $context->store->records[1]->error);
        static::assertSame('release shop.flow_migrations', $context->calls[4]);
    }

    public function test_failure_before_the_first_statement(): void
    {
        $context = new MigratorContext();
        $error = new RuntimeException('No service.');
        $results = $context->migrator([
            new AvailableMigration(
                Version::fromString('1'),
                'name',
                new CallbackMigration(static function () use ($error): void {
                    throw $error;
                }),
                null,
            ),
        ])->migrate();

        static::assertSame($error, $results[0]->error?->getPrevious());
        static::assertSame([], $results[0]->statements);
        static::assertSame(['started 1', 'failed 1'], $context->states());
        static::assertSame(0, $context->store->records[1]->statements);
        static::assertSame('No service.', $context->store->records[1]->error);
    }

    public function test_failure_with_an_empty_message_is_named_by_the_class_of_its_exception(): void
    {
        $context = new MigratorContext();
        $results = $context->migrator([
            new AvailableMigration(
                Version::fromString('1'),
                'name',
                new CallbackMigration(static function (): void {
                    throw new RuntimeException('');
                }),
                null,
            ),
        ])->migrate();

        static::assertSame(['started 1', 'failed 1'], $context->states());
        static::assertSame(RuntimeException::class, $context->store->records[1]->error);
        static::assertSame(
            RuntimeException::class,
            type_instance_of(UnresolvedMigrationException::class)->assert($results[0]->error)->error,
        );
        static::assertStringContainsString(
            'Migration "1" failed at statement 1: RuntimeException',
            $results[0]->error->getMessage(),
        );
    }

    public function test_migrate_to_a_target_without_a_migration_file_plans_nothing(): void
    {
        $context = new MigratorContext();
        $context->executed('1', '2');

        static::assertSame([], $context->migrator()->migrate(Version::fromString('1')));
        static::assertSame(['executed 1', 'executed 2'], $context->states());
        static::assertSame(
            ['acquire shop.flow_migrations', 'initialize', 'release shop.flow_migrations'],
            $context->calls->getArrayCopy(),
        );
    }

    public function test_failure_that_cannot_be_recorded(): void
    {
        $context = new MigratorContext();
        $error = QueryException::cannotConnect('http://localhost:8123', 7, 'CREATE TABLE a');
        $context->transport->willRefuse($error);
        $context->store->failures['failed'] = new RuntimeException('The store does not answer.');

        static::assertSame(
            $error,
            $context->migrator([
                AvailableMigrationMother::withStatements('1', ['CREATE TABLE a']),
            ])->migrate()[0]->error?->getPrevious(),
        );
        static::assertSame(['started 1'], $context->states());
    }

    #[DataProvider('runs')]
    public function test_holder_of_the_lock_is_not_read_after_success(Closure $run): void
    {
        $context = new MigratorContext();
        $run($context->migrator([AvailableMigrationMother::withStatements('2')]));

        static::assertNotContains('holder shop.flow_migrations', $context->calls->getArrayCopy());
    }

    #[TestWith([null])]
    #[TestWith(['web-1, process 4711'])]
    public function test_lock_that_is_held(?string $holder): void
    {
        $context = new MigratorContext();
        $context->lock->acquired = false;
        $context->lock->holder = $holder;
        $migrator = $context->migrator([AvailableMigrationMother::withStatements('1')]);

        foreach ([
            static fn(): array => $migrator->migrate(),
            static fn(): ExecutionResult => $migrator->executeVersion(Version::fromString('1'), Direction::UP),
            static fn() => $migrator->resolve(Version::fromString('1'), MigrationState::PENDING),
        ] as $run) {
            $context->calls->exchangeArray([]);

            try {
                $run();
                static::fail('The held lock was ignored.');
            } catch (MigrationLockedException $e) {
                static::assertSame(
                    MigrationLockedException::heldBy('shop.flow_migrations', $holder)->getMessage(),
                    $e->getMessage(),
                );
            }

            static::assertSame(
                ['acquire shop.flow_migrations', 'holder shop.flow_migrations'],
                $context->calls->getArrayCopy(),
            );
        }
    }

    public function test_lock_that_throws(): void
    {
        $context = new MigratorContext();
        $context->lock->acquireFailure = new RuntimeException('No lock server.');

        try {
            $context->migrator([AvailableMigrationMother::withStatements('1')])->migrate();
            static::fail('The error did not come out.');
        } catch (RuntimeException $e) {
            static::assertSame($context->lock->acquireFailure, $e);
        }

        static::assertSame(['acquire shop.flow_migrations'], $context->calls->getArrayCopy());
    }

    public function test_lock_name_with_an_own_database(): void
    {
        $context = new MigratorContext();
        $context->migrator(tableDatabase: 'admin')->migrate();

        static::assertSame(
            ['acquire admin.flow_migrations', 'initialize', 'release admin.flow_migrations'],
            $context->calls->getArrayCopy(),
        );
    }

    public function test_migrate_down(): void
    {
        $context = new MigratorContext();
        $context->executed('1', '2', '3');

        static::assertCount(
            2,
            $context->migrator([
                AvailableMigrationMother::withStatements('1'),
                AvailableMigrationMother::withStatements('2'),
                AvailableMigrationMother::withStatements('3'),
            ])->migrate(Version::fromString('1')),
        );
        static::assertSame(
            ['executed 1', 'executed 2', 'executed 3', 'started 3', 'reverted 3', 'started 2', 'reverted 2'],
            $context->states(),
        );
        static::assertCount(1, $context->store->executedMigrations());
    }

    /**
     * @param list<string> $executed
     * @param list<string> $expected
     */
    #[TestWith([[], null, MigrationMode::ALL_PENDING, ['1', '2', '3']])]
    #[TestWith([['2'], null, MigrationMode::ALL_PENDING, ['1', '3']])]
    #[TestWith([['2'], '2', MigrationMode::ALL_PENDING, ['1']])]
    #[TestWith([[], '2', MigrationMode::ALL_PENDING, ['1', '2']])]
    #[TestWith([['1', '2', '3'], null, MigrationMode::ALL_PENDING, []])]
    #[TestWith([['1'], '1', MigrationMode::ALL_PENDING, []])]
    #[TestWith([[], null, MigrationMode::STRICT_ORDER, ['1', '2', '3']])]
    #[TestWith([['1'], null, MigrationMode::STRICT_ORDER, ['2', '3']])]
    #[TestWith([['2', '3'], '2', MigrationMode::STRICT_ORDER, ['3']])]
    public function test_migrate_selects_versions(
        array $executed,
        ?string $to,
        MigrationMode $mode,
        array $expected,
    ): void {
        $context = new MigratorContext();
        $context->executed(...$executed);

        static::assertSame($expected, array_map(
            static fn(ExecutionResult $result): string => (string) $result->version,
            $context
                ->migrator([
                    AvailableMigrationMother::withStatements('1'),
                    AvailableMigrationMother::withStatements('2'),
                    AvailableMigrationMother::withStatements('3'),
                ], $mode)
                ->migrate($to === null ? null : Version::fromString($to)),
        ));
    }

    public function test_migrate_without_a_target_runs_a_pending_version_below_a_version_without_a_file(): void
    {
        $context = new MigratorContext();
        $context->executed('1', '2', '4');

        $results = $context->migrator([
            AvailableMigrationMother::withStatements('1'),
            AvailableMigrationMother::withStatements('2'),
            AvailableMigrationMother::withStatements('3'),
        ])->migrate();

        static::assertCount(1, $results);
        static::assertSame('3', (string) $results[0]->version);
        static::assertSame(Direction::UP, $results[0]->direction);
        static::assertSame(Direction::UP, $context->store->records[4]->direction);
    }

    public function test_migrate_to_the_newest_file_runs_a_pending_version_below_a_version_without_a_file(): void
    {
        $context = new MigratorContext();
        $context->executed('1', '2', '4');

        $results = $context->migrator([
            AvailableMigrationMother::withStatements('1'),
            AvailableMigrationMother::withStatements('2'),
            AvailableMigrationMother::withStatements('3'),
        ])->migrate(Version::fromString('3'));

        static::assertCount(1, $results);
        static::assertSame('3', (string) $results[0]->version);
        static::assertSame(Direction::UP, $results[0]->direction);
    }

    public function test_migrate_to_the_newest_file_without_a_pending_version_plans_no_rollback(): void
    {
        $context = new MigratorContext();
        $context->executed('1', '2', '4');

        static::assertSame(
            [],
            $context->migrator([
                AvailableMigrationMother::withStatements('1'),
                AvailableMigrationMother::withStatements('2'),
            ])->migrate(Version::fromString('2')),
        );
    }

    public function test_migrate_below_the_newest_file_needs_the_file_of_each_newer_version(): void
    {
        $context = new MigratorContext();
        $context->executed('1', '2', '4');

        $this->expectException(MigrationException::class);

        $context->migrator([
            AvailableMigrationMother::withStatements('1'),
            AvailableMigrationMother::withStatements('2'),
        ])->migrate(Version::fromString('1'));
    }

    public function test_migrate_without_a_target_and_without_a_pending_version_plans_no_rollback(): void
    {
        $context = new MigratorContext();
        $context->executed('1', '2', '4');

        static::assertSame(
            [],
            $context->migrator([
                AvailableMigrationMother::withStatements('1'),
                AvailableMigrationMother::withStatements('2'),
            ])->migrate(),
        );
    }

    public function test_migrate_in_strict_order_below_a_version_without_a_file(): void
    {
        $context = new MigratorContext();
        $context->executed('1', '2', '4');

        $this->expectException(MigrationException::class);
        $this->expectExceptionMessageMatches(
            '/^Pending migrations "3" are older than the latest executed migration "4"\./',
        );

        $context
            ->migrator([
                AvailableMigrationMother::withStatements('1'),
                AvailableMigrationMother::withStatements('2'),
                AvailableMigrationMother::withStatements('3'),
            ], MigrationMode::STRICT_ORDER)
            ->migrate();
    }

    public function test_migrate_in_strict_order_with_an_older_pending_version(): void
    {
        $context = new MigratorContext();
        $context->executed('3');

        try {
            $context
                ->migrator([
                    AvailableMigrationMother::withStatements('1'),
                    AvailableMigrationMother::withStatements('2'),
                    AvailableMigrationMother::withStatements('3'),
                    AvailableMigrationMother::withStatements('4'),
                ], MigrationMode::STRICT_ORDER)
                ->migrate();
            static::fail('The order was not refused.');
        } catch (MigrationException $e) {
            static::assertSame(
                'Pending migrations "1", "2" are older than the latest executed migration "3". Switch the migration mode to "all_pending" (MigrationMode::ALL_PENDING) to run them, or execute each version explicitly.',
                $e->getMessage(),
            );
        }

        static::assertSame(['executed 3'], $context->states());
    }

    public function test_migrate_without_migrations(): void
    {
        $context = new MigratorContext();

        static::assertSame([], $context->migrator()->migrate());
        static::assertTrue($context->store->isInitialized());
    }

    public function test_release_that_fails_after_an_error(): void
    {
        $context = new MigratorContext();
        $context->store->failures['started'] = new RuntimeException('The first error.');
        $context->lock->releaseFailure = new RuntimeException('The release failed.');

        try {
            $context->migrator([AvailableMigrationMother::withStatements('1')])->migrate();
            static::fail('The error did not come out.');
        } catch (RuntimeException $e) {
            static::assertSame($context->store->failures['started'], $e);
        }

        static::assertSame('release shop.flow_migrations', $context->calls[3]);
    }

    public function test_release_that_fails_after_success(): void
    {
        $context = new MigratorContext();
        $context->lock->releaseFailure = new RuntimeException('The release failed.');

        try {
            $context->migrator([AvailableMigrationMother::withStatements('1')])->migrate();
            static::fail('The error did not come out.');
        } catch (RuntimeException $e) {
            static::assertSame($context->lock->releaseFailure, $e);
        }

        static::assertSame(['started 1', 'executed 1'], $context->states());
    }

    #[TestWith(['failed', MigrationState::PENDING, 'reverted 1'])]
    #[TestWith(['failed', MigrationState::EXECUTED, 'executed 1'])]
    #[TestWith(['started', MigrationState::PENDING, 'reverted 1'])]
    #[TestWith(['started', MigrationState::EXECUTED, 'executed 1'])]
    public function test_resolve(string $state, MigrationState $target, string $expected): void
    {
        $context = new MigratorContext();
        $at = new DateTimeImmutable('2027-01-04 12:00:00 UTC');
        $context->store->records[] = $state === 'failed'
            ? ExecutedMigration::failed(Direction::UP, Version::fromString('1'), $at, 5, 2, 'error')
            : ExecutedMigration::started(Direction::UP, Version::fromString('1'), $at);
        $context->migrator()->resolve(Version::fromString('1'), $target);

        static::assertSame([$state . ' 1', $expected], $context->states());
        static::assertSame(
            ['acquire shop.flow_migrations', $expected, 'release shop.flow_migrations'],
            $context->calls->getArrayCopy(),
        );
        static::assertSame($state === 'failed' ? 2 : 0, $context->store->records[1]->statements);
        static::assertSame($state === 'failed' ? 5 : 0, $context->store->records[1]->executionTimeMs);
    }

    #[TestWith([MigrationState::FAILED, 'FAILED'])]
    #[TestWith([MigrationState::UNAVAILABLE, 'UNAVAILABLE'])]
    public function test_resolve_to_another_state(MigrationState $state, string $name): void
    {
        $context = new MigratorContext();

        try {
            $context->migrator()->resolve(Version::fromString('1'), $state);
            static::fail('The state was not refused.');
        } catch (MigrationException $e) {
            static::assertSame(
                'A migration can be resolved to PENDING or EXECUTED, not to ' . $name . '.',
                $e->getMessage(),
            );
        }

        static::assertSame([], $context->calls->getArrayCopy());
    }

    #[TestWith(['1', 'executed'])]
    #[TestWith(['2', 'not executed'])]
    public function test_resolve_without_a_failure(string $version, string $state): void
    {
        $context = new MigratorContext();
        $context->executed('1');

        try {
            $context->migrator()->resolve(Version::fromString($version), MigrationState::PENDING);
            static::fail('The version was not refused.');
        } catch (MigrationException $e) {
            static::assertSame(
                'Migration "'
                . $version
                . '" is '
                . $state
                . '. Only a failed migration, or one without an end, can be resolved.',
                $e->getMessage(),
            );
        }

        static::assertSame(['executed 1'], $context->states());
    }

    public function test_rollback_that_does_not_exist(): void
    {
        $context = new MigratorContext();
        $context->executed('1', '2');
        $results = $context->migrator([
            AvailableMigrationMother::withStatements('1'),
            AvailableMigrationMother::irreversible('2'),
        ])->migrate(Version::fromString('0'));

        static::assertCount(1, $results);
        static::assertSame(
            'Migration "2" is irreversible and cannot be rolled back.',
            $results[0]->error?->getMessage(),
        );
        static::assertSame(['executed 1', 'executed 2'], $context->states());
    }

    public function test_rollback_that_fails(): void
    {
        $context = new MigratorContext();
        $context->executed('1', '2');
        $context->willRunStatements(1);
        $context->transport->willRefuse(QueryException::refused(
            404,
            'Code: 60. DB::Exception: Unknown table.',
            'DROP TABLE b',
            null,
        ));
        $results = $context->migrator([
            AvailableMigrationMother::withStatements('1'),
            AvailableMigrationMother::withStatements('2', down: ['DROP TABLE a', 'DROP TABLE b']),
        ])->migrate(Version::fromString('0'));

        static::assertCount(1, $results);
        static::assertSame(Direction::DOWN, $results[0]->direction);
        static::assertSame(['executed 1', 'executed 2', 'started 2', 'failed 2'], $context->states());
    }

    public function test_status(): void
    {
        $context = new MigratorContext();
        $at = new DateTimeImmutable('2027-01-04 12:00:00 UTC');
        $context->executed('1', '5');
        $context->store->records[] = ExecutedMigration::failed(
            Direction::DOWN,
            Version::fromString('2'),
            $at,
            7,
            1,
            'code 60',
        );
        $context->store->records[] = ExecutedMigration::started(Direction::UP, Version::fromString('3'), $at);
        $context->store->records[] = ExecutedMigration::failed(
            Direction::UP,
            Version::fromString('6'),
            $at,
            8,
            1,
            'code 62',
        );

        static::assertEquals(
            [
                new MigrationStatus(
                    Version::fromString('1'),
                    'name of 1',
                    MigrationState::EXECUTED,
                    $at,
                    100,
                    null,
                    Direction::UP,
                ),
                new MigrationStatus(
                    Version::fromString('2'),
                    'name of 2',
                    MigrationState::FAILED,
                    $at,
                    7,
                    'code 60',
                    Direction::DOWN,
                ),
                new MigrationStatus(
                    Version::fromString('3'),
                    'name of 3',
                    MigrationState::FAILED,
                    $at,
                    null,
                    null,
                    Direction::UP,
                ),
                new MigrationStatus(Version::fromString('4'), 'name of 4', MigrationState::PENDING, null),
                new MigrationStatus(
                    Version::fromString('5'),
                    '5',
                    MigrationState::UNAVAILABLE,
                    $at,
                    100,
                    null,
                    Direction::UP,
                ),
                new MigrationStatus(
                    Version::fromString('6'),
                    '6',
                    MigrationState::FAILED,
                    $at,
                    8,
                    'code 62',
                    Direction::UP,
                ),
            ],
            iterator_to_array(
                $context->migrator([
                    AvailableMigrationMother::withStatements('1'),
                    AvailableMigrationMother::withStatements('2'),
                    AvailableMigrationMother::withStatements('3'),
                    AvailableMigrationMother::withStatements('4'),
                ])->status(),
            ),
        );
        static::assertSame([], $context->calls->getArrayCopy());
    }

    #[DataProvider('unresolved')]
    public function test_unresolved_version_blocks_each_run(ExecutedMigration $row, string $message): void
    {
        foreach (self::runs() as [$run]) {
            $context = new MigratorContext();
            $context->store->records[] = $row;

            try {
                $run($context->migrator([
                    AvailableMigrationMother::withStatements('1'),
                    AvailableMigrationMother::withStatements('2'),
                ]));
                static::fail('The run was not refused.');
            } catch (UnresolvedMigrationException $e) {
                static::assertSame($message, $e->getMessage());
            }

            static::assertSame([$row], $context->store->records);
        }
    }
}
