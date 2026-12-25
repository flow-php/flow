<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Integration\Migrations;

use Flow\ClickHouse\Exception\UnresolvedMigrationException;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\MigrationState;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Tests\Context\MigrationDatabaseContext;
use Flow\ClickHouse\Tests\Context\TransportsContext;
use Flow\ClickHouse\Tests\Mother\AvailableMigrationMother;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\TestCase;

use function iterator_to_array;

final class MigratorTest extends TestCase
{
    protected MigrationDatabaseContext $context;

    protected function setUp(): void
    {
        $this->context = new MigrationDatabaseContext('flow_migrator_test');
        $this->context->create();
    }

    protected function tearDown(): void
    {
        $this->context->drop();
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_dry_run_leaves_an_empty_database(string $transport): void
    {
        $this->context = new MigrationDatabaseContext('flow_migrator_test', $transport);
        $results = $this->context
            ->migrator(
                AvailableMigrationMother::withStatements('1', ['CREATE TABLE a (id UInt8) ENGINE = Memory']),
                AvailableMigrationMother::withStatements('2', ['INSERT INTO a SELECT 1', 'DROP TABL a']),
            )
            ->migrate(dryRun: true);

        static::assertCount(2, $results);
        static::assertTrue($results[0]->isSuccessful());
        static::assertSame(['CREATE TABLE a (id UInt8) ENGINE = Memory'], $results[0]->statements);
        static::assertSame(['INSERT INTO a SELECT 1'], $results[1]->statements);
        static::assertSame(62, $results[1]->error?->getCode());
        static::assertSame([], $this->context->tables());
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_failed_migration_is_resolved_and_runs_again(string $transport): void
    {
        $this->context = new MigrationDatabaseContext('flow_migrator_test', $transport);
        $create = 'CREATE TABLE a (id UInt8) ENGINE = Memory';
        $broken = $this->context->migrator(AvailableMigrationMother::withStatements('1', [
            $create,
            'INSERT INTO missing SELECT 1',
        ]));
        $error = $broken->migrate()[0]->error;

        static::assertInstanceOf(UnresolvedMigrationException::class, $error);
        static::assertSame(60, $error->getPrevious()?->getCode());
        static::assertSame(['a', 'flow_migrations'], $this->context->tables());

        $status = iterator_to_array($broken->status())[0];

        static::assertSame(MigrationState::FAILED, $status->state);
        static::assertSame($error->getPrevious()?->getMessage(), $status->error);

        try {
            $broken->migrate();
            static::fail('The failed migration did not block the run.');
        } catch (UnresolvedMigrationException $e) {
            static::assertSame($error->getMessage(), $e->getMessage());
        }

        $this->context->client->execute('DROP TABLE a');
        $broken->resolve(Version::fromString('1'), MigrationState::PENDING);
        $repaired = $this->context->migrator(AvailableMigrationMother::withStatements('1', [
            $create,
            'INSERT INTO a SELECT 1',
        ]));

        static::assertTrue($repaired->migrate()[0]->isSuccessful());
        static::assertCount(1, $repaired->status()->executed());
        static::assertSame(1, $this->context->client->fetchScalarInt('SELECT id FROM a'));
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_failed_rollback_is_resolved_as_executed_and_runs_again(string $transport): void
    {
        $this->context = new MigrationDatabaseContext('flow_migrator_test', $transport);
        $up = ['CREATE TABLE a (id UInt8) ENGINE = Memory', 'CREATE TABLE b (id UInt8) ENGINE = Memory'];
        $version = Version::fromString('1');
        $broken = $this->context->migrator(AvailableMigrationMother::withStatements(
            '1',
            $up,
            [
                'DROP TABLE a',
                'DROP TABLE missing',
            ],
        ));

        static::assertTrue($broken->migrate()[0]->isSuccessful());

        $error = $broken->executeVersion($version, Direction::DOWN)->error;

        static::assertInstanceOf(UnresolvedMigrationException::class, $error);
        static::assertSame(Direction::DOWN, $error->direction);
        static::assertStringStartsWith('The rollback of migration "1" failed at statement 2: ', $error->getMessage());
        static::assertStringContainsString(
            'with EXECUTED to run the rollback again, or with PENDING if the migration is fully rolled back.',
            $error->getMessage(),
        );
        static::assertSame(Direction::DOWN, iterator_to_array($broken->status())[0]->direction);

        try {
            $broken->migrate();
            static::fail('The failed rollback did not block the run.');
        } catch (UnresolvedMigrationException $e) {
            static::assertSame(Direction::DOWN, $e->direction);
            static::assertSame($error->getMessage(), $e->getMessage());
        }

        $this->context->client->execute($up[0]);
        $broken->resolve($version, MigrationState::EXECUTED);
        $repaired = $this->context->migrator(AvailableMigrationMother::withStatements(
            '1',
            $up,
            [
                'DROP TABLE a',
                'DROP TABLE b',
            ],
        ));

        static::assertTrue($repaired->executeVersion($version, Direction::DOWN)->isSuccessful());
        static::assertCount(1, $repaired->status()->pending());
        static::assertSame(['flow_migrations'], $this->context->tables());
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_failed_rollback_is_resolved_as_pending(string $transport): void
    {
        $this->context = new MigrationDatabaseContext('flow_migrator_test', $transport);
        $version = Version::fromString('1');
        $migrator = $this->context->migrator(AvailableMigrationMother::withStatements(
            '1',
            ['CREATE TABLE a (id UInt8) ENGINE = Memory'],
            ['DROP TABLE a', 'DROP TABLE missing'],
        ));
        $migrator->migrate();

        static::assertFalse($migrator->executeVersion($version, Direction::DOWN)->isSuccessful());

        $migrator->resolve($version, MigrationState::PENDING);

        static::assertCount(1, $migrator->status()->pending());
        static::assertCount(0, $migrator->status()->failed());
        static::assertSame(['flow_migrations'], $this->context->tables());
    }

    #[DataProviderExternal(TransportsContext::class, 'transports')]
    public function test_up_status_and_down(string $transport): void
    {
        $this->context = new MigrationDatabaseContext('flow_migrator_test', $transport);
        $migrator = $this->context->migrator(
            AvailableMigrationMother::withStatements(
                '1',
                ['CREATE TABLE a (id UInt8) ENGINE = Memory'],
                ['DROP TABLE a'],
            ),
            AvailableMigrationMother::withStatements(
                '2',
                ['CREATE TABLE b (id UInt8) ENGINE = Memory'],
                ['DROP TABLE b'],
            ),
        );

        static::assertCount(2, $migrator->status()->pending());
        static::assertCount(2, $migrator->migrate());
        static::assertCount(2, $migrator->status()->executed());
        static::assertSame(['a', 'b', 'flow_migrations'], $this->context->tables());

        $results = $migrator->migrate(Version::fromString('1'));

        static::assertCount(1, $results);
        static::assertSame(Direction::DOWN, $results[0]->direction);
        static::assertCount(1, $migrator->status()->executed());
        static::assertCount(1, $migrator->status()->pending());
        static::assertSame(['a', 'flow_migrations'], $this->context->tables());
    }
}
