<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\MigrationMode;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

use function substr_count;

final class MigrateCommandTest extends CommandTestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        $this->server->execute("CREATE DATABASE {$this->database}");
    }

    public function test_busy_lock_waits_then_names_the_owner(): void
    {
        $this->context->shutdown();
        $this->context->bootForCommands($this->database, $this->migrations->path()->path(), [
            'lock' => ['timeout' => 1],
        ]);
        $this->migrations->writeTableMigration('20270101000001', 'first');
        $this->holdMigrationLock();

        $tester = $this->command('migrate');
        $display = $tester->getDisplay(true);

        static::assertSame(Command::FAILURE, $tester->getStatusCode());
        static::assertSame(1, substr_count($display, 'Waiting up to 1 seconds'));
        static::assertStringContainsString('Another process holds the migration lock:', $display);
        static::assertStringContainsString('Waited 1 seconds. Raise', $display);
        static::assertStringContainsString('flow_clickhouse.migrations.lock.timeout', $display);
        static::assertStringNotContainsString('Run the command again', $display);
        static::assertNotContains('first', $this->tables());
    }

    public function test_failed_migration_blocks_the_next_run(): void
    {
        $this->migrations->writeMigration('20270101000001_first', [
            'CREATE TABLE first (id UInt64) ENGINE = MergeTree ORDER BY id',
            'CREATE TABLE broken (id Nope) ENGINE = MergeTree ORDER BY id',
        ]);

        $tester = $this->command('migrate');
        $display = $tester->getDisplay(true);

        static::assertSame(Command::FAILURE, $tester->getStatusCode());
        static::assertMatchesRegularExpression('~UP\s+20270101000001\s+FAILED~', $display);
        static::assertStringContainsString('Migration "20270101000001" failed at statement 2:', $display);
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000001 --pending',
            $display,
        );
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000001 --executed',
            $display,
        );
        static::assertStringNotContainsString('$migrator', $display);
        static::assertContains('first', $this->tables());

        $next = $this->command('migrate');

        static::assertSame(Command::FAILURE, $next->getStatusCode());
        static::assertStringNotContainsString('$migrator', $next->getDisplay(true));
        static::assertStringContainsString('ClickHouse cannot roll it back.', $next->getDisplay(true));
        static::assertStringContainsString(
            'Migration "20270101000001" failed at statement 2:',
            $next->getDisplay(true),
        );
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000001 --pending',
            $next->getDisplay(true),
        );
    }

    public function test_migrate_cancelled_when_user_declines(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');

        $tester = new CommandTester($this->context->service('flow.clickhouse.command.migrate', Command::class));
        $tester->setInputs(['no']);

        static::assertSame(Command::SUCCESS, $tester->execute([]));
        static::assertStringContainsString('Migration cancelled.', $tester->getDisplay(true));
        static::assertNotContains('first', $this->tables());
    }

    public function test_migrate_dry_run_asks_no_question(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');

        $tester = new CommandTester($this->context->service('flow.clickhouse.command.migrate', Command::class));
        $tester->setInputs(['no']);

        static::assertSame(Command::SUCCESS, $tester->execute(['--dry-run' => true]));
        static::assertStringNotContainsString('Migrate to version', $tester->getDisplay(true));
        static::assertStringNotContainsString('Migration cancelled.', $tester->getDisplay(true));
        static::assertStringContainsString('Dry run completed. No changes were applied.', $tester->getDisplay(true));
        static::assertNotContains('first', $this->tables());
    }

    public function test_migrate_dry_run_prints_the_statements_and_applies_nothing(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');

        $tester = $this->command('migrate', ['--dry-run' => true]);

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertStringContainsString(
            'CREATE TABLE first (id UInt64) ENGINE = MergeTree ORDER BY id',
            $tester->getDisplay(true),
        );
        static::assertStringContainsString('Dry run completed. No changes were applied.', $tester->getDisplay(true));
        static::assertNotContains('first', $this->tables());
    }

    public function test_migrate_executes_pending_migration_older_than_latest_executed(): void
    {
        $this->context->shutdown();
        $this->context->bootForCommands($this->database, $this->migrations->path()->path(), [
            'mode' => MigrationMode::ALL_PENDING->value,
        ]);
        $this->migrations->writeTableMigration('20270101000002', 'second');
        $this->command('migrate');
        $this->migrations->writeTableMigration('20270101000001', 'first');

        $tester = $this->command('migrate');

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertStringContainsString('1 migration(s) executed', $tester->getDisplay(true));
        static::assertContains('first', $this->tables());
    }

    public function test_migrate_runs_a_pending_file_below_a_version_without_a_file(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');
        $this->command('migrate');
        $this->context->recordMigration(ExecutedMigration::executed(
            Version::fromString('20270101000003'),
            new DateTimeImmutable(),
            5,
            1,
        ));
        $this->migrations->writeTableMigration('20270101000002', 'second');

        $tester = $this->command('migrate');

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertStringContainsString('1 migration(s) executed', $tester->getDisplay(true));
        static::assertContains('second', $this->tables());
    }

    public function test_migrate_first_rolls_back_to_first_version(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');
        $this->migrations->writeTableMigration('20270101000002', 'second');
        $this->migrations->writeTableMigration('20270101000003', 'third');
        $this->command('migrate');

        $tester = $this->command('migrate', ['version' => 'first']);

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertMatchesRegularExpression('~DOWN\s+20270101000003\s+OK~', $tester->getDisplay(true));
        static::assertContains('first', $this->tables());
        static::assertNotContains('second', $this->tables());
        static::assertNotContains('third', $this->tables());
    }

    public function test_migrate_in_strict_order_fails_on_pending_migration_older_than_latest_executed(): void
    {
        $this->context->shutdown();
        $this->context->bootForCommands($this->database, $this->migrations->path()->path(), [
            'mode' => MigrationMode::STRICT_ORDER->value,
        ]);
        $this->migrations->writeTableMigration('20270101000002', 'second');
        $this->command('migrate');
        $this->migrations->writeTableMigration('20270101000001', 'first');

        $tester = $this->command('migrate');

        static::assertSame(Command::FAILURE, $tester->getStatusCode());
        static::assertStringContainsString('Pending migrations "20270101000001" are older', $tester->getDisplay(true));
        static::assertNotContains('first', $this->tables());
    }

    public function test_migrate_latest_applies_all_pending(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');
        $this->migrations->writeTableMigration('20270101000002', 'second');

        $tester = $this->command('migrate');

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertMatchesRegularExpression('~UP\s+20270101000002\s+OK~', $tester->getDisplay(true));
        static::assertStringContainsString('2 migration(s) executed', $tester->getDisplay(true));
        static::assertContains('first', $this->tables());
        static::assertContains('second', $this->tables());
    }

    public function test_migrate_to_the_version_that_is_already_reached(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');
        $this->migrations->writeTableMigration('20270101000002', 'second');
        $this->command('migrate', ['version' => '20270101000001']);

        $tester = $this->command('migrate', ['version' => '20270101000001']);

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertStringContainsString('Already up to date.', $tester->getDisplay(true));
        static::assertMatchesRegularExpression('~PENDING\s+20270101000002~', $tester->getDisplay(true));
        static::assertNotContains('second', $this->tables());
    }

    public function test_migrate_prev_without_an_executed_migration(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');

        $tester = $this->command('migrate', ['version' => 'prev']);

        static::assertSame(Command::FAILURE, $tester->getStatusCode());
        static::assertStringContainsString('[ERROR]', $tester->getDisplay(true));
        static::assertNotContains('first', $this->tables());
    }

    public function test_migrate_back_over_a_migration_without_a_rollback_file(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');
        $this->migrations->writeMigration('20270101000002_plain', [
            'CREATE TABLE plain (id UInt64) ENGINE = MergeTree ORDER BY id',
        ]);
        $this->command('migrate');

        $tester = $this->command('migrate', ['version' => 'prev']);

        static::assertSame(Command::FAILURE, $tester->getStatusCode());
        static::assertMatchesRegularExpression('~DOWN\s+20270101000002\s+FAILED~', $tester->getDisplay(true));
        static::assertStringContainsString('[ERROR]', $tester->getDisplay(true));
        static::assertContains('plain', $this->tables());
    }

    public function test_migrate_without_any_migration(): void
    {
        $tester = $this->command('migrate');

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertStringContainsString('No migrations found.', $tester->getDisplay(true));
    }

    public function test_migrate_latest_shows_up_to_date_when_nothing_pending(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');
        $this->command('migrate');

        $tester = $this->command('migrate');

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertStringContainsString('Already up to date.', $tester->getDisplay(true));
    }

    public function test_migrate_next_applies_one_step(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');
        $this->migrations->writeTableMigration('20270101000002', 'second');

        $tester = $this->command('migrate', ['version' => 'next']);

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertStringContainsString('1 migration(s) executed', $tester->getDisplay(true));
        static::assertContains('first', $this->tables());
        static::assertNotContains('second', $this->tables());
    }

    public function test_migrate_prev_rolls_back_last_migration(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');
        $this->migrations->writeTableMigration('20270101000002', 'second');
        $this->command('migrate');

        static::assertSame(Command::SUCCESS, $this->command('migrate', ['version' => 'prev'])->getStatusCode());
        static::assertContains('first', $this->tables());
        static::assertNotContains('second', $this->tables());
    }

    public function test_migrate_skips_confirm_in_non_interactive_mode(): void
    {
        $this->migrations->writeTableMigration('20270101000001', 'first');

        $tester = $this->command('migrate');

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertStringNotContainsString('Migrate to version', $tester->getDisplay(true));
        static::assertContains('first', $this->tables());
    }
}
