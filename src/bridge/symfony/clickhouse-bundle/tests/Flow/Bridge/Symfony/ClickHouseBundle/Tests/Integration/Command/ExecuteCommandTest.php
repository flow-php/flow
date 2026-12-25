<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

final class ExecuteCommandTest extends CommandTestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        $this->server->execute("CREATE DATABASE {$this->database}");
        $this->migrations->writeTableMigration('20270101000001', 'first');
    }

    public function test_busy_lock_fails_at_once(): void
    {
        $this->holdMigrationLock();

        $tester = $this->command('execute', ['version' => '20270101000001']);

        static::assertSame(Command::FAILURE, $tester->getStatusCode());
        static::assertStringContainsString('Another process holds the migration lock:', $tester->getDisplay(true));
        static::assertStringNotContainsString('Waiting', $tester->getDisplay(true));
        static::assertNotContains('first', $this->tables());
    }

    public function test_execute_cancelled_when_user_declines(): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.execute', Command::class));
        $tester->setInputs(['no']);

        static::assertSame(Command::SUCCESS, $tester->execute(['version' => '20270101000001']));
        static::assertStringContainsString('Execution cancelled.', $tester->getDisplay(true));
        static::assertNotContains('first', $this->tables());
    }

    public function test_execute_skips_confirm_in_non_interactive_mode(): void
    {
        $tester = $this->command('execute', ['version' => '20270101000001']);

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertStringNotContainsString('Execute migration UP', $tester->getDisplay(true));
    }

    public function test_failed_migration_names_the_resolve_command(): void
    {
        $this->migrations->writeMigration('20270101000002_broken', [
            'CREATE TABLE broken (id Nope) ENGINE = MergeTree ORDER BY id',
        ]);

        $tester = $this->command('execute', ['version' => '20270101000002']);

        static::assertSame(Command::FAILURE, $tester->getStatusCode());
        static::assertStringContainsString(
            'Migration "20270101000002" failed at statement 1:',
            $tester->getDisplay(true),
        );
        static::assertStringNotContainsString('$migrator', $tester->getDisplay(true));
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000002 --executed',
            $tester->getDisplay(true),
        );
    }

    public function test_version_with_a_character_that_is_not_allowed_fails(): void
    {
        $tester = $this->command('execute', ['version' => 'not a version']);

        static::assertSame(Command::FAILURE, $tester->getStatusCode());
        static::assertStringContainsString('[ERROR]', $tester->getDisplay(true));
        static::assertNotContains('first', $this->tables());
    }

    public function test_dry_run_prints_the_statements_and_applies_nothing(): void
    {
        $tester = $this->command('execute', ['version' => '20270101000001', '--dry-run' => true]);

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertStringContainsString('Execute Migration (dry run)', $tester->getDisplay(true));
        static::assertStringContainsString('CREATE TABLE', $tester->getDisplay(true));
        static::assertStringContainsString('Dry run completed. No changes were applied.', $tester->getDisplay(true));
        static::assertNotContains('first', $this->tables());
    }

    public function test_failed_migration_of_an_earlier_run_blocks_the_execution(): void
    {
        $this->context->recordMigration(ExecutedMigration::failed(
            Direction::UP,
            Version::fromString('20260101000000'),
            new DateTimeImmutable(),
            5,
            1,
            'wrong',
        ));

        $tester = $this->command('execute', ['version' => '20270101000001']);

        static::assertSame(Command::FAILURE, $tester->getStatusCode());
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20260101000000 --executed',
            $tester->getDisplay(true),
        );
        static::assertNotContains('first', $this->tables());
    }

    public function test_down_of_a_migration_without_a_rollback_file_fails(): void
    {
        $this->migrations->writeMigration('20270101000002_plain', [
            'CREATE TABLE plain (id UInt64) ENGINE = MergeTree ORDER BY id',
        ]);
        $this->command('execute', ['version' => '20270101000002']);

        $tester = $this->command('execute', ['version' => '20270101000002', '--down' => true]);

        static::assertSame(Command::FAILURE, $tester->getStatusCode());
        static::assertStringContainsString('[ERROR]', $tester->getDisplay(true));
        static::assertContains('plain', $this->tables());
    }

    public function test_executes_migration_down(): void
    {
        $this->command('execute', ['version' => '20270101000001']);

        $tester = $this->command('execute', ['version' => '20270101000001', '--down' => true]);

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertMatchesRegularExpression('~DOWN\s+20270101000001\s+OK~', $tester->getDisplay(true));
        static::assertNotContains('first', $this->tables());
    }

    public function test_executes_migration_up(): void
    {
        $tester = $this->command('execute', ['version' => '20270101000001', '--up' => true]);

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertMatchesRegularExpression('~UP\s+20270101000001\s+OK~', $tester->getDisplay(true));
        static::assertContains('first', $this->tables());
    }

    public function test_execute_dry_run_asks_no_question(): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.execute', Command::class));
        $tester->setInputs(['no']);

        static::assertSame(Command::SUCCESS, $tester->execute(['version' => '20270101000001', '--dry-run' => true]));
        static::assertStringNotContainsString('Execute migration UP', $tester->getDisplay(true));
        static::assertStringNotContainsString('Execution cancelled.', $tester->getDisplay(true));
        static::assertStringContainsString('Dry run completed. No changes were applied.', $tester->getDisplay(true));
        static::assertNotContains('first', $this->tables());
    }
}
