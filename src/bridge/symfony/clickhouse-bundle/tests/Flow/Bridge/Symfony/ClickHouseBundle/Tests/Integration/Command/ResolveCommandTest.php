<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Symfony\Component\Console\Command\Command;

final class ResolveCommandTest extends CommandTestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        $this->server->execute("CREATE DATABASE {$this->database}");
        $this->migrations->writeTableMigration('20270101000001', 'first');
        $this->migrations->writeTableMigration('20270101000002', 'second');
    }

    public function test_both_options_or_none_is_refused(): void
    {
        $none = $this->command('resolve', ['version' => '20270101000001']);
        $both = $this->command('resolve', ['version' => '20270101000001', '--pending' => true, '--executed' => true]);

        static::assertSame(Command::FAILURE, $none->getStatusCode());
        static::assertStringContainsString('Give one of --pending and --executed.', $none->getDisplay(true));
        static::assertSame(Command::FAILURE, $both->getStatusCode());
        static::assertStringContainsString('Give one of --pending and --executed.', $both->getDisplay(true));
    }

    public function test_executed_then_migrate_goes_on(): void
    {
        $this->context->recordMigration(ExecutedMigration::failed(
            Direction::UP,
            Version::fromString('20270101000001'),
            new DateTimeImmutable(),
            5,
            0,
            'Code 60: unknown table',
        ));

        $tester = $this->command('resolve', ['version' => '20270101000001', '--executed' => true]);

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertStringContainsString('Migration 20270101000001 counts as executed.', $tester->getDisplay(true));

        $migrate = $this->command('migrate');

        static::assertSame(Command::SUCCESS, $migrate->getStatusCode());
        static::assertStringContainsString('1 migration(s) executed', $migrate->getDisplay(true));
        static::assertNotContains('first', $this->tables());
        static::assertContains('second', $this->tables());
    }

    public function test_pending_then_migrate_runs_it_again(): void
    {
        $this->context->recordMigration(ExecutedMigration::started(
            Direction::UP,
            Version::fromString('20270101000001'),
            new DateTimeImmutable(),
        ));

        $tester = $this->command('resolve', ['version' => '20270101000001', '--pending' => true]);

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertStringContainsString('Migration 20270101000001 is pending again.', $tester->getDisplay(true));

        $migrate = $this->command('migrate');

        static::assertSame(Command::SUCCESS, $migrate->getStatusCode());
        static::assertStringContainsString('2 migration(s) executed', $migrate->getDisplay(true));
        static::assertContains('first', $this->tables());
    }

    public function test_version_that_is_not_failed_prints_the_library_message(): void
    {
        $tester = $this->command('resolve', ['version' => '20270101000001', '--pending' => true]);

        static::assertSame(Command::FAILURE, $tester->getStatusCode());
        static::assertStringContainsString('Migration "20270101000001" is not executed.', $tester->getDisplay(true));
    }
}
