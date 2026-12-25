<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

final class StatusCommandTest extends CommandTestCase
{
    protected CommandTester $tester;

    protected function setUp(): void
    {
        parent::setUp();

        $this->server->execute("CREATE DATABASE {$this->database}");
        $this->migrations->writeMigration('20270101000001_first');
        $this->migrations->writeMigration('20270101000002_second');
        $this->migrations->writeMigration('20270101000003_third');
        $this->tester = new CommandTester($this->context->service('flow.clickhouse.command.status', Command::class));
    }

    public function test_counts_executed_pending_and_failed(): void
    {
        $this->context->recordMigration(
            ExecutedMigration::executed(Version::fromString('20260101000000'), new DateTimeImmutable(), 5, 1),
            ExecutedMigration::executed(Version::fromString('20270101000001'), new DateTimeImmutable(), 5, 1),
            ExecutedMigration::failed(
                Direction::UP,
                Version::fromString('20270101000002'),
                new DateTimeImmutable(),
                5,
                1,
                'Code 60: unknown table',
            ),
        );

        static::assertSame(Command::SUCCESS, $this->tester->execute([]));

        $display = $this->tester->getDisplay(true);

        static::assertMatchesRegularExpression('~Total migrations\s+4~', $display);
        static::assertMatchesRegularExpression('~Executed\s+1~', $display);
        static::assertMatchesRegularExpression('~Pending\s+1~', $display);
        static::assertMatchesRegularExpression('~Failed\s+1~', $display);
        static::assertMatchesRegularExpression('~Unavailable\s+1~', $display);
        static::assertStringContainsString('Migration "20270101000002" failed: Code 60: unknown table', $display);
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000002 --pending',
            $display,
        );
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000002 --executed',
            $display,
        );
    }

    public function test_migration_that_started_and_has_no_end(): void
    {
        $this->context->recordMigration(ExecutedMigration::started(
            Direction::UP,
            Version::fromString('20270101000002'),
            new DateTimeImmutable(),
        ));

        static::assertSame(Command::SUCCESS, $this->tester->execute([]));
        static::assertStringContainsString(
            'Migration "20270101000002" started and has no end.',
            $this->tester->getDisplay(true),
        );
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000002 --pending',
            $this->tester->getDisplay(true),
        );
    }

    public function test_all_migrations_executed(): void
    {
        $this->command('migrate');

        static::assertSame(Command::SUCCESS, $this->tester->execute([]));
        static::assertStringContainsString('All migrations are up to date.', $this->tester->getDisplay(true));
    }

    public function test_pending_migrations(): void
    {
        static::assertSame(Command::SUCCESS, $this->tester->execute([]));
        static::assertMatchesRegularExpression(
            '~3 migration\(s\) pending\. Run flow:clickhouse:migrations:migrate to\s+execute\.~',
            $this->tester->getDisplay(true),
        );
    }
}
