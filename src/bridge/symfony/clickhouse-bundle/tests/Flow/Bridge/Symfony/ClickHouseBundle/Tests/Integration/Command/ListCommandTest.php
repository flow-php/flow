<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

final class ListCommandTest extends CommandTestCase
{
    protected CommandTester $tester;

    protected function setUp(): void
    {
        parent::setUp();

        $this->server->execute("CREATE DATABASE {$this->database}");
        $this->tester = new CommandTester($this->context->service('flow.clickhouse.command.list', Command::class));
    }

    public function test_lists_each_state(): void
    {
        $this->migrations->writeMigration('20270101000001_first');
        $this->migrations->writeMigration('20270101000002_second');
        $this->migrations->writeMigration('20270101000003_third');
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

        static::assertMatchesRegularExpression('~UNAVAILABLE\s+20260101000000\s+20260101000000~', $display);
        static::assertMatchesRegularExpression('~EXECUTED\s+20270101000001\s+first~', $display);
        static::assertMatchesRegularExpression('~FAILED\s+20270101000002\s+second~', $display);
        static::assertMatchesRegularExpression('~PENDING\s+20270101000003\s+third~', $display);
        static::assertStringContainsString('1 executed, 1 pending, 1 failed', $display);
        static::assertStringContainsString('Migration "20270101000002" failed: Code 60: unknown table', $display);
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000002 --executed',
            $display,
        );
    }

    public function test_migration_that_started_and_has_no_end(): void
    {
        $this->migrations->writeMigration('20270101000002_second');
        $this->context->recordMigration(ExecutedMigration::started(
            Direction::UP,
            Version::fromString('20270101000002'),
            new DateTimeImmutable(),
        ));

        static::assertSame(Command::SUCCESS, $this->tester->execute([]));
        static::assertMatchesRegularExpression('~FAILED\s+20270101000002\s+second~', $this->tester->getDisplay(true));
        static::assertStringContainsString(
            'Migration "20270101000002" started and has no end.',
            $this->tester->getDisplay(true),
        );
    }

    public function test_no_migrations(): void
    {
        static::assertSame(Command::SUCCESS, $this->tester->execute([]));
        static::assertStringContainsString('No migrations found.', $this->tester->getDisplay(true));
    }
}
