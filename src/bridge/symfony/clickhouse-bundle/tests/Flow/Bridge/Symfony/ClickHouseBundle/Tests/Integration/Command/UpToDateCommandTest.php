<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

final class UpToDateCommandTest extends CommandTestCase
{
    protected CommandTester $tester;

    protected function setUp(): void
    {
        parent::setUp();

        $this->server->execute("CREATE DATABASE {$this->database}");
        $this->migrations->writeMigration('20270101000001_first');
        $this->tester = new CommandTester($this->context->service(
            'flow.clickhouse.command.up_to_date',
            Command::class,
        ));
    }

    public function test_fails_with_a_failed_migration(): void
    {
        $this->context->recordMigration(ExecutedMigration::failed(
            Direction::UP,
            Version::fromString('20270101000001'),
            new DateTimeImmutable(),
            5,
            1,
            'Code 60: unknown table',
        ));

        static::assertSame(Command::FAILURE, $this->tester->execute([]));

        $display = $this->tester->getDisplay(true);

        static::assertStringContainsString('Out of date! 0 pending and 1 failed migration(s).', $display);
        static::assertMatchesRegularExpression('~FAILED\s+20270101000001\s+first~', $display);
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000001 --pending',
            $display,
        );
    }

    public function test_fails_with_a_pending_migration(): void
    {
        static::assertSame(Command::FAILURE, $this->tester->execute([]));

        $display = $this->tester->getDisplay(true);

        static::assertStringContainsString('Out of date! 1 pending and 0 failed migration(s).', $display);
        static::assertMatchesRegularExpression('~PENDING\s+20270101000001\s+first~', $display);
        static::assertStringContainsString('Run flow:clickhouse:migrations:migrate to execute them.', $display);
    }

    public function test_succeeds_when_all_migrations_are_executed(): void
    {
        $this->context->recordMigration(ExecutedMigration::executed(
            Version::fromString('20270101000001'),
            new DateTimeImmutable(),
            5,
            1,
        ));

        static::assertSame(Command::SUCCESS, $this->tester->execute([]));
        static::assertStringContainsString('All migrations are up to date.', $this->tester->getDisplay(true));
    }
}
