<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

final class LatestCommandTest extends CommandTestCase
{
    protected CommandTester $tester;

    protected function setUp(): void
    {
        parent::setUp();

        $this->server->execute("CREATE DATABASE {$this->database}");
        $this->tester = new CommandTester($this->context->service('flow.clickhouse.command.latest', Command::class));
    }

    public function test_no_migrations(): void
    {
        static::assertSame(Command::SUCCESS, $this->tester->execute([]));
        static::assertStringContainsString('No migrations available.', $this->tester->getDisplay(true));
    }

    public function test_more_migrations_than_the_table_shows(): void
    {
        $this->migrations->writeMigration('20270101000001_first');
        $this->migrations->writeMigration('20270101000002_second');
        $this->migrations->writeMigration('20270101000003_third');
        $this->migrations->writeMigration('20270101000004_fourth');
        $this->migrations->writeMigration('20270101000005_fifth');
        $this->migrations->writeMigration('20270101000006_sixth');

        static::assertSame(Command::SUCCESS, $this->tester->execute([]));
        static::assertStringContainsString('Showing last 5 of 6 migrations', $this->tester->getDisplay(true));
        static::assertStringNotContainsString('20270101000001', $this->tester->getDisplay(true));
        static::assertStringContainsString('20270101000006', $this->tester->getDisplay(true));
    }

    public function test_shows_the_latest_available_versions(): void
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
                'wrong',
            ),
        );

        static::assertSame(Command::SUCCESS, $this->tester->execute([]));

        $display = $this->tester->getDisplay(true);

        static::assertMatchesRegularExpression('~EXECUTED\s+20270101000001\s+first~', $display);
        static::assertMatchesRegularExpression('~FAILED\s+20270101000002\s+second~', $display);
        static::assertMatchesRegularExpression('~►\s+PENDING\s+20270101000003\s+third~', $display);
        static::assertStringNotContainsString('20260101000000', $display);
    }
}
