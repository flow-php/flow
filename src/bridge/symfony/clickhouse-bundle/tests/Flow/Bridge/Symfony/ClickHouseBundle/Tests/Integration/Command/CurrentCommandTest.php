<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Version;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

final class CurrentCommandTest extends CommandTestCase
{
    protected CommandTester $tester;

    protected function setUp(): void
    {
        parent::setUp();

        $this->server->execute("CREATE DATABASE {$this->database}");
        $this->tester = new CommandTester($this->context->service('flow.clickhouse.command.current', Command::class));
    }

    public function test_no_executed_migration(): void
    {
        static::assertSame(Command::SUCCESS, $this->tester->execute([]));
        static::assertStringContainsString('No migrations have been executed yet.', $this->tester->getDisplay(true));
        static::assertSame([], $this->tables());
    }

    public function test_shows_the_latest_executed_version(): void
    {
        $this->migrations->writeMigration('20270101000001_first');
        $this->migrations->writeMigration('20270101000002_second');
        $this->context->recordMigration(
            ExecutedMigration::executed(Version::fromString('20260101000000'), new DateTimeImmutable(), 3, 1),
            ExecutedMigration::executed(Version::fromString('20270101000001'), new DateTimeImmutable(), 7, 1),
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

        static::assertMatchesRegularExpression('~Version\s+20270101000001~', $display);
        static::assertMatchesRegularExpression('~Execution time\s+7ms~', $display);
        static::assertMatchesRegularExpression('~Executed\s+1~', $display);
        static::assertMatchesRegularExpression('~Unavailable\s+1~', $display);
        static::assertStringNotContainsString('Total executed', $display);
    }
}
