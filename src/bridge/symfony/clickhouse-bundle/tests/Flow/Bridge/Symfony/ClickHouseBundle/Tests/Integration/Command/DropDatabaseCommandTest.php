<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

final class DropDatabaseCommandTest extends CommandTestCase
{
    public function test_drops_the_database_only_with_force(): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.database_drop', Command::class));
        $this->server->execute("CREATE DATABASE {$this->database}");

        static::assertSame(Command::FAILURE, $tester->execute([]));
        static::assertSame(
            "Dropping database \"{$this->database}\" cannot be undone. Use --force to proceed.\n",
            $tester->getDisplay(true),
        );
        static::assertTrue($this->server->fetchScalarBool("EXISTS DATABASE {$this->database}"));

        static::assertSame(Command::SUCCESS, $tester->execute(['--force' => true]));
        static::assertSame("Database \"{$this->database}\" dropped successfully.\n", $tester->getDisplay(true));
        static::assertFalse($this->server->fetchScalarBool("EXISTS DATABASE {$this->database}"));
    }

    public function test_missing_database_fails_without_if_exists(): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.database_drop', Command::class));

        static::assertSame(Command::FAILURE, $tester->execute(['--force' => true]));
        static::assertSame(
            "Database \"{$this->database}\" does not exist. Use --if-exists to succeed when it is missing.\n",
            $tester->getDisplay(true),
        );
        static::assertSame(Command::SUCCESS, $tester->execute(['--force' => true, '--if-exists' => true]));
        static::assertSame("Database \"{$this->database}\" does not exist.\n", $tester->getDisplay(true));
    }
}
