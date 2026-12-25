<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

final class CreateDatabaseCommandTest extends CommandTestCase
{
    public function test_creates_the_database(): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.database_create', Command::class));

        static::assertSame(Command::SUCCESS, $tester->execute([]));
        static::assertSame("Database \"{$this->database}\" created successfully.\n", $tester->getDisplay(true));
        static::assertTrue($this->server->fetchScalarBool("EXISTS DATABASE {$this->database}"));
    }

    public function test_existing_database_fails_without_if_not_exists(): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.database_create', Command::class));
        $this->server->execute("CREATE DATABASE {$this->database}");

        static::assertSame(Command::FAILURE, $tester->execute([]));
        static::assertSame(
            "Database \"{$this->database}\" already exists. Use --if-not-exists to succeed when it exists.\n",
            $tester->getDisplay(true),
        );
        static::assertSame(Command::SUCCESS, $tester->execute(['--if-not-exists' => true]));
        static::assertSame("Database \"{$this->database}\" already exists.\n", $tester->getDisplay(true));
    }
}
