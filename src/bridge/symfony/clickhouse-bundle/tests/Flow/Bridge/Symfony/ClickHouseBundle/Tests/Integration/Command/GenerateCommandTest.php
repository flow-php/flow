<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

final class GenerateCommandTest extends CommandTestCase
{
    public function test_name_with_a_wrong_character_is_refused(): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.generate', Command::class));

        static::assertSame(Command::FAILURE, $tester->execute(['name' => 'back fill']));
        static::assertStringContainsString('back fill', $tester->getDisplay(true));
        static::assertSame([], $this->migrations->files());
    }

    public function test_writes_a_blank_migration_with_a_name(): void
    {
        $tester = new CommandTester($this->context->service('flow.clickhouse.command.generate', Command::class));

        static::assertSame(Command::SUCCESS, $tester->execute(['name' => 'backfill']));

        $files = $this->migrations->files();

        static::assertCount(2, $files);
        static::assertMatchesRegularExpression('~^\d{14}_backfill/migration\.php$~', $files[0]);
        static::assertMatchesRegularExpression('~^\d{14}_backfill/rollback\.php$~', $files[1]);
        static::assertStringContainsString('implements Migration', $this->migrations->readFile($files[0]));
        static::assertStringContainsString('Generated migration: ', $tester->getDisplay(true));
        static::assertStringContainsString($files[0], $tester->getDisplay(true));
        static::assertStringContainsString($files[1], $tester->getDisplay(true));
    }
}
