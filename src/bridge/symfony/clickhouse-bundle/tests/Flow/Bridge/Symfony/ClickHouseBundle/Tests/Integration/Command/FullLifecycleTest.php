<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use Symfony\Component\Console\Command\Command;

final class FullLifecycleTest extends CommandTestCase
{
    public function test_create_diff_migrate_roll_back_and_migrate_again(): void
    {
        static::assertSame(Command::SUCCESS, $this->command('database_create')->getStatusCode());
        static::assertSame(Command::SUCCESS, $this->command('diff', ['name' => 'orders'])->getStatusCode());

        $this->migrations->writeTableMigration('20991231000000', 'later');

        static::assertSame(Command::FAILURE, $this->command('up_to_date')->getStatusCode());
        static::assertSame(Command::SUCCESS, $this->command('migrate')->getStatusCode());
        static::assertContains('orders', $this->tables());
        static::assertContains('later', $this->tables());

        static::assertSame(Command::SUCCESS, $this->command('migrate', ['version' => 'first'])->getStatusCode());
        static::assertContains('orders', $this->tables());
        static::assertNotContains('later', $this->tables());

        static::assertSame(Command::SUCCESS, $this->command('migrate', ['version' => 'latest'])->getStatusCode());
        static::assertContains('later', $this->tables());
        static::assertSame(Command::SUCCESS, $this->command('up_to_date')->getStatusCode());
    }
}
