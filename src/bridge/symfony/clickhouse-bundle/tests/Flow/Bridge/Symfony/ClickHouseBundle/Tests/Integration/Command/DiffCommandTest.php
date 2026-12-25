<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use PHPUnit\Framework\Attributes\TestWith;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

use function Flow\ClickHouse\DSL\clickhouse_catalog;
use function Flow\ClickHouse\DSL\clickhouse_column;
use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\ClickHouse\DSL\clickhouse_table;
use function preg_replace;
use function substr_count;

final class DiffCommandTest extends CommandTestCase
{
    protected CommandTester $tester;

    protected function setUp(): void
    {
        parent::setUp();

        $this->server->execute("CREATE DATABASE {$this->database}");
        $this->tester = new CommandTester($this->context->service('flow.clickhouse.command.diff', Command::class));
    }

    public function test_allow_empty_diff_writes_a_migration_without_changes(): void
    {
        $this->server->execute("CREATE TABLE {$this->database}.orders (id UInt64) ENGINE = MergeTree ORDER BY id");

        static::assertSame(Command::SUCCESS, $this->tester->execute(['--allow-empty-diff' => true]));
        static::assertCount(2, $this->migrations->files());
    }

    public function test_change_that_clickhouse_cannot_do_writes_no_file(): void
    {
        $this->server->execute(
            "CREATE TABLE {$this->database}.orders (id UInt64, note String) ENGINE = MergeTree ORDER BY note",
        );

        static::assertSame(Command::FAILURE, $this->tester->execute(['name' => 'reorder']));
        static::assertStringContainsString('orders', $this->tester->getDisplay(true));
        static::assertStringContainsString('ORDER BY', $this->tester->getDisplay(true));
        static::assertSame([], $this->migrations->files());
    }

    public function test_drop_if_exists(): void
    {
        $this->server->execute("CREATE TABLE {$this->database}.orders (id UInt64) ENGINE = MergeTree ORDER BY id");
        $this->server->execute("CREATE TABLE {$this->database}.legacy (id UInt64) ENGINE = MergeTree ORDER BY id");

        static::assertSame(Command::SUCCESS, $this->tester->execute(['--drop-if-exists' => true]));
        static::assertStringContainsString(
            'DROP TABLE IF EXISTS',
            $this->migrations->readFile($this->migrations->files()[0]),
        );
    }

    public function test_from_empty_schema_writes_the_whole_catalog(): void
    {
        $this->server->execute("CREATE TABLE {$this->database}.orders (id UInt64) ENGINE = MergeTree ORDER BY id");

        static::assertSame(Command::SUCCESS, $this->tester->execute(['--from-empty-schema' => true]));
        static::assertStringContainsString('CREATE TABLE', $this->migrations->readFile($this->migrations->files()[0]));
    }

    public function test_no_changes_fails(): void
    {
        $this->server->execute("CREATE TABLE {$this->database}.orders (id UInt64) ENGINE = MergeTree ORDER BY id");

        static::assertSame(Command::FAILURE, $this->tester->execute([]));
        static::assertStringContainsString(
            'No changes detected between source and target catalog.',
            $this->tester->getDisplay(true),
        );
        static::assertSame([], $this->migrations->files());
    }

    #[TestWith([true, 1])]
    #[TestWith([false, 0])]
    public function test_a_change_without_a_safe_way_back(bool $generateRollback, int $notes): void
    {
        $this->server->execute("CREATE TABLE {$this->database}.orders (total Int32) ENGINE = MergeTree ORDER BY ()");
        $this->context->boot([
            'connections' => ['default' => ['dsn' => '%env(CLICKHOUSE_URL)%', 'database' => $this->database]],
            'migrations' => [
                'enabled' => true,
                'directory' => $this->migrations->path()->path(),
                'generate_rollback' => $generateRollback,
            ],
            'catalog_providers' => [[
                'catalog' => clickhouse_catalog([
                    clickhouse_database($this->database, [
                        clickhouse_table('orders', [clickhouse_column('total', 'Int64')]),
                    ]),
                ])->normalize(),
            ]],
        ]);
        $tester = $this->command('diff', ['name' => 'wider']);

        static::assertSame(Command::SUCCESS, $tester->getStatusCode());
        static::assertCount(1, $this->migrations->files());
        static::assertSame($notes, substr_count(
            (string) preg_replace('~[\s!]+~', ' ', $tester->getDisplay(true)),
            '[NOTE] No rollback file: a change of this migration has no safe way back. Write rollback.php by hand, or go on without one.',
        ));
    }

    public function test_writes_the_migration_and_the_rollback(): void
    {
        static::assertSame(Command::SUCCESS, $this->tester->execute(['name' => 'add_orders']));

        $files = $this->migrations->files();

        static::assertCount(2, $files);
        static::assertMatchesRegularExpression('~^\d{14}_add_orders/migration\.php$~', $files[0]);
        static::assertMatchesRegularExpression('~^\d{14}_add_orders/rollback\.php$~', $files[1]);
        static::assertStringContainsString('CREATE TABLE', $this->migrations->readFile($files[0]));
        static::assertStringContainsString('DROP TABLE', $this->migrations->readFile($files[1]));
        static::assertStringContainsString('Generated migration: ', $this->tester->getDisplay(true));
        static::assertStringContainsString($files[0], $this->tester->getDisplay(true));
        static::assertStringContainsString($files[1], $this->tester->getDisplay(true));
        static::assertStringNotContainsString('No rollback file', $this->tester->getDisplay(true));
    }
}
