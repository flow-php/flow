<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context\FilesystemContext;
use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context\SymfonyContext;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Lock\TableMigrationLock;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

use function array_map;
use function bin2hex;
use function Flow\Types\DSL\type_string;
use function random_bytes;

abstract class CommandTestCase extends TestCase
{
    protected SymfonyContext $context;

    protected string $database;

    protected FilesystemContext $migrations;

    protected Client $server;

    protected function setUp(): void
    {
        $this->context = new SymfonyContext();
        $this->server = $this->context->server();
        $this->database = 'flow_bundle_' . bin2hex(random_bytes(4));
        $this->migrations = new FilesystemContext();
        $this->context->bootForCommands($this->database, $this->migrations->path()->path());
    }

    /**
     * @param array<string, mixed> $input
     */
    public function command(string $id, array $input = []): CommandTester
    {
        $tester = new CommandTester($this->context->service("flow.clickhouse.command.{$id}", Command::class));
        $tester->execute($input, ['interactive' => false]);

        return $tester;
    }

    public function holdMigrationLock(): void
    {
        static::assertTrue(new TableMigrationLock($this->context->service(
            'flow.clickhouse.default.client',
            Client::class,
        ))->acquire(
            $this->database . '.' . $this->context->service(Configuration::class, Configuration::class)->tableName,
        ));
    }

    /**
     * @return list<string> the tables of the database of the test, sorted
     */
    public function tables(): array
    {
        return array_map(
            static fn(array $row): string => type_string()->assert($row['name']),
            $this->server->fetchAll('SELECT name FROM system.tables WHERE database = {database:String} ORDER BY name', [
                'database' => $this->database,
            ]),
        );
    }

    protected function tearDown(): void
    {
        $this->migrations->cleanup();
        $this->context->shutdown();
        $this->server->execute("DROP DATABASE IF EXISTS {$this->database}");
    }
}
