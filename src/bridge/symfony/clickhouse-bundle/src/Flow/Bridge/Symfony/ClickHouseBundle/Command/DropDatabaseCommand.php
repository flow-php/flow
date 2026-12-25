<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\ConnectionParameters;
use Psr\Container\ContainerInterface;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;

use function Flow\ClickHouse\DSL\clickhouse_database;
use function Flow\Types\DSL\type_instance_of;
use function sprintf;

#[AsCommand(name: 'flow:clickhouse:database:drop', description: 'Drop the configured ClickHouse database')]
final class DropDatabaseCommand extends Command
{
    /**
     * @param non-empty-list<string> $connections
     */
    public function __construct(
        private readonly ContainerInterface $container,
        private readonly array $connections,
    ) {
        parent::__construct();
    }

    protected function configure(): void
    {
        $this
            ->addOption('connection', 'c', InputOption::VALUE_REQUIRED, 'The connection to use')
            ->addOption('if-exists', null, InputOption::VALUE_NONE, 'Do not fail if the database does not exist')
            ->addOption('force', null, InputOption::VALUE_NONE, 'Required to drop the database');
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $connection = new ConnectionOption($this->connections)->name($input);
        $database = type_instance_of(ConnectionParameters::class)
            ->assert($this->container->get("flow.clickhouse.{$connection}.connection_parameters"))
            ->database();

        if (!$input->getOption('force')) {
            $output->writeln(sprintf(
                '<error>Dropping database "%s" cannot be undone. Use --force to proceed.</error>',
                $database,
            ));

            return Command::FAILURE;
        }

        $client = type_instance_of(Client::class)->assert($this->container->get(
            "flow.clickhouse.{$connection}.system_client",
        ));

        if (
            $client->fetchScalarInt('SELECT count() FROM system.databases WHERE name = {name:String}', [
                'name' => $database,
            ]) === 0
        ) {
            if ($input->getOption('if-exists')) {
                $output->writeln(sprintf('<info>Database "%s" does not exist.</info>', $database));

                return Command::SUCCESS;
            }

            $output->writeln(sprintf(
                '<error>Database "%s" does not exist. Use --if-exists to succeed when it is missing.</error>',
                $database,
            ));

            return Command::FAILURE;
        }

        $client->execute(clickhouse_database($database)->toDropSql());
        $output->writeln(sprintf('<info>Database "%s" dropped successfully.</info>', $database));

        return Command::SUCCESS;
    }
}
