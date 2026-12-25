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

#[AsCommand(name: 'flow:clickhouse:database:create', description: 'Create the configured ClickHouse database')]
final class CreateDatabaseCommand extends Command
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
        $this->addOption('connection', 'c', InputOption::VALUE_REQUIRED, 'The connection to use')->addOption(
            'if-not-exists',
            null,
            InputOption::VALUE_NONE,
            'Do not fail if the database already exists',
        );
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $connection = new ConnectionOption($this->connections)->name($input);
        $parameters = type_instance_of(ConnectionParameters::class)->assert($this->container->get(
            "flow.clickhouse.{$connection}.connection_parameters",
        ));
        $client = type_instance_of(Client::class)->assert($this->container->get(
            "flow.clickhouse.{$connection}.system_client",
        ));
        $database = $parameters->database();

        if (
            $client->fetchScalarInt('SELECT count() FROM system.databases WHERE name = {name:String}', [
                'name' => $database,
            ]) > 0
        ) {
            if ($input->getOption('if-not-exists')) {
                $output->writeln(sprintf('<info>Database "%s" already exists.</info>', $database));

                return Command::SUCCESS;
            }

            $output->writeln(sprintf(
                '<error>Database "%s" already exists. Use --if-not-exists to succeed when it exists.</error>',
                $database,
            ));

            return Command::FAILURE;
        }

        $client->execute(clickhouse_database($database)->toSql());
        $output->writeln(sprintf('<info>Database "%s" created successfully.</info>', $database));

        return Command::SUCCESS;
    }
}
