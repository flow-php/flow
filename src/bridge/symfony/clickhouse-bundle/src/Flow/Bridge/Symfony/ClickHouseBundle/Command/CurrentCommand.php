<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\ClickHouse\Migrations\MigrationState;
use Flow\ClickHouse\Migrations\Migrator;
use Flow\ClickHouse\Migrations\Store\ExecutedMigration;
use Flow\ClickHouse\Migrations\Store\MigrationStore;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Console\Style\SymfonyStyle;

use function array_filter;
use function array_last;
use function count;
use function iterator_to_array;

#[AsCommand(name: 'flow:clickhouse:migrations:current', description: 'Output the current migration version')]
final class CurrentCommand extends Command
{
    public function __construct(
        private readonly MigrationStore $store,
        private readonly Migrator $migrator,
    ) {
        parent::__construct();
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $io = new SymfonyStyle($input, $output);

        $latest = array_last(array_filter(
            iterator_to_array($this->store->executedMigrations()),
            static fn(ExecutedMigration $row): bool => $row->state === MigrationState::EXECUTED->value,
        ));

        $io->title('Current Migration');

        if ($latest === null) {
            $io->note('No migrations have been executed yet.');

            return Command::SUCCESS;
        }

        $statuses = $this->migrator->status();

        $io->definitionList(
            ['Version' => "<fg=cyan>{$latest->version}</>"],
            ['Executed at' => '<fg=gray>' . $latest->executedAt->format('Y-m-d H:i:s') . '</>'],
            ['Execution time' => $latest->executionTimeMs === null ? '<fg=gray>-</>' : $latest->executionTimeMs . 'ms'],
            ['Executed' => (string) count($statuses->executed())],
            ['Unavailable' => (string) count($statuses->unavailable())],
        );

        return Command::SUCCESS;
    }
}
