<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\ClickHouse\Migrations\MigrationState;
use Flow\ClickHouse\Migrations\MigrationStatus;
use Flow\ClickHouse\Migrations\Migrator;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Console\Style\SymfonyStyle;

use function array_filter;
use function array_slice;
use function count;
use function iterator_to_array;
use function sprintf;

#[AsCommand(name: 'flow:clickhouse:migrations:latest', description: 'Output the latest available migration versions')]
final class LatestCommand extends Command
{
    private const int SHOWN = 5;

    public function __construct(
        private readonly Migrator $migrator,
    ) {
        parent::__construct();
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $io = new SymfonyStyle($input, $output);
        $statuses = array_filter(
            iterator_to_array($this->migrator->status()),
            static fn(MigrationStatus $status): bool => $status->state !== MigrationState::UNAVAILABLE,
        );

        if ($statuses === []) {
            $io->note('No migrations available.');

            return Command::SUCCESS;
        }

        $io->title('Latest Migrations');

        $rows = [];

        foreach (array_slice($statuses, -self::SHOWN) as $status) {
            $rows[] = [
                ' ',
                new MigrationsConsole($io)->label($status->state),
                (string) $status->version,
                $status->name,
            ];
        }

        $rows[count($rows) - 1][0] = '<fg=cyan>►</>';

        $io->table(['', 'Status', 'Version', 'Name'], $rows);

        if (count($statuses) > self::SHOWN) {
            $io->text(sprintf('  <fg=gray>Showing last %d of %d migrations</>', self::SHOWN, count($statuses)));
            $io->newLine();
        }

        return Command::SUCCESS;
    }
}
