<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\ClickHouse\Migrations\MigrationState;
use Flow\ClickHouse\Migrations\Migrator;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Console\Style\SymfonyStyle;

use function count;
use function sprintf;

#[AsCommand(name: 'flow:clickhouse:migrations:up-to-date', description: 'Check if all migrations have been executed')]
final class UpToDateCommand extends Command
{
    public function __construct(
        private readonly Migrator $migrator,
    ) {
        parent::__construct();
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $io = new SymfonyStyle($input, $output);
        $statuses = $this->migrator->status();
        $pending = count($statuses->pending());
        $failed = count($statuses->failed());

        if ($pending === 0 && $failed === 0) {
            $io->success('All migrations are up to date.');

            return Command::SUCCESS;
        }

        $rows = [];

        foreach ($statuses as $status) {
            if ($status->state === MigrationState::PENDING || $status->state === MigrationState::FAILED) {
                $rows[] = [
                    new MigrationsConsole($io)->label($status->state),
                    (string) $status->version,
                    $status->name,
                ];
            }
        }

        $io->error(sprintf('Out of date! %d pending and %d failed migration(s).', $pending, $failed));
        $io->table(['Status', 'Version', 'Name'], $rows);

        if ($failed > 0) {
            new MigrationsConsole($io)->failed($statuses);

            return Command::FAILURE;
        }

        $io->text('  Run flow:clickhouse:migrations:migrate to execute them.');
        $io->newLine();

        return Command::FAILURE;
    }
}
