<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\ClickHouse\Migrations\Migrator;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Console\Style\SymfonyStyle;

use function count;
use function sprintf;

#[AsCommand(name: 'flow:clickhouse:migrations:status', description: 'View the migration status')]
final class StatusCommand extends Command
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
        $unavailable = count($statuses->unavailable());

        $io->title('Migration Status');
        $io->definitionList(
            ['Total migrations' => (string) count($statuses)],
            ['Executed' => sprintf('<fg=green>%d</>', count($statuses->executed()))],
            ['Pending' => sprintf('<fg=%s>%d</>', $pending > 0 ? 'yellow' : 'green', $pending)],
            ['Failed' => sprintf('<fg=%s>%d</>', $failed > 0 ? 'red' : 'green', $failed)],
            ['Unavailable' => sprintf('<fg=%s>%d</>', $unavailable > 0 ? 'red' : 'green', $unavailable)],
        );

        if ($failed > 0) {
            new MigrationsConsole($io)->failed($statuses);

            return Command::SUCCESS;
        }

        if ($pending > 0) {
            $io->warning(sprintf(
                '%d migration(s) pending. Run flow:clickhouse:migrations:migrate to execute.',
                $pending,
            ));

            return Command::SUCCESS;
        }

        $io->success('All migrations are up to date.');

        return Command::SUCCESS;
    }
}
