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

#[AsCommand(name: 'flow:clickhouse:migrations:list', description: 'List all available migrations')]
final class ListCommand extends Command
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

        $io->title('Migrations');

        if ($statuses->isEmpty()) {
            $io->note('No migrations found.');

            return Command::SUCCESS;
        }

        $rows = [];

        foreach ($statuses as $status) {
            $rows[] = [
                new MigrationsConsole($io)->label($status->state),
                (string) $status->version,
                $status->name,
                '<fg=gray>' . ($status->executedAt?->format('Y-m-d H:i:s') ?? '-') . '</>',
            ];
        }

        $io->table(['Status', 'Version', 'Name', 'Executed at'], $rows);

        $pending = count($statuses->pending());
        $failed = count($statuses->failed());

        $io->text(sprintf(
            '  <fg=green>%d</> executed, <fg=%s>%d</> pending, <fg=%s>%d</> failed',
            count($statuses->executed()),
            $pending > 0 ? 'yellow' : 'green',
            $pending,
            $failed > 0 ? 'red' : 'green',
            $failed,
        ));
        $io->newLine();

        new MigrationsConsole($io)->failed($statuses);

        return Command::SUCCESS;
    }
}
