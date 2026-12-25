<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Exception\UnresolvedMigrationException;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Migrator;
use Flow\ClickHouse\Migrations\Version;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputArgument;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Console\Style\SymfonyStyle;

use function Flow\Types\DSL\type_string;
use function sprintf;

#[AsCommand(name: 'flow:clickhouse:migrations:execute', description: 'Execute a single migration')]
final class ExecuteCommand extends Command
{
    public function __construct(
        private readonly Migrator $migrator,
    ) {
        parent::__construct();
    }

    protected function configure(): void
    {
        $this
            ->addArgument('version', InputArgument::REQUIRED, 'The migration version to execute')
            ->addOption(
                'dry-run',
                null,
                InputOption::VALUE_NONE,
                'Print the statements of the migration and execute nothing',
            )
            ->addOption('up', null, InputOption::VALUE_NONE, 'Execute the migration up (default)')
            ->addOption('down', null, InputOption::VALUE_NONE, 'Execute the migration down');
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $io = new SymfonyStyle($input, $output);
        $dryRun = $input->getOption('dry-run') === true;
        $direction = $input->getOption('down') === true ? Direction::DOWN : Direction::UP;
        $label = $direction === Direction::UP ? '<fg=green>UP</>' : '<fg=yellow>DOWN</>';

        $io->title('Execute Migration' . ($dryRun ? ' (dry run)' : ''));

        try {
            $version = Version::fromString(type_string()->assert($input->getArgument('version')));
        } catch (MigrationException $exception) {
            $io->error($exception->getMessage());

            return Command::FAILURE;
        }

        $io->definitionList(['Version' => "<fg=cyan>{$version}</>"], ['Direction' => $label]);

        if (
            !$dryRun
            && $input->isInteractive()
            && !$io->confirm(
                sprintf('Execute migration %s %s?', $direction === Direction::UP ? 'UP' : 'DOWN', $version),
                false,
            )
        ) {
            $io->warning('Execution cancelled.');

            return Command::SUCCESS;
        }

        try {
            $result = $this->migrator->executeVersion($version, $direction, $dryRun);
        } catch (UnresolvedMigrationException $exception) {
            new MigrationsConsole($io)->unresolved($exception);

            return Command::FAILURE;
        } catch (MigrationException $exception) {
            $io->error($exception->getMessage());

            return Command::FAILURE;
        }

        if ($dryRun) {
            $io->writeln($result->statements);
            $io->newLine();
        }

        if ($result->error !== null) {
            if ($result->error instanceof UnresolvedMigrationException) {
                new MigrationsConsole($io)->unresolved($result->error);

                return Command::FAILURE;
            }

            $io->error($result->error->getMessage());

            return Command::FAILURE;
        }

        $io->table(['Direction', 'Version', 'Result', 'Time'], [
            [$label, (string) $version, '<fg=green>OK</>', $result->executionTimeMs . 'ms'],
        ]);

        if ($dryRun) {
            $io->note('Dry run completed. No changes were applied.');

            return Command::SUCCESS;
        }

        $io->success(sprintf('Migration %s executed in %dms.', $version, $result->executionTimeMs));

        return Command::SUCCESS;
    }
}
