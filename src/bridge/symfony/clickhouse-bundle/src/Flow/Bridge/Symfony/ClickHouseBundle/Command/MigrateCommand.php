<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Exception\MigrationLockedException;
use Flow\ClickHouse\Exception\UnresolvedMigrationException;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\ExecutionResult;
use Flow\ClickHouse\Migrations\Migrator;
use Flow\ClickHouse\Migrations\Version;
use Flow\ClickHouse\Migrations\VersionResolver;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputArgument;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Console\Style\SymfonyStyle;

use function count;
use function Flow\Types\DSL\type_string;
use function hrtime;
use function sprintf;
use function usleep;

#[AsCommand(name: 'flow:clickhouse:migrations:migrate', description: 'Execute migrations')]
final class MigrateCommand extends Command
{
    /**
     * @param non-negative-int $lockTimeoutSeconds
     */
    public function __construct(
        private readonly Migrator $migrator,
        private readonly VersionResolver $resolver,
        private readonly Configuration $configuration,
        private readonly int $lockTimeoutSeconds = 300,
    ) {
        parent::__construct();
    }

    protected function configure(): void
    {
        $this->addArgument(
            'version',
            InputArgument::OPTIONAL,
            'The version to migrate to (first, prev, next, latest, or version string)',
            'latest',
        )->addOption(
            'dry-run',
            null,
            InputOption::VALUE_NONE,
            'Print the statements of the migrations and execute nothing',
        );
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $io = new SymfonyStyle($input, $output);
        $versionAlias = type_string()->assert($input->getArgument('version'));
        $dryRun = $input->getOption('dry-run') === true;

        $io->title('Migrate' . ($dryRun ? ' (dry run)' : ''));

        $io->definitionList(['Target' => "<fg=cyan>{$versionAlias}</>"], [
            'Directory' => "<fg=gray>{$this->configuration->migrationsDirectory}</>",
        ]);

        $statuses = $this->migrator->status();

        if (count($statuses) === 0) {
            $io->success('No migrations found.');

            return Command::SUCCESS;
        }

        if (count($statuses->pending()) === 0 && count($statuses->failed()) === 0 && $versionAlias === 'latest') {
            $io->success('Already up to date.');

            return Command::SUCCESS;
        }

        $statusRows = [];

        foreach ($statuses as $migration) {
            $statusRows[] = [
                new MigrationsConsole($io)->label($migration->state),
                (string) $migration->version,
                $migration->name,
            ];
        }

        $io->table(['Status', 'Version', 'Name'], $statusRows);

        try {
            $version = $this->resolver->resolve($versionAlias);
        } catch (MigrationException $exception) {
            $io->error($exception->getMessage());

            return Command::FAILURE;
        }

        if (
            !$dryRun
            && $input->isInteractive()
            && !$io->confirm(sprintf('Migrate to version <fg=cyan>%s</>?', $version), false)
        ) {
            $io->warning('Migration cancelled.');

            return Command::SUCCESS;
        }

        $results = $this->migrateWhenTheLockIsFree($io, $version, $dryRun);

        return $results === null ? Command::FAILURE : $this->printResults($io, $results, $dryRun);
    }

    /**
     * @return null|list<ExecutionResult> null: nothing ran, and the reason is printed
     */
    private function migrateWhenTheLockIsFree(SymfonyStyle $io, Version $version, bool $dryRun): ?array
    {
        $deadline = hrtime(true) + ($this->lockTimeoutSeconds * 1_000_000_000);
        $waiting = false;

        while (true) {
            try {
                return $this->migrator->migrate($version, $dryRun);
            } catch (MigrationLockedException $exception) {
                if (hrtime(true) >= $deadline) {
                    $io->error([
                        $exception->getMessage(),
                        sprintf(
                            'Waited %d seconds. Raise flow_clickhouse.migrations.lock.timeout to wait longer.',
                            $this->lockTimeoutSeconds,
                        ),
                    ]);

                    return null;
                }

                if (!$waiting) {
                    $io->note(sprintf(
                        'Another process is running migrations. Waiting up to %d seconds for it to finish...',
                        $this->lockTimeoutSeconds,
                    ));
                    $waiting = true;
                }

                usleep(1_000_000);
            } catch (UnresolvedMigrationException $exception) {
                new MigrationsConsole($io)->unresolved($exception);

                return null;
            } catch (MigrationException $exception) {
                $io->error($exception->getMessage());

                return null;
            }
        }
    }

    /**
     * @param list<ExecutionResult> $results
     */
    private function printResults(SymfonyStyle $io, array $results, bool $dryRun): int
    {
        if (count($results) === 0) {
            $io->success('Already up to date.');

            return Command::SUCCESS;
        }

        $rows = [];
        $totalTime = 0;

        foreach ($results as $result) {
            $totalTime += $result->executionTimeMs;
            $direction = $result->direction === Direction::UP ? '<fg=green>UP</>' : '<fg=yellow>DOWN</>';

            if ($dryRun) {
                $io->section(sprintf('%s %s', $result->direction === Direction::UP ? 'UP' : 'DOWN', $result->version));
                $io->writeln($result->statements);
                $io->newLine();
            }

            if ($result->error !== null) {
                $rows[] = [$direction, (string) $result->version, '<fg=red>FAILED</>', $result->executionTimeMs . 'ms'];
                $io->table(['Direction', 'Version', 'Result', 'Time'], $rows);
                if ($result->error instanceof UnresolvedMigrationException) {
                    new MigrationsConsole($io)->unresolved($result->error);

                    return Command::FAILURE;
                }

                $io->error($result->error->getMessage());

                return Command::FAILURE;
            }

            $rows[] = [$direction, (string) $result->version, '<fg=green>OK</>', $result->executionTimeMs . 'ms'];
        }

        $io->table(['Direction', 'Version', 'Result', 'Time'], $rows);

        if ($dryRun) {
            $io->note('Dry run completed. No changes were applied.');

            return Command::SUCCESS;
        }

        $io->success(sprintf('%d migration(s) executed in %dms.', count($results), $totalTime));

        return Command::SUCCESS;
    }
}
