<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\PostgreSqlBundle\Command;

use Flow\PostgreSql\Migrations\Configuration as MigrationsConfiguration;
use Flow\PostgreSql\Migrations\Direction;
use Flow\PostgreSql\Migrations\Exception\MigrationException;
use Flow\PostgreSql\Migrations\Exception\MigrationLockedException;
use Flow\PostgreSql\Migrations\MigrationState;
use Flow\PostgreSql\Migrations\Migrator;
use Flow\PostgreSql\Migrations\VersionResolver;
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

#[AsCommand(name: 'flow:migrations:migrate', description: 'Execute migrations')]
final class MigrateCommand extends Command
{
    /**
     * @param non-negative-int $lockTimeoutSeconds
     * @param non-negative-int $lockPollIntervalMilliseconds
     */
    public function __construct(
        private readonly Migrator $migrator,
        private readonly VersionResolver $resolver,
        private readonly MigrationsConfiguration $configuration,
        private readonly int $lockTimeoutSeconds = 300,
        private readonly int $lockPollIntervalMilliseconds = 1000,
    ) {
        parent::__construct();
    }

    protected function configure(): void
    {
        $this
            ->addArgument(
                'version',
                InputArgument::OPTIONAL,
                'The version to migrate to (first, prev, next, latest, or version string)',
                'latest',
            )
            ->addOption('dry-run', null, InputOption::VALUE_NONE, 'Execute migration as a dry run')
            ->addOption('all-or-nothing', null, InputOption::VALUE_NONE, 'Wrap the entire migration in a transaction');
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $io = new SymfonyStyle($input, $output);
        $versionAlias = type_string()->assert($input->getArgument('version'));
        $dryRun = $input->getOption('dry-run') === true;
        $allOrNothing = $input->getOption('all-or-nothing') ? true : null;

        $io->title('Migrate' . ($dryRun ? ' (dry run)' : ''));

        $io->definitionList(['Target' => "<fg=cyan>{$versionAlias}</>"], [
            'Directory' => "<fg=gray>{$this->configuration->migrationsDirectory}</>",
        ]);

        $statuses = $this->migrator->status();
        $pendingCount = count($statuses->pending());

        if (count($statuses) === 0) {
            $io->success('No migrations found.');

            return Command::SUCCESS;
        }

        if ($pendingCount === 0 && $versionAlias === 'latest') {
            $io->success('Already up to date.');

            return Command::SUCCESS;
        }

        $statusRows = [];

        foreach ($statuses as $migration) {
            $stateLabel = match ($migration->state) {
                MigrationState::EXECUTED => '<fg=green>EXECUTED</>',
                MigrationState::PENDING => '<fg=yellow>PENDING</>',
                MigrationState::UNAVAILABLE => '<fg=red>UNAVAILABLE</>',
            };
            $statusRows[] = [$stateLabel, (string) $migration->version, $migration->name];
        }

        $io->table(['Status', 'Version', 'Name'], $statusRows);

        $version = $this->resolver->resolve($versionAlias);

        if (
            !$dryRun
            && $input->isInteractive()
            && !$io->confirm(sprintf('Migrate to version <fg=cyan>%s</>?', $version), false)
        ) {
            $io->warning('Migration cancelled.');

            return Command::SUCCESS;
        }

        $deadline = hrtime(true) + ($this->lockTimeoutSeconds * 1_000_000_000);
        $waiting = false;

        while (true) {
            try {
                $results = $this->migrator->migrate($version, $dryRun, $allOrNothing);

                break;
            } catch (MigrationLockedException) {
                if (hrtime(true) >= $deadline) {
                    $io->error(sprintf(
                        'Another process is still running migrations after %d seconds. Run the command again when it finishes, or raise flow_postgresql.migrations.lock.timeout.',
                        $this->lockTimeoutSeconds,
                    ));

                    return Command::FAILURE;
                }

                if (!$waiting) {
                    $io->note(sprintf(
                        'Another process is running migrations. Waiting up to %d seconds for it to finish...',
                        $this->lockTimeoutSeconds,
                    ));
                    $waiting = true;
                }

                usleep($this->lockPollIntervalMilliseconds * 1000);
            } catch (MigrationException $exception) {
                $io->error($exception->getMessage());

                return Command::FAILURE;
            }
        }

        if (count($results) === 0) {
            $io->success('Already up to date.');

            return Command::SUCCESS;
        }

        $rows = [];
        $totalTime = 0;

        foreach ($results as $result) {
            $totalTime += $result->executionTimeMs;
            $direction = $result->direction === Direction::UP ? '<fg=green>UP</>' : '<fg=yellow>DOWN</>';

            if ($result->error !== null) {
                $rows[] = [$direction, (string) $result->version, '<fg=red>FAILED</>', $result->executionTimeMs . 'ms'];
                $io->table(['Direction', 'Version', 'Result', 'Time'], $rows);
                $io->error(sprintf('%s failed: %s', $result->version, $result->error->getMessage()));

                return Command::FAILURE;
            }

            if ($result->skipped) {
                $rows[] = [$direction, (string) $result->version, '<fg=gray>SKIPPED</>', '-'];
            } else {
                $rows[] = [$direction, (string) $result->version, '<fg=green>OK</>', $result->executionTimeMs . 'ms'];
            }
        }

        $io->table(['Direction', 'Version', 'Result', 'Time'], $rows);

        if ($dryRun) {
            $io->note('Dry run completed. No changes were applied.');
        } else {
            $io->success(sprintf('%d migration(s) executed in %dms.', count($results), $totalTime));
        }

        return Command::SUCCESS;
    }
}
