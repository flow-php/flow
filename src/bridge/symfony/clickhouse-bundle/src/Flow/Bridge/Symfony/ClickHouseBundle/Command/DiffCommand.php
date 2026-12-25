<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Exception\SchemaException;
use Flow\ClickHouse\Migrations\Configuration;
use Flow\ClickHouse\Migrations\Generator\DiffMigrationGenerator;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputArgument;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Console\Style\SymfonyStyle;

use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function sprintf;

#[AsCommand(
    name: 'flow:clickhouse:migrations:diff',
    description: 'Generate a migration by comparing the current database to the catalog',
)]
final class DiffCommand extends Command
{
    public function __construct(
        private readonly DiffMigrationGenerator $diffGenerator,
        private readonly Configuration $configuration,
    ) {
        parent::__construct();
    }

    protected function configure(): void
    {
        $this
            ->addArgument('name', InputArgument::OPTIONAL, 'The name of the migration (e.g. \'add_categories\')')
            ->addOption('allow-empty-diff', null, InputOption::VALUE_NONE, 'Do not fail when no changes are detected')
            ->addOption('from-empty-schema', null, InputOption::VALUE_NONE, 'Generate as if the database were empty')
            ->addOption(
                'drop-if-exists',
                null,
                InputOption::VALUE_NONE,
                'Write IF EXISTS into the DROP statements (overrides migrations.drop_if_exists for this run)',
            );
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $io = new SymfonyStyle($input, $output);

        try {
            $generated = $this->diffGenerator->generate(
                type_optional(type_string())->assert($input->getArgument('name')),
                $input->getOption('allow-empty-diff') === true,
                $input->getOption('from-empty-schema') === true,
                $input->getOption('drop-if-exists') === true ? true : null,
            );
        } catch (MigrationException $exception) {
            $io->warning($exception->getMessage());

            return Command::FAILURE;
        } catch (SchemaException $exception) {
            $io->error($exception->getMessage());

            return Command::FAILURE;
        }

        $rows = [['<fg=cyan>Migration</>', $generated->migration->path()]];

        if ($generated->rollback !== null) {
            $rows[] = ['<fg=cyan>Rollback</>', $generated->rollback->path()];
        }

        $io->success(sprintf('Generated migration: %s', $generated->version));
        $io->table(['File', 'Path'], $rows);

        if ($this->configuration->generateRollback && $generated->rollback === null) {
            $io->note(sprintf(
                'No rollback file: a change of this migration has no safe way back. Write %s by hand, or go on without one.',
                $this->configuration->rollbackFileName,
            ));
        }

        return Command::SUCCESS;
    }
}
