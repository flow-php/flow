<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\Generator\MigrationGenerator;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputArgument;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Console\Style\SymfonyStyle;

use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function sprintf;

#[AsCommand(name: 'flow:clickhouse:migrations:generate', description: 'Generate a blank migration')]
final class GenerateCommand extends Command
{
    public function __construct(
        private readonly MigrationGenerator $generator,
    ) {
        parent::__construct();
    }

    protected function configure(): void
    {
        $this->addArgument('name', InputArgument::OPTIONAL, 'The name of the migration (e.g. \'backfill_totals\')');
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $io = new SymfonyStyle($input, $output);

        try {
            $generated = $this->generator->generateDataMigration(
                type_optional(type_string())->assert($input->getArgument('name')),
            );
        } catch (MigrationException $exception) {
            $io->error($exception->getMessage());

            return Command::FAILURE;
        }

        $rows = [['<fg=cyan>Migration</>', $generated->migration->path()]];

        if ($generated->rollback !== null) {
            $rows[] = ['<fg=cyan>Rollback</>', $generated->rollback->path()];
        }

        $io->success(sprintf('Generated migration: %s', $generated->version));
        $io->table(['File', 'Path'], $rows);

        return Command::SUCCESS;
    }
}
