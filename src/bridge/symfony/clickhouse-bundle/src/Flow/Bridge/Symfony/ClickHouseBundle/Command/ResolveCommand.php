<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\ClickHouse\Exception\MigrationException;
use Flow\ClickHouse\Migrations\MigrationState;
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

#[AsCommand(name: 'flow:clickhouse:migrations:resolve', description: 'Unblock the migrations after a failed migration')]
final class ResolveCommand extends Command
{
    public function __construct(
        private readonly Migrator $migrator,
    ) {
        parent::__construct();
    }

    protected function configure(): void
    {
        $this
            ->addArgument('version', InputArgument::REQUIRED, 'The version of the failed migration')
            ->addOption('pending', null, InputOption::VALUE_NONE, 'The next migrate runs the migration again')
            ->addOption('executed', null, InputOption::VALUE_NONE, 'The migration counts as executed');
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $io = new SymfonyStyle($input, $output);
        $pending = $input->getOption('pending') === true;

        if ($pending === ($input->getOption('executed') === true)) {
            $io->error('Give one of --pending and --executed.');

            return Command::FAILURE;
        }

        try {
            $version = Version::fromString(type_string()->assert($input->getArgument('version')));
            $this->migrator->resolve($version, $pending ? MigrationState::PENDING : MigrationState::EXECUTED);
        } catch (MigrationException $exception) {
            $io->error($exception->getMessage());

            return Command::FAILURE;
        }

        $io->success(sprintf(
            $pending
                ? 'Migration %s is pending again. Run flow:clickhouse:migrations:migrate.'
                : 'Migration %s counts as executed.',
            $version,
        ));

        return Command::SUCCESS;
    }
}
