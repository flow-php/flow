<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\ClickHouse\Exception\UnresolvedMigrationException;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\MigrationState;
use Flow\ClickHouse\Migrations\MigrationStatusList;
use Flow\ClickHouse\Migrations\Version;
use Symfony\Component\Console\Style\SymfonyStyle;

use function sprintf;

final readonly class MigrationsConsole
{
    public function __construct(
        private SymfonyStyle $io,
    ) {}

    public function label(MigrationState $state): string
    {
        return match ($state) {
            MigrationState::EXECUTED => '<fg=green>EXECUTED</>',
            MigrationState::PENDING => '<fg=yellow>PENDING</>',
            MigrationState::FAILED => '<fg=red>FAILED</>',
            MigrationState::UNAVAILABLE => '<fg=red>UNAVAILABLE</>',
        };
    }

    public function failed(MigrationStatusList $statuses): void
    {
        foreach ($statuses->failed() as $status) {
            $this->io->error(
                $status->error === null
                    ? sprintf('%s "%s" started and has no end.', $this->subject($status->direction), $status->version)
                    : sprintf(
                        '%s "%s" failed: %s',
                        $this->subject($status->direction),
                        $status->version,
                        $status->error,
                    ),
            );
            $this->resolveCommands($status->version, $status->direction);
        }
    }

    public function unresolved(UnresolvedMigrationException $exception): void
    {
        $this->io->error(
            $exception->error === null
                ? sprintf('%s "%s" started and has no end.', $this->subject($exception->direction), $exception->version)
                : sprintf(
                    "%s \"%s\" failed at statement %d: %s\n%s",
                    $this->subject($exception->direction),
                    $exception->version,
                    $exception->appliedStatements + 1,
                    $exception->error,
                    $exception->appliedStatementsText(),
                ),
        );
        $this->resolveCommands($exception->version, $exception->direction);
    }

    private function subject(?Direction $direction): string
    {
        return $direction === Direction::DOWN ? 'The rollback of migration' : 'Migration';
    }

    private function resolveCommands(Version $version, ?Direction $direction): void
    {
        $this->io->note('Repair the database, then run one of:');
        $this->io->text(
            $direction === Direction::DOWN
                ? [
                    sprintf(
                        '  bin/console flow:clickhouse:migrations:resolve %s --executed   (run the rollback again)',
                        $version,
                    ),
                    sprintf(
                        '  bin/console flow:clickhouse:migrations:resolve %s --pending    (the migration is rolled back)',
                        $version,
                    ),
                ]
                : [
                    sprintf(
                        '  bin/console flow:clickhouse:migrations:resolve %s --pending    (run it again)',
                        $version,
                    ),
                    sprintf('  bin/console flow:clickhouse:migrations:resolve %s --executed   (go on)', $version),
                ],
        );
        $this->io->newLine();
    }
}
