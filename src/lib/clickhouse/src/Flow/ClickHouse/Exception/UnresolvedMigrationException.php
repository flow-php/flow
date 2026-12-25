<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Exception;

use DateTimeImmutable;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Version;
use Throwable;

use function gmdate;
use function sprintf;

final class UnresolvedMigrationException extends MigrationException
{
    /**
     * @param null|string $error null: the migration started and has no end
     */
    public function __construct(
        string $message,
        public readonly Version $version,
        public readonly Direction $direction,
        public readonly int $appliedStatements,
        public readonly ?string $error,
        ?Throwable $previous = null,
    ) {
        parent::__construct($message, 0, $previous);
    }

    public static function failed(
        Direction $direction,
        Version $version,
        int $statements,
        string $error,
        ?Throwable $previous = null,
    ): self {
        return new self(
            sprintf(
                match ($direction) {
                    Direction::UP
                        => "Migration \"%s\" failed at statement %d: %s\n%s\nRepair the database, then call \$migrator->resolve() with PENDING to run it again, or with EXECUTED to go on.",
                    Direction::DOWN
                        => "The rollback of migration \"%s\" failed at statement %d: %s\n%s\nRepair the database, then call \$migrator->resolve() with EXECUTED to run the rollback again, or with PENDING if the migration is fully rolled back.",
                },
                $version,
                $statements + 1,
                $error,
                self::appliedText($direction, $statements),
            ),
            $version,
            $direction,
            $statements,
            $error,
            $previous,
        );
    }

    public function appliedStatementsText(): string
    {
        return self::appliedText($this->direction, $this->appliedStatements);
    }

    private static function appliedText(Direction $direction, int $statements): string
    {
        $of = $direction === Direction::DOWN ? ' of the rollback' : '';

        return match ($statements) {
            0 => sprintf('No statement%s before it is applied.', $of),
            1 => sprintf('Statement 1%s is applied, and ClickHouse cannot roll it back.', $of),
            default => sprintf(
                'Statements 1 to %d%s are applied, and ClickHouse cannot roll them back.',
                $statements,
                $of,
            ),
        };
    }

    public static function started(Direction $direction, Version $version, DateTimeImmutable $at): self
    {
        return new self(
            sprintf(
                match ($direction) {
                    Direction::UP
                        => 'Migration "%s" started at %s UTC and has no end. Look at the database, then call $migrator->resolve().',
                    Direction::DOWN
                        => 'The rollback of migration "%s" started at %s UTC and has no end. Look at the database, then call $migrator->resolve().',
                },
                $version,
                gmdate('Y-m-d H:i:s', $at->getTimestamp()),
            ),
            $version,
            $direction,
            0,
            null,
        );
    }
}
