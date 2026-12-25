<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Exception;

use DateTimeImmutable;
use Flow\ClickHouse\Exception\UnresolvedMigrationException;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\Version;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class UnresolvedMigrationExceptionTest extends TestCase
{
    public function test_failed_migration_exposes_its_version_its_applied_statements_and_its_error(): void
    {
        $exception = UnresolvedMigrationException::failed(
            Direction::UP,
            Version::fromString('20270101000001'),
            2,
            'Code: 50',
        );

        static::assertSame('20270101000001', (string) $exception->version);
        static::assertSame(2, $exception->appliedStatements);
        static::assertSame('Code: 50', $exception->error);
        static::assertSame(
            "Migration \"20270101000001\" failed at statement 3: Code: 50\nStatements 1 to 2 are applied, and ClickHouse cannot roll them back.\nRepair the database, then call \$migrator->resolve() with PENDING to run it again, or with EXECUTED to go on.",
            $exception->getMessage(),
        );
    }

    #[TestWith([0, 'No statement before it is applied.'])]
    #[TestWith([1, 'Statement 1 is applied, and ClickHouse cannot roll it back.'])]
    #[TestWith([3, 'Statements 1 to 3 are applied, and ClickHouse cannot roll them back.'])]
    public function test_applied_statements_text_is_part_of_the_message(int $applied, string $text): void
    {
        $exception = UnresolvedMigrationException::failed(
            Direction::UP,
            Version::fromString('1'),
            $applied,
            'Code: 50',
        );

        static::assertSame($text, $exception->appliedStatementsText());
        static::assertStringContainsString("Code: 50\n" . $text . "\nRepair", $exception->getMessage());
    }

    public function test_started_migration_has_no_error_and_no_applied_statement(): void
    {
        $exception = UnresolvedMigrationException::started(
            Direction::UP,
            Version::fromString('20270101000002'),
            new DateTimeImmutable('2027-01-01 10:00:00 UTC'),
        );

        static::assertSame('20270101000002', (string) $exception->version);
        static::assertSame(0, $exception->appliedStatements);
        static::assertNull($exception->error);
        static::assertSame(
            'Migration "20270101000002" started at 2027-01-01 10:00:00 UTC and has no end. Look at the database, then call $migrator->resolve().',
            $exception->getMessage(),
        );
    }

    public function test_failed_rollback_names_the_rollback_and_its_way_out(): void
    {
        $exception = UnresolvedMigrationException::failed(Direction::DOWN, Version::fromString('7'), 1, 'Code: 60');

        static::assertSame(Direction::DOWN, $exception->direction);
        static::assertSame(
            'Statement 1 of the rollback is applied, and ClickHouse cannot roll it back.',
            $exception->appliedStatementsText(),
        );
        static::assertSame(
            "The rollback of migration \"7\" failed at statement 2: Code: 60\nStatement 1 of the rollback is applied, and ClickHouse cannot roll it back.\nRepair the database, then call \$migrator->resolve() with EXECUTED to run the rollback again, or with PENDING if the migration is fully rolled back.",
            $exception->getMessage(),
        );
    }

    #[TestWith([0, 'No statement of the rollback before it is applied.'])]
    #[TestWith([3, 'Statements 1 to 3 of the rollback are applied, and ClickHouse cannot roll them back.'])]
    public function test_applied_statements_text_of_a_rollback(int $applied, string $text): void
    {
        static::assertSame(
            $text,
            UnresolvedMigrationException::failed(
                Direction::DOWN,
                Version::fromString('1'),
                $applied,
                'Code: 50',
            )->appliedStatementsText(),
        );
    }

    public function test_started_rollback_names_the_rollback(): void
    {
        $exception = UnresolvedMigrationException::started(
            Direction::DOWN,
            Version::fromString('7'),
            new DateTimeImmutable('2027-01-01 10:00:00 UTC'),
        );

        static::assertSame(Direction::DOWN, $exception->direction);
        static::assertSame(
            'The rollback of migration "7" started at 2027-01-01 10:00:00 UTC and has no end. Look at the database, then call $migrator->resolve().',
            $exception->getMessage(),
        );
    }
}
