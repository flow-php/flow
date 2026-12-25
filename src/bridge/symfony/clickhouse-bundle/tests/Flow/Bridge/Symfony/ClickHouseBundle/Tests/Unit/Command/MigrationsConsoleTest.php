<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\Command;

use DateTimeImmutable;
use Flow\Bridge\Symfony\ClickHouseBundle\Command\MigrationsConsole;
use Flow\ClickHouse\Exception\UnresolvedMigrationException;
use Flow\ClickHouse\Migrations\Direction;
use Flow\ClickHouse\Migrations\MigrationState;
use Flow\ClickHouse\Migrations\MigrationStatus;
use Flow\ClickHouse\Migrations\MigrationStatusList;
use Flow\ClickHouse\Migrations\Version;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Output\BufferedOutput;
use Symfony\Component\Console\Style\SymfonyStyle;

final class MigrationsConsoleTest extends TestCase
{
    #[TestWith([MigrationState::EXECUTED, '<fg=green>EXECUTED</>'])]
    #[TestWith([MigrationState::PENDING, '<fg=yellow>PENDING</>'])]
    #[TestWith([MigrationState::FAILED, '<fg=red>FAILED</>'])]
    #[TestWith([MigrationState::UNAVAILABLE, '<fg=red>UNAVAILABLE</>'])]
    public function test_label_of_each_state(MigrationState $state, string $label): void
    {
        static::assertSame(
            $label,
            new MigrationsConsole(new SymfonyStyle(new ArrayInput([]), new BufferedOutput()))->label($state),
        );
    }

    public function test_unresolved_failure_names_the_statement_and_the_two_resolve_commands(): void
    {
        $output = new BufferedOutput();

        new MigrationsConsole(
            new SymfonyStyle(new ArrayInput([]), $output),
        )->unresolved(UnresolvedMigrationException::failed(
            Direction::UP,
            Version::fromString('20270101000001'),
            1,
            'Code: 50',
        ));
        $display = $output->fetch();

        static::assertStringContainsString(
            '[ERROR] Migration "20270101000001" failed at statement 2: Code: 50',
            $display,
        );
        static::assertStringContainsString('Statement 1 is applied, and ClickHouse cannot roll it back.', $display);
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000001 --pending    (run it again)',
            $display,
        );
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000001 --executed   (go on)',
            $display,
        );
        static::assertStringNotContainsString('$migrator', $display);
    }

    #[TestWith([0, 'No statement before it is applied.'])]
    #[TestWith([3, 'Statements 1 to 3 are applied, and ClickHouse cannot roll them back.'])]
    public function test_unresolved_failure_says_what_is_applied(int $applied, string $sentence): void
    {
        $output = new BufferedOutput();

        new MigrationsConsole(
            new SymfonyStyle(new ArrayInput([]), $output),
        )->unresolved(UnresolvedMigrationException::failed(
            Direction::UP,
            Version::fromString('20270101000001'),
            $applied,
            'Code: 50',
        ));

        static::assertStringContainsString($sentence, $output->fetch());
    }

    public function test_unresolved_rollback_names_the_rollback_and_its_two_resolve_commands(): void
    {
        $output = new BufferedOutput();

        new MigrationsConsole(
            new SymfonyStyle(new ArrayInput([]), $output),
        )->unresolved(UnresolvedMigrationException::failed(
            Direction::DOWN,
            Version::fromString('20270101000001'),
            1,
            'Code: 50',
        ));
        $display = $output->fetch();

        static::assertStringContainsString(
            '[ERROR] The rollback of migration "20270101000001" failed at statement 2:',
            $display,
        );
        static::assertStringContainsString('Statement 1 of the rollback is applied', $display);
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000001 --executed   (run the rollback again)',
            $display,
        );
        static::assertStringContainsString(
            'bin/console flow:clickhouse:migrations:resolve 20270101000001 --pending    (the migration is rolled back)',
            $display,
        );
        static::assertStringNotContainsString('(go on)', $display);
    }

    public function test_failed_rollback_of_a_status_list_prints_the_commands_of_a_rollback(): void
    {
        $output = new BufferedOutput();

        new MigrationsConsole(new SymfonyStyle(new ArrayInput([]), $output))->failed(new MigrationStatusList(
            new MigrationStatus(
                Version::fromString('2'),
                'second',
                MigrationState::FAILED,
                null,
                null,
                'Code: 50',
                Direction::DOWN,
            ),
        ));
        $display = $output->fetch();

        static::assertStringContainsString('[ERROR] The rollback of migration "2" failed: Code: 50', $display);
        static::assertStringContainsString(
            'flow:clickhouse:migrations:resolve 2 --executed   (run the rollback again)',
            $display,
        );
        static::assertStringNotContainsString('(run it again)', $display);
    }

    public function test_unresolved_start_has_no_error_text(): void
    {
        $output = new BufferedOutput();

        new MigrationsConsole(
            new SymfonyStyle(new ArrayInput([]), $output),
        )->unresolved(UnresolvedMigrationException::started(
            Direction::UP,
            Version::fromString('20270101000002'),
            new DateTimeImmutable(),
        ));
        $display = $output->fetch();

        static::assertStringContainsString('[ERROR] Migration "20270101000002" started and has no end.', $display);
        static::assertStringContainsString('flow:clickhouse:migrations:resolve 20270101000002 --pending', $display);
        static::assertStringNotContainsString('$migrator', $display);
    }

    public function test_unresolved_start_of_a_rollback_names_the_rollback_and_its_two_commands(): void
    {
        $output = new BufferedOutput();

        new MigrationsConsole(
            new SymfonyStyle(new ArrayInput([]), $output),
        )->unresolved(UnresolvedMigrationException::started(
            Direction::DOWN,
            Version::fromString('20270101000002'),
            new DateTimeImmutable(),
        ));
        $display = $output->fetch();

        static::assertStringContainsString(
            '[ERROR] The rollback of migration "20270101000002" started and has no end.',
            $display,
        );
        static::assertStringContainsString(
            'flow:clickhouse:migrations:resolve 20270101000002 --executed   (run the rollback again)',
            $display,
        );
        static::assertStringContainsString(
            'flow:clickhouse:migrations:resolve 20270101000002 --pending    (the migration is rolled back)',
            $display,
        );
    }

    public function test_failed_names_a_started_rollback_and_its_two_commands(): void
    {
        $output = new BufferedOutput();

        new MigrationsConsole(new SymfonyStyle(new ArrayInput([]), $output))->failed(new MigrationStatusList(
            new MigrationStatus(
                Version::fromString('3'),
                'third',
                MigrationState::FAILED,
                null,
                null,
                null,
                Direction::DOWN,
            ),
        ));
        $display = $output->fetch();

        static::assertStringContainsString('[ERROR] The rollback of migration "3" started and has no end.', $display);
        static::assertStringContainsString(
            'flow:clickhouse:migrations:resolve 3 --executed   (run the rollback again)',
            $display,
        );
        static::assertStringContainsString(
            'flow:clickhouse:migrations:resolve 3 --pending    (the migration is rolled back)',
            $display,
        );
    }

    public function test_failed_with_an_empty_error_text_is_a_failure_and_not_a_start(): void
    {
        $output = new BufferedOutput();

        new MigrationsConsole(new SymfonyStyle(new ArrayInput([]), $output))->failed(new MigrationStatusList(
            new MigrationStatus(Version::fromString('2'), 'second', MigrationState::FAILED, null, null, ''),
        ));
        $display = $output->fetch();

        static::assertStringContainsString('[ERROR] Migration "2" failed:', $display);
        static::assertStringNotContainsString('started and has no end', $display);
    }

    public function test_failed_prints_each_failed_version_with_its_error_and_its_commands(): void
    {
        $output = new BufferedOutput();

        new MigrationsConsole(new SymfonyStyle(new ArrayInput([]), $output))->failed(
            new MigrationStatusList(
                new MigrationStatus(Version::fromString('1'), 'first', MigrationState::EXECUTED, null, null, null),
                new MigrationStatus(Version::fromString('2'), 'second', MigrationState::FAILED, null, null, 'Code: 50'),
                new MigrationStatus(Version::fromString('3'), 'third', MigrationState::FAILED, null, null, null),
            ),
        );
        $display = $output->fetch();

        static::assertStringNotContainsString('Migration "1"', $display);
        static::assertStringContainsString('[ERROR] Migration "2" failed: Code: 50', $display);
        static::assertStringContainsString('flow:clickhouse:migrations:resolve 2 --executed', $display);
        static::assertStringContainsString('[ERROR] Migration "3" started and has no end.', $display);
        static::assertStringContainsString('flow:clickhouse:migrations:resolve 3 --pending', $display);
    }
}
