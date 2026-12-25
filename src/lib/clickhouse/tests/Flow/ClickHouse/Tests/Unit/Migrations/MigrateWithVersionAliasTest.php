<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Migrations;

use Flow\ClickHouse\Migrations\ExecutionResult;
use Flow\ClickHouse\Tests\Context\MigratorContext;
use Flow\ClickHouse\Tests\Mother\AvailableMigrationMother;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_map;

final class MigrateWithVersionAliasTest extends TestCase
{
    /**
     * @param list<string> $executed
     * @param list<string> $expected
     */
    #[TestWith([[], 'first', ['up 1']])]
    #[TestWith([['1', '2', '3'], 'first', ['down 3', 'down 2']])]
    #[TestWith([[], 'latest', ['up 1', 'up 2', 'up 3']])]
    #[TestWith([['1'], 'latest', ['up 2', 'up 3']])]
    #[TestWith([['1', '2', '3'], 'latest', []])]
    #[TestWith([[], 'next', ['up 1']])]
    #[TestWith([['1'], 'next', ['up 2']])]
    #[TestWith([['1'], 'prev', ['down 1']])]
    #[TestWith([['1', '2', '3'], 'prev', ['down 3']])]
    public function test_migrate(array $executed, string $alias, array $expected): void
    {
        $context = new MigratorContext();
        $context->executed(...$executed);
        $migrations = array_map(AvailableMigrationMother::withStatements(...), ['1', '2', '3']);

        static::assertSame($expected, array_map(
            static fn(ExecutionResult $result): string => $result->direction->value . ' ' . (string) $result->version,
            $context->migrator($migrations)->migrate($context->resolver($migrations)->resolve($alias)),
        ));
    }

    public function test_prev_then_next_is_a_round_trip(): void
    {
        $context = new MigratorContext();
        $context->executed('1', '2');
        $migrations = array_map(AvailableMigrationMother::withStatements(...), ['1', '2', '3']);
        $migrator = $context->migrator($migrations);
        $resolver = $context->resolver($migrations);

        $migrator->migrate($resolver->resolve('prev'));
        $migrator->migrate($resolver->resolve('next'));

        static::assertSame(
            ['executed 1', 'executed 2', 'started 2', 'reverted 2', 'started 2', 'executed 2'],
            $context->states(),
        );
    }
}
