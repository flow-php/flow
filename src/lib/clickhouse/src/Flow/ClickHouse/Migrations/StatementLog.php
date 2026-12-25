<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Migrations;

use Flow\ClickHouse\Sql\Identifier;
use InvalidArgumentException;

use function array_map;
use function implode;
use function sprintf;

final class StatementLog
{
    /** @var list<string> */
    private array $statements = [];

    public function add(string $statement): void
    {
        $this->statements[] = $statement;
    }

    /**
     * @param list<string> $columns
     *
     * @throws InvalidArgumentException
     */
    public function addInsert(string $table, array $columns): void
    {
        $this->add(sprintf(
            'INSERT INTO %s (%s) FORMAT JSONCompactEachRow',
            Identifier::table($table),
            implode(', ', array_map(static fn(string $column): string => Identifier::column(
                $column,
                $table,
            ), $columns)),
        ));
    }

    /**
     * @return list<string>
     */
    public function statements(): array
    {
        return $this->statements;
    }
}
