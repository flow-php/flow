<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Context;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\QuerySummary;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Schema\Column;
use Flow\ClickHouse\Schema\Table;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;

use function array_column;
use function array_filter;
use function array_map;
use function array_values;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function implode;
use function preg_replace;
use function sprintf;
use function str_contains;
use function strlen;
use function strpos;
use function substr;

final readonly class ServerTextsContext
{
    public ScriptedTransport $transport;

    public function __construct()
    {
        $this->transport = new ScriptedTransport(clickhouse_connection_params(database: 'shop', user: 'app'));
    }

    public function client(): Client
    {
        return clickhouse_client($this->transport);
    }

    /**
     * @return list<string> the statements and queries, with X for each random name
     */
    public function sentStatements(): array
    {
        return array_values(array_filter(
            array_map(
                static fn(string $sql): string => (string) preg_replace(
                    '/flow_diff_[0-9a-f]{16}/',
                    'flow_diff_X',
                    $sql,
                ),
                array_column($this->transport->queries, 'sql'),
            ),
            static fn(string $sql): bool => str_contains($sql, 'flow_diff_X'),
        ));
    }

    public function willDrop(): self
    {
        $this->transport->willSummarize(new QuerySummary(null, 0, 0, 0, 0));

        return $this;
    }

    public function willRefuse(int $code, string $message = 'No.'): self
    {
        $this->transport->willRefuse(QueryException::refused(
            500,
            sprintf('Code: %d. DB::Exception: %s', $code, $message),
            'CREATE',
            null,
        ));

        return $this->willDrop();
    }

    public function willWriteFunction(string $expression): self
    {
        $this->transport->willSummarize(new QuerySummary(null, 0, 0, 0, 0));
        $this->transport->willStreamFunction($expression);

        return $this->willDrop();
    }

    /**
     * @param Table $written the table as the server writes it
     */
    public function willWriteTable(Table $written): self
    {
        $sql = $written->toSql();
        $options = $written->options;

        return $this->willWrite(
            [
                'engine' => 'MergeTree',
                'engine_full' => substr($sql, (int) strpos($sql, ' ENGINE = ') + strlen(' ENGINE = ')),
                'create_table_query' => $sql,
                'sorting_key' => implode(', ', $options->orderBy),
                'primary_key' => implode(', ', $options->primaryKey),
            ],
            array_map(static fn(Column $column): array => [
                'table' => '{name}',
                'name' => $column->name,
                'type' => $column->type,
                'position' => '1',
                'default_kind' => $column->defaultKind->value ?? '',
                'default_expression' => $column->defaultExpression ?? '',
                'comment' => $column->comment ?? '',
                'compression_codec' => $column->codec === null ? '' : 'CODEC(' . $column->codec . ')',
            ], $written->columns),
        );
    }

    /**
     * @param string $query the query as the server writes it
     */
    public function willWriteView(string $query): self
    {
        return $this->willWrite([
            'engine' => 'View',
            'engine_full' => '',
            'create_table_query' => 'CREATE VIEW shop.{name} AS ' . $query,
            'sorting_key' => '',
            'primary_key' => '',
            'as_select' => $query,
        ], []);
    }

    /**
     * @param array<string, string> $row with {name} for the random name of the object
     * @param list<array<string, string>> $columns
     */
    public function willWrite(array $row, array $columns): self
    {
        $this->transport->willSummarize(new QuerySummary(null, 0, 0, 0, 0));

        $this->transport->willStreamOfTable([
            $row
                + [
                    'name' => '{name}',
                    'partition_key' => '',
                    'sampling_key' => '',
                    'comment' => '',
                    'as_select' => '',
                    'target_database' => '',
                    'target_table' => '',
                ],
        ]);
        $this->transport->willStreamOfTable($columns);

        foreach ([
            [],
            [],
            [],
            [['name' => 'index_granularity', 'value' => '8192']],
        ] as $rows) {
            $this->transport->willStream([], $rows);
        }

        return $this->willDrop();
    }
}
