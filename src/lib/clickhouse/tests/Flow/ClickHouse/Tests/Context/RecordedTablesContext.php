<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Context;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Tests\Double\ScriptedTransport;
use RuntimeException;

use function array_combine;
use function array_keys;
use function array_map;
use function array_shift;
use function file;
use function Flow\ClickHouse\DSL\clickhouse_client;
use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function json_decode;
use function sprintf;
use function str_starts_with;
use function strtr;
use function strval;

use const JSON_THROW_ON_ERROR;

final class RecordedTablesContext
{
    public readonly ScriptedTransport $transport;

    public function __construct()
    {
        $this->transport = new ScriptedTransport(clickhouse_connection_params(database: 'catalog'));
    }

    /**
     * @param list<string> $tables
     * @param list<array{name: string, create_query: string}> $functions
     */
    public function catalogClient(array $tables, array $functions = []): Client
    {
        $this->transport->willStream([], [['name' => 'catalog'], ['name' => 'default'], ['name' => 'system']]);
        $client = $this->client($tables);
        $this->transport->willStream([], $functions);

        return $client;
    }

    /**
     * @param list<string> $tables
     * @param array<string, string> $replace parts of the texts of system.tables
     */
    public function client(array $tables, array $replace = []): Client
    {
        $sources = [[], [], [], [], []];
        $descriptions = [];

        foreach ($tables as $table) {
            $answers = $this->answers($table);

            foreach ($sources as $index => $rows) {
                $sources[$index] = [...$rows, ...(array_shift($answers) ?? [])];
            }

            $descriptions = [...$descriptions, ...$answers];
        }

        foreach ($sources[0] as $index => $row) {
            $sources[0][$index] += ['as_select' => '', 'target_database' => '', 'target_table' => ''];

            foreach (['create_table_query', 'engine_full'] as $field) {
                $sources[0][$index][$field] = strtr(type_string()->assert($row[$field]), $replace);
            }
        }

        foreach ([
            ...$sources,
            [['name' => 'index_granularity', 'value' => '8192']],
            ...$descriptions,
        ] as $rows) {
            $this->transport->willStream([], array_map(static fn(array $row): array => array_combine(
                array_map(strval(...), array_keys($row)),
                $row,
            ), $rows));
        }

        return clickhouse_client($this->transport);
    }

    /**
     * @return list<list<array<array-key, mixed>>>
     */
    private function answers(string $table): array
    {
        foreach (file(__DIR__ . '/../Fixtures/recorded_tables.jsonl') ?: [] as $line) {
            if (str_starts_with($line, sprintf('{"name":"%s"', $table))) {
                return type_structure([
                    'name' => type_string(),
                    'answers' => type_list(type_list(type_map(type_string(), type_mixed()))),
                ])->assert(json_decode($line, true, flags: JSON_THROW_ON_ERROR))['answers'];
            }
        }

        throw new RuntimeException(sprintf('No recorded answers for the table "%s".', $table));
    }
}
