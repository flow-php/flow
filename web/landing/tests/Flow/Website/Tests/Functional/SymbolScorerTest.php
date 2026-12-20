<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use function array_slice;

final class SymbolScorerTest extends EndToEndTestCase
{
    private const array SYMBOLS = [
        ['kind' => 'fn', 'name' => 'col', 'namespace' => 'Flow\ETL\DSL'],
        ['kind' => 'fn', 'name' => 'col', 'namespace' => 'Flow\PostgreSql\DSL'],
        ['kind' => 'fn', 'name' => 'column', 'namespace' => 'Flow\PostgreSql\DSL'],
        ['kind' => 'fn', 'name' => 'collect', 'namespace' => 'Flow\ETL\DSL'],
        ['kind' => 'fn', 'name' => 'ref_column', 'namespace' => 'Flow\ETL\DSL'],
        ['kind' => 'fn', 'name' => 'parquet_query', 'namespace' => 'Flow\Parquet\DSL'],
        ['kind' => 'fn', 'name' => 'parquet_column', 'namespace' => 'Flow\Parquet\DSL'],
        ['kind' => 'class', 'name' => 'ParquetLoader', 'namespace' => 'Flow\ETL\Adapter\Parquet\IO\Loader'],
        ['kind' => 'class', 'name' => 'ParquetEngine', 'namespace' => 'Flow\Parquet'],
        ['kind' => 'fn', 'name' => 'get', 'namespace' => 'Flow\ETL\DSL'],
        ['kind' => 'fn', 'name' => 'get_as_array', 'namespace' => 'Flow\ETL\DSL'],
        ['kind' => 'fn', 'name' => 'array_get', 'namespace' => 'Flow\ETL\DSL'],
        ['kind' => 'class', 'name' => 'GetAsArray', 'namespace' => 'Flow\ETL\API\Pipe'],
        ['kind' => 'method', 'name' => 'getAsArray', 'owner' => 'DataFrame', 'namespace' => 'Flow\ETL\API'],
        ['kind' => 'method', 'name' => 'withColumn', 'owner' => 'DataFrame', 'namespace' => 'Flow\ETL\API'],
        [
            'kind' => 'method',
            'name' => 'withAggregationTemporality',
            'owner' => 'ConsoleMetricOptions',
            'namespace' => 'Flow\Telemetry\Provider\Console',
        ],
        ['kind' => 'class', 'name' => 'Loader', 'namespace' => 'Flow\ETL\IO'],
        ['kind' => 'fn', 'name' => 'commit_prepared', 'namespace' => 'Flow\PostgreSql\DSL'],
        ['kind' => 'class', 'name' => 'Read', 'namespace' => 'Flow\ETL\Planning\Logical\Node'],
        ['kind' => 'class', 'name' => 'Read', 'namespace' => 'Flow\ETL\API\Pipe'],
        [
            'kind' => 'method',
            'name' => 'read',
            'owner' => 'HeartbeatStage',
            'namespace' => 'Flow\ETL\Runtime\Heartbeat',
        ],
        ['kind' => 'method', 'name' => 'read', 'owner' => 'Flow', 'namespace' => 'Flow\ETL'],
        ['kind' => 'class', 'name' => 'Filter', 'namespace' => 'Flow\Filesystem\Path'],
        ['kind' => 'class', 'name' => 'Filter', 'namespace' => 'Flow\ETL\API\Transformation'],
        ['kind' => 'method', 'name' => 'filter', 'owner' => 'DataFrame', 'namespace' => 'Flow\ETL\API'],
        ['kind' => 'class', 'name' => 'Loader', 'namespace' => 'Flow\ETL'],
        ['kind' => 'fn', 'name' => 'telemetry', 'namespace' => 'Flow\Telemetry\DSL'],
        ['kind' => 'fn', 'name' => 'telemetry_handler', 'namespace' => 'Flow\Bridge\Monolog\Telemetry\DSL'],
        ['kind' => 'class', 'name' => 'Telemetry', 'namespace' => 'Flow\Telemetry'],
        ['kind' => 'method', 'name' => 'telemetry', 'owner' => 'FlowContext', 'namespace' => 'Flow\ETL\Runtime'],
    ];

    public function test_exact_match_ranks_first(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');

        static::assertSame(
            ['col Flow\ETL\DSL', 'col Flow\PostgreSql\DSL', 'column Flow\PostgreSql\DSL'],
            $this->rankSymbols($browser, 'col', self::SYMBOLS, 3),
        );
    }

    public function test_prefix_beats_boundary_match(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');

        static::assertSame(
            ['column Flow\PostgreSql\DSL', 'DataFrame::withColumn Flow\ETL\API', 'ref_column Flow\ETL\DSL'],
            $this->rankSymbols($browser, 'colu', self::SYMBOLS, 3),
        );
    }

    public function test_snake_case_boundary_matches(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');

        static::assertSame(
            ['DataFrame::withColumn Flow\ETL\API', 'ref_column Flow\ETL\DSL', 'parquet_column Flow\Parquet\DSL'],
            array_slice($this->rankSymbols($browser, 'column', self::SYMBOLS, 4), 1),
        );
    }

    public function test_camel_case_boundary_matches(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');

        static::assertSame(
            ['GetAsArray Flow\ETL\API\Pipe', 'DataFrame::getAsArray Flow\ETL\API', 'get_as_array Flow\ETL\DSL'],
            $this->rankSymbols($browser, 'asArr', self::SYMBOLS, 5),
        );
        static::assertSame(
            ['ConsoleMetricOptions::withAggregationTemporality Flow\Telemetry\Provider\Console'],
            $this->rankSymbols($browser, 'Agg', self::SYMBOLS, 5),
        );
    }

    public function test_backslash_query_matches_namespace(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');

        static::assertSame(
            ['Loader Flow\ETL\IO'],
            $this->rankSymbols($browser, 'flow\etl\io\loader', self::SYMBOLS, 5),
        );
        static::assertSame([], $this->rankSymbols($browser, 'flow\io\parquet', self::SYMBOLS, 5));
    }

    public function test_ties_break_by_shorter_name(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');

        static::assertSame(
            ['parquet_query Flow\Parquet\DSL', 'parquet_column Flow\Parquet\DSL'],
            $this->rankSymbols($browser, 'parq', self::SYMBOLS, 2),
        );
        static::assertSame(
            [
                'telemetry Flow\Telemetry\DSL',
                'Telemetry Flow\Telemetry',
                'FlowContext::telemetry Flow\ETL\Runtime',
                'telemetry_handler Flow\Bridge\Monolog\Telemetry\DSL',
            ],
            $this->rankSymbols($browser, 'telemetry', self::SYMBOLS, 4),
        );
    }

    public function test_phase_zero_expected_targets(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');

        static::assertSame([], $this->rankSymbols($browser, 'to_callable', self::SYMBOLS, 3));
        static::assertSame([], $this->rankSymbols($browser, 'withEntry', self::SYMBOLS, 3));
        static::assertSame(
            [
                'parquet_query Flow\Parquet\DSL',
                'parquet_column Flow\Parquet\DSL',
                'ParquetLoader Flow\ETL\Adapter\Parquet\IO\Loader',
            ],
            $this->rankSymbols($browser, 'parq', self::SYMBOLS, 3),
        );
        static::assertSame(
            ['Loader Flow\ETL\IO'],
            array_slice($this->rankSymbols($browser, 'flow\etl\loader', self::SYMBOLS, 3), 1),
        );
        static::assertSame(
            ['DataFrame::withColumn Flow\ETL\API'],
            $this->rankSymbols($browser, 'withCol', self::SYMBOLS, 3),
        );
    }

    public function test_multi_word_query_matches_snake_case_words(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');

        static::assertSame(
            [
                'GetAsArray Flow\ETL\API\Pipe',
                'DataFrame::getAsArray Flow\ETL\API',
                'get_as_array Flow\ETL\DSL',
                'array_get Flow\ETL\DSL',
            ],
            $this->rankSymbols($browser, 'get column as array', self::SYMBOLS, 5),
        );
    }

    public function test_backslash_query_matches_moved_namespace(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');

        static::assertSame(
            ['Loader Flow\ETL', 'Loader Flow\ETL\IO'],
            $this->rankSymbols($browser, 'flow\etl\loader', self::SYMBOLS, 3),
        );
    }

    public function test_public_contracts_rank_first_on_equal_match(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');

        static::assertSame(
            [
                'Read Flow\\ETL\\API\\Pipe',
                'Flow::read Flow\\ETL',
                'Read Flow\\ETL\\Planning\\Logical\\Node',
                'HeartbeatStage::read Flow\\ETL\\Runtime\\Heartbeat',
            ],
            $this->rankSymbols($browser, 'read', self::SYMBOLS, 4),
        );
        static::assertSame(
            [
                'Filter Flow\\ETL\\API\\Transformation',
                'DataFrame::filter Flow\\ETL\\API',
                'Filter Flow\\Filesystem\\Path',
            ],
            $this->rankSymbols($browser, 'filter', self::SYMBOLS, 3),
        );
    }

    public function test_short_query_has_no_subsequence_matches(): void
    {
        $browser = $this->playwrightBrowser()->visit('/');

        static::assertNotContains('commit_prepared Flow\\PostgreSql\\DSL', $this->rankSymbols(
            $browser,
            'read',
            self::SYMBOLS,
            20,
        ));
        static::assertContains('get_as_array Flow\\ETL\\DSL', $this->rankSymbols($browser, 'asArr', self::SYMBOLS, 20));
    }
}
