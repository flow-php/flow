<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client\Telemetry;

use Flow\ClickHouse\Client\Telemetry\ClickHouseTelemetryOptions;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function array_replace;
use function Flow\ClickHouse\DSL\clickhouse_telemetry_options;
use function get_object_vars;

final class ClickHouseTelemetryOptionsTest extends TestCase
{
    private const array DEFAULTS = [
        'traceQueries' => true,
        'collectMetrics' => true,
        'logQueries' => false,
        'maxQueryLength' => 1000,
        'includeParameters' => false,
        'maxParameters' => 10,
        'maxParameterLength' => 100,
    ];

    /**
     * @return iterable<string, array{ClickHouseTelemetryOptions, array<string, null|bool|int>}>
     */
    public static function one_changed_option(): iterable
    {
        $options = new ClickHouseTelemetryOptions();

        yield 'no tracing' => [$options->traceQueries(false), ['traceQueries' => false]];
        yield 'no metrics' => [$options->collectMetrics(false), ['collectMetrics' => false]];
        yield 'log' => [$options->logQueries(), ['logQueries' => true]];
        yield 'query length' => [$options->maxQueryLength(500), ['maxQueryLength' => 500]];
        yield 'query length without a limit' => [$options->maxQueryLength(null), ['maxQueryLength' => null]];
        yield 'parameters' => [$options->includeParameters(), ['includeParameters' => true]];
        yield 'number of parameters' => [$options->maxParameters(5), ['maxParameters' => 5]];
        yield 'number of parameters without a limit' => [$options->maxParameters(null), ['maxParameters' => null]];
        yield 'parameter length' => [$options->maxParameterLength(50), ['maxParameterLength' => 50]];
        yield 'parameter length without a limit' => [
            $options->maxParameterLength(null),
            ['maxParameterLength' => null],
        ];
    }

    public function test_default_options(): void
    {
        static::assertSame(self::DEFAULTS, get_object_vars(clickhouse_telemetry_options()));
    }

    public function test_methods_can_be_chained_and_keep_the_original(): void
    {
        $original = clickhouse_telemetry_options();

        static::assertEquals(
            clickhouse_telemetry_options(
                traceQueries: false,
                collectMetrics: false,
                logQueries: true,
                maxQueryLength: 500,
                includeParameters: true,
                maxParameters: 5,
                maxParameterLength: 50,
            ),
            $original
                ->traceQueries(false)
                ->collectMetrics(false)
                ->logQueries()
                ->maxQueryLength(500)
                ->includeParameters()
                ->maxParameters(5)
                ->maxParameterLength(50),
        );
        static::assertSame(self::DEFAULTS, get_object_vars($original));
    }

    /**
     * @param array<string, null|bool|int> $changed
     */
    #[DataProvider('one_changed_option')]
    public function test_one_changed_option(ClickHouseTelemetryOptions $options, array $changed): void
    {
        static::assertSame(array_replace(self::DEFAULTS, $changed), get_object_vars($options));
    }
}
