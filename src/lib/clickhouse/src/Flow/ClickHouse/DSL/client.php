<?php

declare(strict_types=1);

namespace Flow\ClickHouse\DSL;

use Flow\ClickHouse\Client\ClickHouseExtensionTransport;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\ConnectionParameters;
use Flow\ClickHouse\Client\CurlOptions;
use Flow\ClickHouse\Client\CurlTransport;
use Flow\ClickHouse\Client\RowMapper;
use Flow\ClickHouse\Client\RowMapper\ConstructorMapper;
use Flow\ClickHouse\Client\RowMapper\StaticFactoryMapper;
use Flow\ClickHouse\Client\RowMapper\TypeMapper;
use Flow\ClickHouse\Client\Telemetry\ClickHouseTelemetryConfig;
use Flow\ClickHouse\Client\Telemetry\ClickHouseTelemetryOptions;
use Flow\ClickHouse\Client\Transport;
use Flow\ClickHouse\Exception\MappingException;
use Flow\ClickHouse\Schema\Catalog;
use Flow\ClickHouse\Schema\TypesMap;
use Flow\Documentation\Attribute\DocumentationDSL;
use Flow\Documentation\Attribute\Module;
use Flow\Documentation\Attribute\Type as DSLType;
use Flow\Telemetry\Telemetry;
use Flow\Types\Type as FlowType;
use InvalidArgumentException;
use Psr\Clock\ClockInterface;
use SensitiveParameter;

/**
 * Create a ClickHouse client that sends its queries over a transport.
 *
 * @param array<string, mixed> $context own data for row mappers
 * @param null|Catalog $catalog for row mappers, which get it with Context::catalog()
 *
 * @example
 * $client = clickhouse_client(clickhouse_curl_transport(clickhouse_connection_dsn('http://user:password@localhost:8123/analytics')));
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_client(
    Transport $transport,
    TypesMap $typesMap = new TypesMap(),
    array $context = [],
    ?Catalog $catalog = null,
): Client {
    return new Client($transport, $typesMap, $context, $catalog);
}

/**
 * Create connection parameters from a DSN: scheme://user:password@host:port/database?setting=value.
 *
 * http:// and https:// are for clickhouse_curl_transport(), clickhouse:// and clickhouses:// (TLS) for clickhouse_extension_transport().
 * Each query field is a ClickHouse setting that is sent with every query.
 *
 * @throws InvalidArgumentException
 *
 * @example
 * $parameters = clickhouse_connection_dsn('http://user:password@localhost:8123/analytics');
 * $parameters = clickhouse_connection_dsn('https://user:password@example.com/analytics?max_threads=4');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_connection_dsn(#[SensitiveParameter] string $dsn): ConnectionParameters
{
    return ConnectionParameters::fromDsn($dsn);
}

/**
 * Create connection parameters from individual values.
 *
 * @param null|int $port null: the default port of the transport
 * @param array<string, string> $settings ClickHouse settings that are sent with every query
 *
 * @throws InvalidArgumentException
 *
 * @example
 * $parameters = clickhouse_connection_params(database: 'analytics', user: 'user', password: 'password');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_connection_params(
    string $database = 'default',
    string $host = 'localhost',
    ?int $port = null,
    string $user = 'default',
    #[SensitiveParameter]
    ?string $password = null,
    bool $secure = false,
    array $settings = [],
): ConnectionParameters {
    return ConnectionParameters::fromParams(
        database: $database,
        host: $host,
        port: $port,
        user: $user,
        password: $password,
        secure: $secure,
        settings: $settings,
    );
}

/**
 * Create connection parameters of the native protocol from individual values, for clickhouse_extension_transport().
 *
 * @param null|int $port null: 9000, or 9440 with TLS
 * @param array<string, string> $settings ClickHouse settings that are sent with every query
 *
 * @throws InvalidArgumentException
 *
 * @example
 * $parameters = clickhouse_native_connection_params(database: 'analytics', user: 'user', password: 'password');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_native_connection_params(
    string $database = 'default',
    string $host = 'localhost',
    ?int $port = null,
    string $user = 'default',
    #[SensitiveParameter]
    ?string $password = null,
    bool $secure = false,
    array $settings = [],
): ConnectionParameters {
    return ConnectionParameters::fromNativeParams(
        database: $database,
        host: $host,
        port: $port,
        user: $user,
        password: $password,
        secure: $secure,
        settings: $settings,
    );
}

/**
 * Create a row mapper that passes the columns to the constructor of a class.
 *
 * Column names must equal the parameter names. Rename a column with AS in the query.
 *
 * @template T of object
 *
 * @param class-string<T> $class
 *
 * @throws MappingException
 *
 * @return ConstructorMapper<T>
 *
 * @example
 * $mapper = clickhouse_constructor_mapper(User::class);
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_constructor_mapper(string $class): ConstructorMapper
{
    return new ConstructorMapper($class);
}

/**
 * Create the curl options of the ClickHouse HTTP transport.
 *
 * @example
 * $options = clickhouse_curl_options()->withConnectTimeout(1_000)->withCompression();
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_curl_options(): CurlOptions
{
    return new CurlOptions();
}

/**
 * Create the transport over HTTP with ext-curl. It connects with the first query.
 *
 * @example
 * $transport = clickhouse_curl_transport(clickhouse_connection_dsn('http://user:password@localhost:8123/analytics'));
 * $transport = clickhouse_curl_transport($parameters, clickhouse_curl_options()->withTimeout(60_000));
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_curl_transport(
    ConnectionParameters $parameters,
    CurlOptions $options = new CurlOptions(),
): CurlTransport {
    return new CurlTransport($parameters, $options);
}

/**
 * Create the transport over the native protocol with the PHP extension "clickhouse".
 *
 * @throws InvalidArgumentException if the extension is not loaded
 *
 * @example
 * $transport = clickhouse_extension_transport(clickhouse_connection_dsn('clickhouse://user:password@localhost:9000/analytics'));
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_extension_transport(ConnectionParameters $parameters): ClickHouseExtensionTransport
{
    return new ClickHouseExtensionTransport($parameters);
}

/**
 * Create a row mapper that calls a public static method of a class with the row.
 *
 * @template T of object
 *
 * @param class-string<T> $class
 * @param non-empty-string $method
 *
 * @throws MappingException
 *
 * @return StaticFactoryMapper<T>
 *
 * @example
 * $mapper = clickhouse_static_factory_mapper(User::class, 'fromRow');
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_static_factory_mapper(string $class, string $method): StaticFactoryMapper
{
    return new StaticFactoryMapper($class, $method);
}

/**
 * Create the telemetry configuration of a ClickHouse client.
 *
 * @param ClickHouseTelemetryOptions $options default: traces and metrics, no log
 *
 * @example
 * $config = clickhouse_telemetry_config($telemetry, new SystemClock());
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_telemetry_config(
    Telemetry $telemetry,
    ClockInterface $clock,
    ClickHouseTelemetryOptions $options = new ClickHouseTelemetryOptions(),
): ClickHouseTelemetryConfig {
    return new ClickHouseTelemetryConfig($telemetry, $clock, $options);
}

/**
 * Create the telemetry options of a ClickHouse client.
 *
 * @param null|int $maxQueryLength null: no limit
 * @param bool $includeParameters parameter values can be personal data, so they are off by default
 * @param null|int $maxParameters null: no limit
 * @param null|int $maxParameterLength null: no limit
 *
 * @example
 * $options = clickhouse_telemetry_options(logQueries: true);
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_telemetry_options(
    bool $traceQueries = true,
    bool $collectMetrics = true,
    bool $logQueries = false,
    ?int $maxQueryLength = 1000,
    bool $includeParameters = false,
    ?int $maxParameters = 10,
    ?int $maxParameterLength = 100,
): ClickHouseTelemetryOptions {
    return new ClickHouseTelemetryOptions(
        $traceQueries,
        $collectMetrics,
        $logQueries,
        $maxQueryLength,
        $includeParameters,
        $maxParameters,
        $maxParameterLength,
    );
}

/**
 * Create a row mapper that casts the row to a type.
 *
 * @template TType
 * @template TOut
 *
 * @param null|FlowType<TType> $type null: the types of the result columns
 * @param null|RowMapper<TOut> $next gets the cast row
 *
 * @return ($next is null ? TypeMapper<TType, TType> : TypeMapper<TType, TOut>)
 *
 * @example
 * $mapper = clickhouse_type_mapper();
 * $mapper = clickhouse_type_mapper(type_structure(['id' => type_integer()]), clickhouse_constructor_mapper(User::class));
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function clickhouse_type_mapper(?FlowType $type = null, ?RowMapper $next = null): TypeMapper
{
    return new TypeMapper($type, $next);
}

/**
 * Add traces, metrics and logs to a ClickHouse client.
 *
 * @example
 * $client = traceable_clickhouse_client(
 *     clickhouse_client(clickhouse_curl_transport($parameters)),
 *     clickhouse_telemetry_config($telemetry, new SystemClock(), clickhouse_telemetry_options(logQueries: true)),
 * );
 */
#[DocumentationDSL(module: Module::CLICKHOUSE, type: DSLType::HELPER)]
function traceable_clickhouse_client(Client $client, ClickHouseTelemetryConfig $telemetryConfig): Client
{
    return $client->withTelemetry($telemetryConfig);
}
