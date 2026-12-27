<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use Closure;
use CurlHandle;
use DateTimeInterface;
use DateTimeZone;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Sql\Identifier;
use Flow\ClickHouse\Sql\InputColumn;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use Flow\ClickHouse\Sql\StringLiteral;
use Flow\Types\Type\RoundTripPrecision;
use Generator;
use InvalidArgumentException;
use JsonException;
use LengthException;
use OutOfRangeException;
use RuntimeException;
use stdClass;

use function array_column;
use function array_combine;
use function array_diff_key;
use function array_first;
use function array_is_list;
use function array_key_exists;
use function array_keys;
use function array_map;
use function array_unique;
use function count;
use function curl_getinfo;
use function curl_init;
use function curl_multi_add_handle;
use function curl_multi_close;
use function curl_multi_exec;
use function curl_multi_info_read;
use function curl_multi_init;
use function curl_multi_remove_handle;
use function curl_multi_select;
use function curl_multi_strerror;
use function curl_setopt_array;
use function explode;
use function http_build_query;
use function implode;
use function in_array;
use function is_array;
use function is_int;
use function is_numeric;
use function iterator_count;
use function json_decode;
use function json_encode;
use function max;
use function min;
use function rawurlencode;
use function sprintf;
use function str_contains;
use function str_starts_with;
use function strlen;
use function strtolower;
use function substr;
use function trim;
use function usleep;

use const CURLINFO_APPCONNECT_TIME_T;
use const CURLINFO_CONNECT_TIME_T;
use const CURLINFO_RESPONSE_CODE;
use const CURLM_OK;
use const CURLOPT_HEADERFUNCTION;
use const CURLOPT_POSTFIELDS;
use const CURLOPT_READFUNCTION;
use const CURLOPT_SUPPRESS_CONNECT_HEADERS;
use const CURLOPT_TIMEOUT_MS;
use const CURLOPT_WRITEFUNCTION;
use const JSON_ERROR_UTF8;
use const JSON_PRESERVE_ZERO_FRACTION;
use const JSON_THROW_ON_ERROR;
use const JSON_UNESCAPED_SLASHES;
use const JSON_UNESCAPED_UNICODE;
use const PHP_QUERY_RFC3986;

/**
 * @import-type Parameter from Transport
 */
final readonly class CurlTransport implements Transport
{
    private const int CHECK_LIMIT_MS = 5_000;

    private const int FIRST_READ = 65_536;

    private const string FORMAT = 'JSONCompactEachRowWithNamesAndTypes';

    private const int HEADER_LINES = 2;

    private const array INSERT_SETTINGS = [
        'date_time_input_format' => 'best_effort',
        'date_time_overflow_behavior' => 'throw',
        'input_format_json_defaults_for_missing_elements_in_named_tuple' => '0',
        'input_format_json_ignore_unknown_keys_in_named_tuple' => '0',
        'input_format_null_as_default' => '0',
        'insert_null_as_default' => '0',
    ];

    public const int PARAMETER_LIMIT = 131_072;

    /** @var array<string, string> */
    private const array READ_SETTINGS = self::VALUE_SETTINGS
        + [
            'cancel_http_readonly_queries_on_client_close' => '1',
            'default_format' => self::FORMAT,
            'readonly' => '2',
        ];

    public const array VALUE_SETTINGS = [
        'date_time_output_format' => 'iso',
        'output_format_json_quote_64bit_integers' => '1',
        'output_format_json_quote_decimals' => '1',
        'output_format_json_quote_denormals' => '1',
    ];

    public const int URL_LIMIT = 1_048_576;

    /**
     * @throws InvalidArgumentException
     */
    public function __construct(
        private ConnectionParameters $parameters,
        private CurlOptions $options,
    ) {
        if (!in_array($parameters->scheme(), ['http', 'https'], true)) {
            throw new InvalidArgumentException(sprintf(
                'The connection has the scheme %s://, which is the native protocol. The curl transport speaks HTTP. Use clickhouse_extension_transport() for it, or write the DSN with http:// or https:// and the HTTP port.',
                $parameters->scheme(),
            ));
        }
    }

    public function describe(string $sql, array $parameters = []): array
    {
        return $this->columns(
            'DESCRIBE ' . new OuterLevelSplitter()->asSubquery($sql) . ' SETTINGS print_pretty_type_names = 0',
            $parameters,
        );
    }

    public function execute(string $sql, array $parameters = []): QuerySummary
    {
        $headers = [];

        iterator_count($this->lines($sql, $parameters, [], 0, $headers));

        return $this->summary($headers);
    }

    public function insert(string $table, array $columns, iterable $rows): QuerySummary
    {
        $tableName = Identifier::table($table);
        $identifiers = [];

        foreach ($columns as $column) {
            $identifiers[] = Identifier::column($column, $table);
        }

        if ($rows === []) {
            return new QuerySummary(null, 0, 0, 0, 0);
        }

        $types = array_column(
            $this->columns("DESCRIBE TABLE {$tableName} SETTINGS print_pretty_type_names = 0", []),
            'type',
            'name',
        );
        $declarations = [];
        $expressions = [];
        $jsonConversions = [];
        $utc = new DateTimeZone('UTC');

        foreach ($columns as $position => $column) {
            if (!array_key_exists($column, $types)) {
                throw Identifier::unknownColumn($table, $column, array_keys($types));
            }

            $inputColumn = new InputColumn($column, $identifiers[$position], $types[$column]);
            $declarations[] = $inputColumn->declaration;
            $expressions[] = $inputColumn->expression;

            $jsonConversion = self::jsonConversion($types[$column], $utc);

            if ($jsonConversion !== null) {
                $jsonConversions[$position] = $jsonConversion;
            }
        }

        $requestIsOpen = false;
        $body = $this->body(
            $table,
            $columns,
            $types,
            $jsonConversions === []
                ? $rows
                : $this->converted($rows, $table, $columns, $jsonConversions, $requestIsOpen),
            $requestIsOpen,
        );

        if (!$body->valid()) {
            return new QuerySummary(null, 0, 0, 0, 0);
        }

        $sql = sprintf(
            'INSERT INTO %s (%s) SELECT %s FROM input(%s) FORMAT JSONCompactEachRow',
            $tableName,
            implode(', ', $identifiers),
            implode(', ', $expressions),
            StringLiteral::of(implode(', ', $declarations)),
        );
        $settings = self::INSERT_SETTINGS + ['query' => $sql];
        $bytes = strlen($this->urlQuery($sql, [], $settings));

        if ($bytes > self::URL_LIMIT) {
            throw QueryException::statementTooLarge($table, count($columns), $bytes, self::URL_LIMIT);
        }

        $headers = [];

        iterator_count($this->lines($sql, [], $settings, 0, $headers, $this->bodyReader($body, $requestIsOpen)));

        return $this->summary($headers);
    }

    public function isConnected(): bool
    {
        $connectTimeoutMs = $this->options->connectTimeoutMs();
        $limitMs = $connectTimeoutMs === 0 ? self::CHECK_LIMIT_MS : $connectTimeoutMs;
        $headers = [];

        try {
            iterator_count($this->lines(
                'SELECT 1',
                [],
                [],
                0,
                $headers,
                null,
                $this->options->timeoutMs() === 0 ? $limitMs : min($limitMs, $this->options->timeoutMs()),
            ));
        } catch (QueryException $exception) {
            return $exception->getCode() === 0 ? false : throw $exception;
        }

        return true;
    }

    public function parameters(): ConnectionParameters
    {
        return $this->parameters;
    }

    // the types come with the rows, so the given columns are not read
    public function stream(string $sql, array $parameters = [], array $columns = []): Result
    {
        $headers = [];
        $lines = $this->lines($sql, $parameters, self::READ_SETTINGS, self::HEADER_LINES, $headers);

        // the headers arrive with the first line
        $hasColumns = $lines->valid();
        $queryId = $headers['x-clickhouse-query-id'] ?? null;

        if (!$hasColumns) {
            return new Result([], $this->rows($lines, [], new ResultCaster([]), $sql, $queryId), $queryId);
        }

        try {
            /** @var array<array-key, string>|scalar|null $names */
            $names = json_decode($lines->current(), true, 512, JSON_THROW_ON_ERROR);
            $lines->next();
            /** @var array<array-key, string>|scalar|null $types */
            $types = json_decode((string) $lines->current(), true, 512, JSON_THROW_ON_ERROR);

            if (
                !is_array($names)
                || !is_array($types)
                || !array_is_list($names)
                || !array_is_list($types)
                || count($names) !== count($types)
            ) {
                throw new JsonException('The names and the types are not two lists of the same length');
            }
        } catch (JsonException $exception) {
            throw $lines->key() === 0 && $exception->getCode() === JSON_ERROR_UTF8
                ? QueryException::columnNameIsNotUtf8($sql, $queryId, $exception)
                : QueryException::headerIsNotJson($this->url(), $sql, $queryId, $exception);
        }

        $columns = [];

        foreach ($names as $position => $name) {
            $columns[] = ['name' => $name, 'type' => $types[$position]];
        }

        $duplicate = array_first(array_diff_key($names, array_unique($names)));

        if ($duplicate !== null) {
            throw QueryException::duplicateColumn($duplicate, $sql, $queryId);
        }

        return new Result($columns, $this->rows($lines, $names, new ResultCaster($columns), $sql, $queryId), $queryId);
    }

    /**
     * @return null|Closure(mixed): mixed null for a type that JSON writes as the server reads it
     */
    private static function jsonConversion(string $type, DateTimeZone $utc): ?Closure
    {
        $type = InputColumn::underlying($type);
        $splitter = new OuterLevelSplitter();
        $parts = $splitter->nameAndArguments($type);
        $arguments = $parts['arguments'] ?? '';
        $format = InputColumn::dateFormat($type);

        if ($format !== null) {
            return static function (mixed $value) use ($format, $utc): mixed {
                if (!$value instanceof DateTimeInterface) {
                    return $value;
                }

                $text = InputColumn::dateText($value, $format, $utc);

                return (int) $text < 1 || (int) $text > 9999
                    ? throw new OutOfRangeException(explode('T', $text, 2)[0])
                    : $text;
            };
        }

        $name = $parts['name'] ?? '';

        if ($name === 'Nullable' || $name === 'LowCardinality') {
            return self::jsonConversion($arguments, $utc);
        }

        if ($name === 'Array') {
            $conversion = self::jsonConversion($arguments, $utc);

            return $conversion === null
                ? null
                : static fn(mixed $values): mixed => match (true) {
                    is_array($values) => array_map($conversion, $values),
                    $values instanceof stdClass => (object) array_map($conversion, (array) $values),
                    default => $values,
                };
        }

        if ($name === 'Map') {
            $conversion = self::jsonConversion($splitter->atCommas($arguments)[1] ?? '', $utc);

            return static function (mixed $values) use ($conversion): mixed {
                if ($values instanceof stdClass) {
                    return $conversion === null ? $values : (object) array_map($conversion, (array) $values);
                }

                if (!is_array($values)) {
                    return $values;
                }

                $pairs = $conversion === null ? $values : array_map($conversion, $values);

                // the server reads a map from a JSON object, and a PHP list is a JSON array
                return array_is_list($pairs) ? (object) $pairs : $pairs;
            };
        }

        if ($name !== 'Tuple') {
            return null;
        }

        $conversions = [];
        $names = [];

        foreach ($splitter->atCommas($arguments) as $position => $element) {
            $field = $splitter->tupleElement($element);
            $conversion = self::jsonConversion($field['type'], $utc);

            if ($field['name'] !== null) {
                $names[] = $field['name'];
            }

            if ($conversion !== null) {
                $conversions[$field['name'] ?? $position] = $conversion;
                $conversions[$position] = $conversion;
            }
        }

        if ($conversions === [] && $names === []) {
            return null;
        }

        return static function (mixed $values) use ($conversions, $names, $type): mixed {
            if (!is_array($values) && !$values instanceof stdClass) {
                return $values;
            }

            $elements = (array) $values;

            foreach ($conversions as $key => $conversion) {
                if (array_key_exists($key, $elements)) {
                    $elements[$key] = $conversion($elements[$key]);
                }
            }

            if ($values instanceof stdClass) {
                return (object) $elements;
            }

            // the server reads a named tuple from a JSON object, and a PHP list is a JSON array
            if ($names === [] || !array_is_list($elements)) {
                return $elements;
            }

            return count($elements) === count($names)
                ? array_combine($names, $elements)
                : throw new LengthException(
                    sprintf('its type %s has %d elements', $type, count($names)),
                    count($elements),
                );
        };
    }

    /**
     * @param list<string> $columns
     * @param array<string, string> $types by the name of the column
     * @param iterable<list<mixed>> $rows
     *
     * @throws InvalidArgumentException
     *
     * @return Generator<int, string> one line for each row
     */
    private function body(string $table, array $columns, array $types, iterable $rows, bool &$requestIsOpen): Generator
    {
        $number = 0;
        $precision = new RoundTripPrecision();

        foreach ($rows as $row) {
            $number++;
            $precision->force();

            try {
                $line =
                    json_encode(
                        $row,
                        JSON_THROW_ON_ERROR
                        | JSON_PRESERVE_ZERO_FRACTION
                        | JSON_UNESCAPED_SLASHES
                        | JSON_UNESCAPED_UNICODE,
                    ) . "\n";
            } catch (JsonException $exception) {
                throw $this->refusedRow(
                    sprintf(
                        'Row %d for ClickHouse table "%s" cannot be written as JSON: %s.',
                        $number,
                        $table,
                        $exception->getMessage(),
                    ),
                    $requestIsOpen,
                    $exception,
                );
            } finally {
                $precision->restore();
            }

            // the end of the key "timezone_type" of a date object: PHP searches by the first byte, and "z" is rare
            if (str_contains($line, 'zone_type":')) {
                $misplacedDate = InputColumn::misplacedDate($table, $columns, $types, [$row], $number);

                if ($misplacedDate !== null) {
                    throw $this->refusedRow($misplacedDate->getMessage(), $requestIsOpen);
                }
            }

            yield $line;
        }
    }

    /**
     * @param Generator<int, string> $body
     *
     * @throws InvalidArgumentException
     *
     * @return Closure(CurlHandle, mixed, int): string
     */
    private function bodyReader(Generator $body, bool &$requestIsOpen): Closure
    {
        $buffer = '';
        $offset = 0;
        $fill = static function (int $length) use ($body, &$buffer, &$offset): void {
            if ((strlen($buffer) - $offset) >= $length) {
                return;
            }

            $buffer = substr($buffer, $offset);
            $offset = 0;

            for (; strlen($buffer) < $length && $body->valid(); $body->next()) {
                $buffer .= $body->current();
            }
        };

        // a refused row in the first buffer stops the insert before the request
        $fill(self::FIRST_READ);
        $requestIsOpen = true;

        return static function (CurlHandle $_, mixed $_stream, int $length) use ($fill, &$buffer, &$offset): string {
            $fill($length);
            $chunk = substr($buffer, $offset, $length);
            $offset += strlen($chunk);

            return $chunk;
        };
    }

    /**
     * @param array<string, string> $headers
     * @param array<string, string> $settings
     *
     * @throws QueryException
     */
    private function checkHeaders(array $headers, array $settings, string $url, string $sql): void
    {
        $queryId = $headers['x-clickhouse-query-id'] ?? null;

        if (!array_key_exists('transfer-encoding', $headers) && !array_key_exists('content-length', $headers)) {
            throw QueryException::withoutLength($url, $sql, $queryId);
        }

        $format = $headers['x-clickhouse-format'] ?? null;

        if ($format !== null && $format !== ($settings['default_format'] ?? $format)) {
            throw QueryException::ownFormat($format, $queryId);
        }
    }

    /**
     * @param array<string, Parameter> $parameters
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return list<array{name: string, type: string}>
     */
    private function columns(string $sql, array $parameters): array
    {
        $columns = [];

        foreach ($this->stream($sql, $parameters)->rows as $row) {
            $columns[] = ['name' => (string) $row['name'], 'type' => (string) $row['type']];
        }

        return $columns;
    }

    /**
     * @param iterable<list<mixed>> $rows
     * @param list<string> $columns
     * @param array<int, Closure(mixed): mixed> $jsonConversions
     *
     * @throws InvalidArgumentException
     *
     * @return Generator<int, list<mixed>>
     */
    private function converted(
        iterable $rows,
        string $table,
        array $columns,
        array $jsonConversions,
        bool &$requestIsOpen,
    ): Generator {
        $number = 0;

        foreach ($rows as $row) {
            $number++;

            foreach ($jsonConversions as $position => $conversion) {
                if (($row[$position] ?? null) === null) {
                    continue;
                }

                try {
                    $row[$position] = $conversion($row[$position]);
                } catch (OutOfRangeException $refusedDate) {
                    throw $this->refusedRow(
                        sprintf(
                            'Row %d for ClickHouse table "%s" has the date %s in column "%s", and ClickHouse reads only the years 1 to 9999.',
                            $number,
                            $table,
                            $refusedDate->getMessage(),
                            $columns[$position],
                        ),
                        $requestIsOpen,
                    );
                } catch (LengthException $refusedList) {
                    throw $this->refusedRow(
                        sprintf(
                            'Row %d for ClickHouse table "%s" has a list of %d values in column "%s", and %s. Pass one value for each element.',
                            $number,
                            $table,
                            $refusedList->getCode(),
                            $columns[$position],
                            $refusedList->getMessage(),
                        ),
                        $requestIsOpen,
                    );
                }
            }

            yield $row;
        }
    }

    /**
     * @param array<string, Parameter> $parameters
     * @param array<string, string> $settings
     * @param array<string, string> $headers filled when the response starts
     * @param null|Closure(CurlHandle, mixed, int): string $body
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     *
     * @return Generator<int, string>
     */
    private function lines(
        string $sql,
        array $parameters,
        array $settings,
        int $headerLines,
        array &$headers,
        ?Closure $body = null,
        int $timeoutMs = 0,
    ): Generator {
        $url = $this->url();
        $query = $this->urlQuery($sql, $parameters, $settings);

        if (strlen($query) > self::URL_LIMIT) {
            throw QueryException::parametersTooLarge(strlen($query), count($parameters), self::URL_LIMIT);
        }

        $response = new ResponseLines($url, $sql);
        $headersEnded = false;
        $checked = false;
        $lineCount = 0;
        $curlCode = 0;
        $running = 0;
        $handle = curl_init();
        $multi = curl_multi_init();

        $curlOptions = $this->options->toCurlOptions(
            $url . $query,
            $body === null ? $sql : '',
            $body === null
                ? $this->requestHeaders()
                : [...$this->requestHeaders(), 'Transfer-Encoding: chunked', 'Expect:'],
        );

        if ($body !== null) {
            // curl does not call the read function when it has post fields, also empty ones
            unset($curlOptions[CURLOPT_POSTFIELDS]);
            $curlOptions[CURLOPT_READFUNCTION] = $body;
        }

        if ($timeoutMs > 0) {
            $curlOptions[CURLOPT_TIMEOUT_MS] = $timeoutMs;
        }

        curl_setopt_array(
            $handle,
            $curlOptions
            + [
                // the answer of a proxy to CONNECT is not the response of ClickHouse
                CURLOPT_SUPPRESS_CONNECT_HEADERS => true,
                CURLOPT_HEADERFUNCTION => static function (CurlHandle $_, string $line) use (
                    &$headers,
                    &$headersEnded,
                ): int {
                    if (str_starts_with($line, 'HTTP/')) {
                        $headers = [];
                        $headersEnded = false;
                    } elseif (trim($line) === '') {
                        $headersEnded = true;
                    } else {
                        $header = explode(':', $line, 2);
                        $headers[strtolower($header[0])] = trim($header[1] ?? '');
                    }

                    return strlen($line);
                },
                CURLOPT_WRITEFUNCTION => static function (CurlHandle $_, string $chunk) use ($response): int {
                    $response->append($chunk);

                    return strlen($chunk);
                },
            ],
        );
        curl_multi_add_handle($multi, $handle);

        try {
            do {
                $error = curl_multi_exec($multi, $running);

                if ($error !== CURLM_OK) {
                    throw new RuntimeException((string) curl_multi_strerror($error));
                }

                $status = curl_getinfo($handle, CURLINFO_RESPONSE_CODE);

                if (!$checked && $headersEnded && $status === 200) {
                    $this->checkHeaders($headers, $settings, $url, $sql);
                    $checked = true;
                }

                foreach ($response->lines($status) as $line) {
                    $lineCount++;

                    yield $line;
                }

                if ($running && curl_multi_select($multi, 1.0) === -1) {
                    usleep(1000);
                }
            } while ($running);

            while (($info = curl_multi_info_read($multi)) !== false) {
                $curlCode = $info['result'];
            }

            $response->finish(
                $status,
                $curlCode,
                $status > 0
                || curl_getinfo(
                    $handle,
                    $this->parameters->secure() ? CURLINFO_APPCONNECT_TIME_T : CURLINFO_CONNECT_TIME_T,
                ) > 0,
                max(0, $lineCount - $headerLines),
                $this->options,
                $headers['x-clickhouse-query-id'] ?? null,
            );
        } finally {
            curl_multi_remove_handle($multi, $handle);
            curl_multi_close($multi);
        }
    }

    private function refusedRow(
        string $message,
        bool $requestIsOpen,
        ?JsonException $previous = null,
    ): InvalidArgumentException {
        return new InvalidArgumentException(
            $requestIsOpen
                ? $message . ' The request was already open, so the server can keep rows before this one.'
                : $message,
            previous: $previous,
        );
    }

    /**
     * @return list<string>
     */
    private function requestHeaders(): array
    {
        $headers = [
            'X-ClickHouse-User: ' . $this->parameters->user(),
            'X-ClickHouse-Database: ' . $this->parameters->database(),
        ];

        $password = $this->parameters->password();

        if ($password !== null) {
            $headers[] = 'X-ClickHouse-Key: ' . $password;
        }

        return $headers;
    }

    /**
     * @param Generator<int, string> $lines
     * @param list<string> $names
     *
     * @throws QueryException
     *
     * @return Generator<int, array<string, mixed>>
     */
    private function rows(
        Generator $lines,
        array $names,
        ResultCaster $caster,
        string $sql,
        ?string $queryId,
    ): Generator {
        $row = 0;

        for ($lines->next(); $lines->valid(); $lines->next()) {
            $row++;

            try {
                /** @var list<mixed> $values */
                $values = json_decode($lines->current(), true, 512, JSON_THROW_ON_ERROR);
            } catch (JsonException $exception) {
                if ($exception->getCode() === JSON_ERROR_UTF8) {
                    throw QueryException::rowIsNotUtf8($row, $sql, $queryId, $exception);
                }

                // throws the real reason when a failure of the server cut this row
                $lines->next();

                throw QueryException::rowIsNotJson($row, $sql, $queryId, $exception);
            }

            /** @var array<string, mixed> $values */
            $values = $caster->cast(array_combine($names, $values));

            yield $values;
        }
    }

    /**
     * @param array<string, string> $headers
     */
    private function summary(array $headers): QuerySummary
    {
        /** @var null|array<array-key, mixed>|scalar $summary */
        $summary = json_decode($headers['x-clickhouse-summary'] ?? '', true);
        $count = static fn(string $key): ?int => is_array($summary) && is_numeric($summary[$key] ?? null)
            ? (int) $summary[$key]
            : null;

        return new QuerySummary(
            $headers['x-clickhouse-query-id'] ?? null,
            $count('read_rows'),
            $count('read_bytes'),
            $count('written_rows'),
            $count('written_bytes'),
        );
    }

    private function url(): string
    {
        return sprintf(
            '%s://%s:%d',
            $this->parameters->secure() ? 'https' : 'http',
            $this->parameters->host(),
            $this->parameters->port() ?? ($this->parameters->secure() ? 8443 : 8123),
        );
    }

    /**
     * @param array<string, Parameter> $parameters
     * @param array<string, string> $settings
     *
     * @throws InvalidArgumentException
     * @throws QueryException
     */
    private function urlQuery(string $sql, array $parameters, array $settings): string
    {
        $fields = $this->parameters->settings() + $settings + ['http_write_exception_in_output_format' => '0'];
        $parameterText = new ParameterText($sql);

        foreach ($parameters as $name => $value) {
            // @mago-expect analysis:impossible-type-comparison,impossible-condition -- PHP does not check the keys of the array
            if (is_int($name)) {
                throw ParameterText::withoutName();
            }

            $text = $parameterText->of($name, $value);
            $bytes = strlen(rawurlencode($text));

            if ($bytes > self::PARAMETER_LIMIT) {
                throw QueryException::parameterTooLarge($name, $bytes, self::PARAMETER_LIMIT);
            }

            $fields['param_' . $name] = $text;
        }

        return '/?' . http_build_query($fields, '', '&', PHP_QUERY_RFC3986);
    }
}
