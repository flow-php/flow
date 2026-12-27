<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Client;

use InvalidArgumentException;
use SensitiveParameter;

use function array_key_exists;
use function array_keys;
use function explode;
use function in_array;
use function parse_url;
use function preg_match;
use function preg_replace_callback;
use function rawurldecode;
use function rawurlencode;
use function sprintf;
use function str_contains;
use function str_starts_with;
use function strtolower;
use function substr;
use function urldecode;

final readonly class ConnectionParameters
{
    private const array CONTROLLED_SETTINGS = [
        'cancel_http_readonly_queries_on_client_close',
        'date_time_input_format',
        'date_time_output_format',
        'date_time_overflow_behavior',
        'default_format',
        'http_write_exception_in_output_format',
        'input_format_json_compact_allow_variable_number_of_columns',
        'input_format_json_defaults_for_missing_elements_in_named_tuple',
        'input_format_json_empty_as_default',
        'input_format_json_ignore_unknown_keys_in_named_tuple',
        'input_format_json_map_as_array_of_tuples',
        'input_format_json_named_tuples_as_objects',
        'input_format_json_read_bools_as_strings',
        'input_format_json_read_numbers_as_strings',
        'input_format_null_as_default',
        'insert_null_as_default',
        'output_format_json_map_as_array_of_tuples',
        'output_format_json_named_tuples_as_objects',
        'output_format_json_skip_null_value_in_named_tuples',
        'output_format_json_validate_utf8',
        'readonly',
    ];

    private const string CONTROLLED_SETTINGS_PREFIX = 'output_format_json_quote_';

    private const array REQUEST_FIELDS = ['database', 'password', 'query', 'user'];

    private const string REQUEST_FIELDS_PREFIX = 'param_';

    /**
     * @param array<string, string> $settings
     *
     * @throws InvalidArgumentException
     */
    private function __construct(
        private string $database,
        private string $host,
        private ?int $port,
        private string $user,
        #[SensitiveParameter]
        private ?string $password,
        private bool $secure,
        private bool $native,
        private array $settings,
    ) {
        foreach ([
            'database' => $database,
            'host' => $host,
            'password' => $password,
            'user' => $user,
        ] as $field => $value) {
            if ($value !== null && preg_match('/[\x00-\x1F\x7F]/', $value) === 1) {
                throw new InvalidArgumentException(sprintf(
                    'The %s of the ClickHouse connection has a control character. Remove the character.',
                    $field,
                ));
            }

            if ($value === '' && $field !== 'password') {
                throw new InvalidArgumentException(sprintf(
                    'The %s of the ClickHouse connection is empty. Give it a value.',
                    $field,
                ));
            }
        }

        if ($port !== null && ($port < 1 || $port > 65_535)) {
            throw new InvalidArgumentException(sprintf(
                'The port of the ClickHouse connection is %d. Use a port from 1 to 65535.',
                $port,
            ));
        }

        foreach (array_keys($settings) as $name) {
            // @mago-expect analysis:redundant-cast -- PHP stores a numeric string key as an int
            $name = (string) $name;

            if (
                in_array($name, self::CONTROLLED_SETTINGS, true)
                || str_starts_with($name, self::CONTROLLED_SETTINGS_PREFIX)
            ) {
                throw new InvalidArgumentException(sprintf(
                    'Setting "%s" is controlled by the client and cannot be changed.',
                    $name,
                ));
            }

            if (in_array($name, self::REQUEST_FIELDS, true) || str_starts_with($name, self::REQUEST_FIELDS_PREFIX)) {
                throw new InvalidArgumentException(sprintf(
                    '"%s" is not a ClickHouse setting. Write the user, the password and the database in the DSN itself: http://user:password@host:port/database.',
                    $name,
                ));
            }
        }
    }

    /**
     * @throws InvalidArgumentException
     */
    public static function fromDsn(#[SensitiveParameter] string $dsn): self
    {
        $parts = parse_url(
            preg_replace_callback(
                '/[\x00-\x20\x7F-\xFF]/',
                static fn(array $match): string => rawurlencode($match[0]),
                $dsn,
            ) ?? $dsn,
        );

        if ($parts === false) {
            throw new InvalidArgumentException(
                'The ClickHouse DSN is not a valid URL. Use http://user:password@host:port/database and encode special characters of the user and the password, for example "@" as "%40".',
            );
        }

        $scheme = strtolower($parts['scheme'] ?? '');

        if (
            !in_array($scheme, ['http', 'https', 'clickhouse', 'clickhouses'], true)
            || !array_key_exists('host', $parts)
        ) {
            throw new InvalidArgumentException(
                'The ClickHouse DSN must start with http://, https://, clickhouse:// or clickhouses:// and a host, for example http://user:password@host:port/database.',
            );
        }

        $native = in_array($scheme, ['clickhouse', 'clickhouses'], true);

        if (array_key_exists('fragment', $parts)) {
            throw new InvalidArgumentException(
                'The ClickHouse DSN must not have a fragment ("#..."). Encode "#" in the user and the password as "%23".',
            );
        }

        $database = substr($parts['path'] ?? '', 1);

        if (str_contains($database, '/')) {
            throw new InvalidArgumentException(
                'The path of the ClickHouse DSN must have one database name, for example http://user:password@host:port/database. Encode "/" in the user, the password and the database as "%2F".',
            );
        }

        if (preg_match('/\?[^#]*[\x00-\x1F\x7F]/', $dsn) === 1) {
            throw new InvalidArgumentException(
                'A setting of the ClickHouse DSN has a control character. Remove the character, or percent-encode it if the setting needs it, for example a tab as "%09".',
            );
        }

        $settings = [];

        foreach (explode('&', $parts['query'] ?? '') as $field) {
            if ($field === '') {
                continue;
            }

            $pair = explode('=', $field, 2);
            $settings[urldecode($pair[0])] = urldecode($pair[1] ?? '');
        }

        if ($native && (array_key_exists('secure', $settings) || array_key_exists('s', $settings))) {
            throw new InvalidArgumentException(
                'A ClickHouse DSN of the native protocol takes TLS from its scheme, not from a query field. Write clickhouses:// for TLS, and remove the field.',
            );
        }

        return new self(
            database: $database === '' ? 'default' : rawurldecode($database),
            host: rawurldecode($parts['host']),
            port: $parts['port'] ?? null,
            user: rawurldecode($parts['user'] ?? 'default'),
            password: array_key_exists('pass', $parts) ? rawurldecode($parts['pass']) : null,
            secure: in_array($scheme, ['https', 'clickhouses'], true),
            native: $native,
            settings: $settings,
        );
    }

    /**
     * @param array<string, string> $settings
     *
     * @throws InvalidArgumentException
     */
    public static function fromNativeParams(
        string $database = 'default',
        string $host = 'localhost',
        ?int $port = null,
        string $user = 'default',
        #[SensitiveParameter]
        ?string $password = null,
        bool $secure = false,
        array $settings = [],
    ): self {
        return new self(
            database: $database,
            host: $host,
            port: $port,
            user: $user,
            password: $password,
            secure: $secure,
            native: true,
            settings: $settings,
        );
    }

    /**
     * @param array<string, string> $settings
     *
     * @throws InvalidArgumentException
     */
    public static function fromParams(
        string $database = 'default',
        string $host = 'localhost',
        ?int $port = null,
        string $user = 'default',
        #[SensitiveParameter]
        ?string $password = null,
        bool $secure = false,
        array $settings = [],
    ): self {
        return new self(
            database: $database,
            host: $host,
            port: $port,
            user: $user,
            password: $password,
            secure: $secure,
            native: false,
            settings: $settings,
        );
    }

    /**
     * @return array<string, mixed>
     */
    public function __debugInfo(): array
    {
        return [
            'database' => $this->database,
            'host' => $this->host,
            'port' => $this->port,
            'user' => $this->user,
            'password' => $this->password !== null ? '***' : null,
            'secure' => $this->secure,
            'settings' => $this->settings,
        ];
    }

    public function database(): string
    {
        return $this->database;
    }

    public function host(): string
    {
        return $this->host;
    }

    public function password(): ?string
    {
        return $this->password;
    }

    public function isHttp(): bool
    {
        return !$this->native;
    }

    public function port(): ?int
    {
        return $this->port;
    }

    /**
     * @return 'clickhouse'|'clickhouses'|'http'|'https' clickhouse and clickhouses are the native protocol
     */
    public function scheme(): string
    {
        return match (true) {
            $this->native && $this->secure => 'clickhouses',
            $this->native => 'clickhouse',
            $this->secure => 'https',
            default => 'http',
        };
    }

    public function secure(): bool
    {
        return $this->secure;
    }

    /**
     * @return array<string, string>
     */
    public function settings(): array
    {
        return $this->settings;
    }

    public function user(): string
    {
        return $this->user;
    }

    public function withDatabase(string $database): self
    {
        return new self(
            database: $database,
            host: $this->host,
            port: $this->port,
            user: $this->user,
            password: $this->password,
            secure: $this->secure,
            native: $this->native,
            settings: $this->settings,
        );
    }

    public function withDatabaseSuffix(string $suffix): self
    {
        if ($suffix === '') {
            return $this;
        }

        return $this->withDatabase($this->database . $suffix);
    }

    public function withHost(string $host): self
    {
        return new self(
            database: $this->database,
            host: $host,
            port: $this->port,
            user: $this->user,
            password: $this->password,
            secure: $this->secure,
            native: $this->native,
            settings: $this->settings,
        );
    }

    public function withPassword(#[SensitiveParameter] ?string $password): self
    {
        return new self(
            database: $this->database,
            host: $this->host,
            port: $this->port,
            user: $this->user,
            password: $password,
            secure: $this->secure,
            native: $this->native,
            settings: $this->settings,
        );
    }

    public function withPort(int $port): self
    {
        return new self(
            database: $this->database,
            host: $this->host,
            port: $port,
            user: $this->user,
            password: $this->password,
            secure: $this->secure,
            native: $this->native,
            settings: $this->settings,
        );
    }

    public function withSecure(bool $secure = true): self
    {
        return new self(
            database: $this->database,
            host: $this->host,
            port: $this->port,
            user: $this->user,
            password: $this->password,
            secure: $secure,
            native: $this->native,
            settings: $this->settings,
        );
    }

    /**
     * @param array<string, string> $settings
     *
     * @throws InvalidArgumentException
     */
    public function withSettings(array $settings): self
    {
        return new self(
            database: $this->database,
            host: $this->host,
            port: $this->port,
            user: $this->user,
            password: $this->password,
            secure: $this->secure,
            native: $this->native,
            settings: $settings,
        );
    }

    public function withUser(string $user): self
    {
        return new self(
            database: $this->database,
            host: $this->host,
            port: $this->port,
            user: $user,
            password: $this->password,
            secure: $this->secure,
            native: $this->native,
            settings: $this->settings,
        );
    }
}
