<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client;

use Closure;
use Flow\ClickHouse\Client\ConnectionParameters;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_fill;
use function array_key_exists;
use function array_replace;
use function Flow\ClickHouse\DSL\clickhouse_connection_dsn;
use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function Flow\ClickHouse\DSL\clickhouse_native_connection_params;
use function rawurlencode;
use function sprintf;

final class ConnectionParametersTest extends TestCase
{
    public function test_debug_info_masks_password(): void
    {
        static::assertSame(
            [
                'database' => 'default',
                'host' => 'localhost',
                'port' => null,
                'user' => 'flow',
                'password' => '***',
                'secure' => false,
                'settings' => [],
            ],
            clickhouse_connection_params(user: 'flow', password: 'secret-password')->__debugInfo(),
        );
    }

    public function test_debug_info_shows_null_for_no_password(): void
    {
        static::assertNull(clickhouse_connection_params()->__debugInfo()['password']);
    }

    public function test_dsn_decodes_user_password_and_database(): void
    {
        $parameters = clickhouse_connection_dsn('http://us%40er:p%40ss%2Fw%3A+%25@localhost/my%20db%2Fx');

        static::assertSame('us@er', $parameters->user());
        static::assertSame('p@ss/w:+%', $parameters->password());
        static::assertSame('my db/x', $parameters->database());
    }

    #[TestWith(["http://u:p@h:8123/db\n", 'database'])]
    #[TestWith(["http://u:p@h:8123/db\r\n", 'database'])]
    #[TestWith(["http://u:p\0@h:8123/db", 'password'])]
    #[TestWith(["http://u:p@h\t:8123/db", 'host'])]
    public function test_dsn_with_a_raw_control_character(string $dsn, string $field): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(sprintf(
            'The %s of the ClickHouse connection has a control character. Remove the character.',
            $field,
        ));

        clickhouse_connection_dsn($dsn);
    }

    #[TestWith(["http://u:p@h:8123/db?max_threads=4\n"])]
    #[TestWith(["http://u:p@h:8123/db?log_comment=a\tb&max_threads=4"])]
    #[TestWith(["clickhouse://u:p@h:9000/db?max_threads=4\x7F"])]
    public function test_dsn_with_a_raw_control_character_in_a_setting(string $dsn): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIs(
            'A setting of the ClickHouse DSN has a control character. Remove the character, or percent-encode it if the setting needs it, for example a tab as "%09".',
        );

        clickhouse_connection_dsn($dsn);
    }

    public function test_dsn_keeps_an_encoded_control_character_in_a_setting(): void
    {
        static::assertSame(
            ['format_custom_field_delimiter' => "\t"],
            clickhouse_connection_dsn('http://u:p@h:8123/db?format_custom_field_delimiter=%09')->settings(),
        );
    }

    #[TestWith(['http://u:łódź@h:8123/db', 'łódź'])]
    #[TestWith(['http://u:%C5%82@h:8123/db', 'ł'])]
    #[TestWith(['http://u:a b@h:8123/db', 'a b'])]
    public function test_dsn_keeps_the_password(string $dsn, string $expected): void
    {
        static::assertSame($expected, clickhouse_connection_dsn($dsn)->password());
    }

    public function test_dsn_query_fields_are_settings(): void
    {
        static::assertSame(
            ['max_threads' => '4', 'log_comment' => 'a b=c&d', 'custom.name' => '', 'http_send_timeout' => '3600'],
            clickhouse_connection_dsn(
                'http://localhost/flow?max_threads=4&&log_comment=a+b=c%26d&custom.name&http_send_timeout=3600',
            )->settings(),
        );
    }

    public function test_dsn_with_a_numeric_setting_name(): void
    {
        static::assertSame([1 => '2'], clickhouse_connection_dsn('http://localhost?1=2')->settings());
    }

    public function test_dsn_with_all_parts(): void
    {
        $parameters = clickhouse_connection_dsn('https://flow:secret@example.com:9443/analytics?max_threads=4');

        static::assertSame('example.com', $parameters->host());
        static::assertSame(9443, $parameters->port());
        static::assertSame('analytics', $parameters->database());
        static::assertSame('flow', $parameters->user());
        static::assertSame('secret', $parameters->password());
        static::assertTrue($parameters->secure());
        static::assertSame(['max_threads' => '4'], $parameters->settings());
    }

    public function test_dsn_with_an_upper_case_scheme(): void
    {
        static::assertTrue(clickhouse_connection_dsn('HTTPS://localhost')->secure());
    }

    #[TestWith(['http://localhost', false])]
    #[TestWith(['http://localhost/', false])]
    #[TestWith(['https://localhost', true])]
    public function test_dsn_without_optional_parts(string $dsn, bool $secure): void
    {
        $parameters = clickhouse_connection_dsn($dsn);

        static::assertSame('localhost', $parameters->host());
        static::assertNull($parameters->port());
        static::assertSame('default', $parameters->database());
        static::assertSame('default', $parameters->user());
        static::assertNull($parameters->password());
        static::assertSame($secure, $parameters->secure());
        static::assertSame([], $parameters->settings());
    }

    /**
     * @return iterable<string, array{Closure(string): ConnectionParameters, string}>
     */
    public static function values_of_a_request(): iterable
    {
        yield 'database' => [static fn(string $value) => clickhouse_connection_params(database: $value), 'database'];
        yield 'host' => [static fn(string $value) => clickhouse_connection_params(host: $value), 'host'];
        yield 'password' => [static fn(string $value) => clickhouse_connection_params(password: $value), 'password'];
        yield 'user' => [static fn(string $value) => clickhouse_connection_params(user: $value), 'user'];
        yield 'new database' => [
            static fn(string $value) => clickhouse_connection_params()->withDatabase($value),
            'database',
        ];
        yield 'database suffix' => [
            static fn(string $value) => clickhouse_connection_params()->withDatabaseSuffix($value),
            'database',
        ];
        yield 'new host' => [static fn(string $value) => clickhouse_connection_params()->withHost($value), 'host'];
        yield 'new password' => [
            static fn(string $value) => clickhouse_connection_params()->withPassword($value),
            'password',
        ];
        yield 'new user' => [static fn(string $value) => clickhouse_connection_params()->withUser($value), 'user'];
        yield 'DSN database' => [
            static fn(string $value) => clickhouse_connection_dsn('http://localhost/' . rawurlencode($value)),
            'database',
        ];
        yield 'DSN password' => [
            static fn(string $value) => clickhouse_connection_dsn('http://u:' . rawurlencode($value) . '@localhost'),
            'password',
        ];
    }

    /**
     * @param Closure(string): ConnectionParameters $create
     */
    #[DataProvider('values_of_a_request')]
    public function test_a_control_character_in_a_value_of_the_request(Closure $create, string $field): void
    {
        $messages = [];

        foreach (["\r", "\n", "\0", "\t", "\x1F", "\x7F"] as $character) {
            try {
                $create("secret{$character}X-Injected: yes");
            } catch (InvalidArgumentException $exception) {
                $messages[] = $exception->getMessage();
            }
        }

        static::assertSame(
            array_fill(
                0,
                6,
                sprintf('The %s of the ClickHouse connection has a control character. Remove the character.', $field),
            ),
            $messages,
        );
    }

    /**
     * @return iterable<string, array{Closure(): ConnectionParameters, string}>
     */
    public static function parts_without_a_value(): iterable
    {
        yield 'database' => [
            static fn() => clickhouse_connection_params(database: ''),
            'The database of the ClickHouse connection is empty. Give it a value.',
        ];
        yield 'host' => [
            static fn() => clickhouse_connection_params(host: ''),
            'The host of the ClickHouse connection is empty. Give it a value.',
        ];
        yield 'user' => [
            static fn() => clickhouse_connection_params(user: ''),
            'The user of the ClickHouse connection is empty. Give it a value.',
        ];
        yield 'new database' => [
            static fn() => clickhouse_connection_params()->withDatabase(''),
            'The database of the ClickHouse connection is empty. Give it a value.',
        ];
        yield 'new host' => [
            static fn() => clickhouse_connection_params()->withHost(''),
            'The host of the ClickHouse connection is empty. Give it a value.',
        ];
        yield 'new user' => [
            static fn() => clickhouse_connection_params(password: 's3cr3t')->withUser(''),
            'The user of the ClickHouse connection is empty. Give it a value.',
        ];
        yield 'port 0' => [
            static fn() => clickhouse_connection_params(port: 0),
            'The port of the ClickHouse connection is 0. Use a port from 1 to 65535.',
        ];
        yield 'negative port' => [
            static fn() => clickhouse_connection_params()->withPort(-1),
            'The port of the ClickHouse connection is -1. Use a port from 1 to 65535.',
        ];
        yield 'new port above the range' => [
            static fn() => clickhouse_connection_params(password: 's3cr3t')->withPort(65_536),
            'The port of the ClickHouse connection is 65536. Use a port from 1 to 65535.',
        ];
    }

    /**
     * @param Closure(): ConnectionParameters $create
     */
    #[DataProvider('parts_without_a_value')]
    public function test_an_empty_part_or_a_port_outside_the_range(Closure $create, string $message): void
    {
        try {
            $create();
            static::fail('No exception.');
        } catch (InvalidArgumentException $exception) {
            static::assertSame($message, $exception->getMessage());
        }
    }

    public function test_the_first_and_the_last_port(): void
    {
        static::assertSame(1, clickhouse_connection_params(port: 1)->port());
        static::assertSame(65_535, clickhouse_connection_params()->withPort(65_535)->port());
    }

    public function test_a_line_break_in_the_value_of_a_setting(): void
    {
        static::assertSame(
            ['log_comment' => "a\nb"],
            clickhouse_connection_params(settings: ['log_comment' => "a\nb"])->settings(),
        );
    }

    public function test_params_defaults(): void
    {
        $parameters = clickhouse_connection_params();

        static::assertSame('default', $parameters->database());
        static::assertSame('localhost', $parameters->host());
        static::assertNull($parameters->port());
        static::assertSame('default', $parameters->user());
        static::assertNull($parameters->password());
        static::assertFalse($parameters->secure());
        static::assertSame([], $parameters->settings());
    }

    public function test_params_with_all_values(): void
    {
        $parameters = clickhouse_connection_params('analytics', 'example.com', 9443, 'flow', 'secret', true, [
            'max_threads' => '4',
        ]);

        static::assertSame('analytics', $parameters->database());
        static::assertSame('example.com', $parameters->host());
        static::assertSame(9443, $parameters->port());
        static::assertSame('flow', $parameters->user());
        static::assertSame('secret', $parameters->password());
        static::assertTrue($parameters->secure());
        static::assertSame(['max_threads' => '4'], $parameters->settings());
    }

    #[TestWith([
        'tcp://flow:secret@localhost/flow',
        'must start with http://, https://, clickhouse:// or clickhouses://',
    ])]
    #[TestWith(['localhost/secret', 'must start with http://, https://, clickhouse:// or clickhouses://'])]
    #[TestWith(['clickhouse://flow:secret@localhost/flow?secure=true', 'Write clickhouses:// for TLS'])]
    #[TestWith(['clickhouse://flow:secret@localhost/flow?max_threads=4&s', 'Write clickhouses:// for TLS'])]
    #[TestWith(['clickhouses://flow:secret@localhost/flow?secure=1', 'Write clickhouses:// for TLS'])]
    #[TestWith(['http://flow:secret@localhost/flow/events', 'must have one database name'])]
    #[TestWith(['http://flow:secret@localhost/flow/', 'must have one database name'])]
    #[TestWith(['http://flow:1/secret/2@localhost/flow', 'must have one database name'])]
    #[TestWith(['http://flow:secret@localhost:99999/flow', 'is not a valid URL'])]
    #[TestWith(['http://flow:sec#ret@localhost/flow', 'is not a valid URL'])]
    #[TestWith(['http://flow:1#secret@localhost/flow', 'must not have a fragment ("#...")'])]
    #[TestWith(['http://localhost/flow#', 'must not have a fragment ("#...")'])]
    public function test_refused_dsn_without_the_password_in_the_message(string $dsn, string $message): void
    {
        try {
            clickhouse_connection_dsn($dsn);
            static::fail('The DSN was accepted.');
        } catch (InvalidArgumentException $exception) {
            static::assertStringContainsString($message, $exception->getMessage());
            static::assertStringNotContainsString('sec', $exception->getMessage());
        }
    }

    #[TestWith(['cancel_http_readonly_queries_on_client_close'])]
    #[TestWith(['date_time_input_format'])]
    #[TestWith(['date_time_output_format'])]
    #[TestWith(['date_time_overflow_behavior'])]
    #[TestWith(['default_format'])]
    #[TestWith(['http_write_exception_in_output_format'])]
    #[TestWith(['input_format_json_defaults_for_missing_elements_in_named_tuple'])]
    #[TestWith(['input_format_json_ignore_unknown_keys_in_named_tuple'])]
    #[TestWith(['input_format_null_as_default'])]
    #[TestWith(['insert_null_as_default'])]
    #[TestWith(['input_format_json_compact_allow_variable_number_of_columns'])]
    #[TestWith(['input_format_json_empty_as_default'])]
    #[TestWith(['input_format_json_map_as_array_of_tuples'])]
    #[TestWith(['input_format_json_named_tuples_as_objects'])]
    #[TestWith(['input_format_json_read_bools_as_strings'])]
    #[TestWith(['input_format_json_read_numbers_as_strings'])]
    #[TestWith(['output_format_json_map_as_array_of_tuples'])]
    #[TestWith(['output_format_json_named_tuples_as_objects'])]
    #[TestWith(['output_format_json_quote_64bit_integers'])]
    #[TestWith(['output_format_json_quote_denormals'])]
    #[TestWith(['output_format_json_skip_null_value_in_named_tuples'])]
    #[TestWith(['output_format_json_validate_utf8'])]
    #[TestWith(['readonly'])]
    public function test_setting_controlled_by_the_client(string $setting): void
    {
        $refused = 0;

        foreach ([
            static fn() => clickhouse_connection_dsn(sprintf('http://localhost?max_threads=4&%s=1', $setting)),
            static fn() => clickhouse_connection_params(settings: [$setting => '1']),
            static fn() => clickhouse_connection_params()->withSettings(['max_threads' => '4', $setting => '1']),
        ] as $create) {
            try {
                $create();
            } catch (InvalidArgumentException $exception) {
                static::assertSame(
                    sprintf('Setting "%s" is controlled by the client and cannot be changed.', $setting),
                    $exception->getMessage(),
                );
                $refused++;
            }
        }

        static::assertSame(3, $refused);
    }

    #[TestWith(['database'])]
    #[TestWith(['param_id'])]
    #[TestWith(['password'])]
    #[TestWith(['query'])]
    #[TestWith(['user'])]
    public function test_request_field_is_not_a_setting(string $field): void
    {
        $refused = 0;

        foreach ([
            static fn() => clickhouse_connection_dsn(sprintf('http://localhost?max_threads=4&%s=secret-value', $field)),
            static fn() => clickhouse_connection_params(settings: [$field => 'secret-value']),
            static fn() => clickhouse_connection_params()->withSettings([$field => 'secret-value']),
        ] as $create) {
            try {
                $create();
            } catch (InvalidArgumentException $exception) {
                static::assertSame(
                    sprintf(
                        '"%s" is not a ClickHouse setting. Write the user, the password and the database in the DSN itself: http://user:password@host:port/database.',
                        $field,
                    ),
                    $exception->getMessage(),
                );
                $refused++;
            }
        }

        static::assertSame(3, $refused);
    }

    /**
     * @return iterable<string, array{Closure(ConnectionParameters): ConnectionParameters, array<string, mixed>}>
     */
    public static function changes(): iterable
    {
        yield 'database' => [
            static fn(ConnectionParameters $parameters) => $parameters->withDatabase('other'),
            ['database' => 'other'],
        ];
        yield 'database suffix' => [
            static fn(ConnectionParameters $parameters) => $parameters->withDatabaseSuffix('_test'),
            ['database' => 'analytics_test'],
        ];
        yield 'host' => [
            static fn(ConnectionParameters $parameters) => $parameters->withHost('other.com'),
            ['host' => 'other.com'],
        ];
        yield 'password' => [
            static fn(ConnectionParameters $parameters) => $parameters->withPassword(null),
            ['password' => null],
        ];
        yield 'port' => [static fn(ConnectionParameters $parameters) => $parameters->withPort(8123), ['port' => 8123]];
        yield 'secure' => [
            static fn(ConnectionParameters $parameters) => $parameters->withSecure(false),
            ['secure' => false],
        ];
        yield 'settings' => [
            static fn(ConnectionParameters $parameters) => $parameters->withSettings(['max_memory_usage' => '1']),
            ['settings' => ['max_memory_usage' => '1']],
        ];
        yield 'user' => [
            static fn(ConnectionParameters $parameters) => $parameters->withUser('other'),
            ['user' => 'other'],
        ];
    }

    /**
     * @param Closure(ConnectionParameters): ConnectionParameters $change
     * @param array<string, mixed> $changed
     */
    #[DataProvider('changes')]
    public function test_with_changes_one_part_of_a_new_object(Closure $change, array $changed): void
    {
        $parameters = clickhouse_connection_params('analytics', 'example.com', 9443, 'flow', 'secret', true, [
            'max_threads' => '4',
        ]);
        $before = $parameters->__debugInfo();
        $new = $change($parameters);

        static::assertNotSame($parameters, $new);
        static::assertSame($before, $parameters->__debugInfo());
        static::assertSame(array_replace($before, $changed), $new->__debugInfo());
        static::assertSame(array_key_exists('password', $changed) ? null : 'secret', $new->password());
    }

    public function test_with_empty_database_suffix_returns_the_same_object(): void
    {
        $parameters = clickhouse_connection_params('analytics');

        static::assertSame($parameters, $parameters->withDatabaseSuffix(''));
    }

    public function test_with_password_sets_a_password(): void
    {
        static::assertSame('secret', clickhouse_connection_params()->withPassword('secret')->password());
    }

    public function test_with_port_sets_a_port_that_was_null(): void
    {
        static::assertSame(8123, clickhouse_connection_dsn('http://localhost')->withPort(8123)->port());
    }

    public function test_with_secure_keeps_a_port_that_is_null(): void
    {
        $parameters = clickhouse_connection_params()->withSecure();

        static::assertTrue($parameters->secure());
        static::assertNull($parameters->port());
    }

    #[TestWith(['http://localhost', 'http', false])]
    #[TestWith(['https://localhost', 'https', true])]
    #[TestWith(['clickhouse://localhost', 'clickhouse', false])]
    #[TestWith(['clickhouses://localhost', 'clickhouses', true])]
    #[TestWith(['ClickHouses://flow:secret@localhost:9440/flow?max_threads=4', 'clickhouses', true])]
    public function test_scheme_of_a_dsn_says_the_protocol_and_tls(string $dsn, string $scheme, bool $secure): void
    {
        $parameters = clickhouse_connection_dsn($dsn);

        static::assertSame($scheme, $parameters->scheme());
        static::assertSame($secure, $parameters->secure());
    }

    #[TestWith(['http://localhost', true])]
    #[TestWith(['https://localhost', true])]
    #[TestWith(['clickhouse://localhost', false])]
    #[TestWith(['clickhouses://localhost', false])]
    public function test_only_an_http_scheme_is_http(string $dsn, bool $isHttp): void
    {
        static::assertSame($isHttp, clickhouse_connection_dsn($dsn)->isHttp());
        static::assertSame($isHttp, clickhouse_connection_dsn($dsn)->withDatabase('other')->isHttp());
    }

    public function test_params_are_http_and_native_params_are_not(): void
    {
        static::assertTrue(clickhouse_connection_params()->isHttp());
        static::assertFalse(clickhouse_native_connection_params()->isHttp());
    }

    public function test_native_params_have_the_native_scheme_and_the_same_values(): void
    {
        $parameters = clickhouse_native_connection_params('analytics', 'example.com', 9440, 'flow', 'secret', true, [
            'max_threads' => '4',
        ]);

        static::assertSame('clickhouses', $parameters->scheme());
        static::assertSame('clickhouse', clickhouse_native_connection_params()->scheme());
        static::assertSame('http', clickhouse_connection_params()->scheme());
        static::assertSame('https', clickhouse_connection_params(secure: true)->scheme());
        static::assertSame('analytics', $parameters->database());
        static::assertSame('example.com', $parameters->host());
        static::assertSame(9440, $parameters->port());
        static::assertSame('flow', $parameters->user());
        static::assertSame('secret', $parameters->password());
        static::assertSame(['max_threads' => '4'], $parameters->settings());
    }

    public function test_with_methods_keep_the_protocol(): void
    {
        $parameters = clickhouse_connection_dsn('clickhouse://localhost');

        static::assertSame('clickhouse', $parameters->withDatabase('shop')->scheme());
        static::assertSame('clickhouse', $parameters->withHost('example.com')->scheme());
        static::assertSame('clickhouse', $parameters->withPassword('secret')->scheme());
        static::assertSame('clickhouse', $parameters->withPort(9001)->scheme());
        static::assertSame('clickhouse', $parameters->withSettings(['max_threads' => '4'])->scheme());
        static::assertSame('clickhouse', $parameters->withUser('flow')->scheme());
        static::assertSame('clickhouses', $parameters->withSecure()->scheme());
    }
}
