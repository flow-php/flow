<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client;

use SensitiveParameter;

use function array_key_exists;
use function in_array;
use function is_string;
use function ltrim;
use function parse_str;
use function parse_url;
use function preg_match;
use function preg_replace_callback;
use function rawurldecode;
use function rawurlencode;
use function str_starts_with;
use function urldecode;

/**
 * Accepts postgres:// and postgresql:// URLs.
 */
final readonly class DsnParser
{
    /**
     * Parse a DSN string into ConnectionParameters.
     *
     * @throws DsnParserException If the DSN cannot be parsed
     */
    public function parse(#[SensitiveParameter] string $dsn): ConnectionParameters
    {
        $params = $this->parseDsn($dsn);

        return ConnectionParameters::fromParams(
            database: $params['dbname'],
            host: $params['host'],
            port: $params['port'],
            user: $params['user'],
            password: $params['password'],
            options: $params['options'],
        );
    }

    /**
     * @param array<string, mixed> $parts
     */
    private function parseDatabase(array $parts): string
    {
        $path = array_key_exists('path', $parts) && is_string($parts['path']) ? $parts['path'] : '';
        $database = ltrim($path, '/');

        if ($database === '') {
            throw DsnParserException::missingDatabase();
        }

        return rawurldecode($database);
    }

    /**
     * @throws DsnParserException
     *
     * @return array{
     *     dbname: string,
     *     host: string,
     *     port: int,
     *     user: ?string,
     *     password: ?string,
     *     options: array<string, string>
     * }
     */
    private function parseDsn(string $dsn): array
    {
        $this->validateScheme($dsn);

        $parts = parse_url(
            preg_replace_callback(
                '/[\x00-\x20\x7F-\xFF]/',
                static fn(array $match): string => rawurlencode($match[0]),
                $dsn,
            ) ?? $dsn,
        );

        if ($parts === false) {
            throw DsnParserException::invalidDsn($dsn);
        }

        $database = $this->parseDatabase($parts);
        $host = rawurldecode($parts['host'] ?? 'localhost');
        $user = array_key_exists('user', $parts) ? urldecode($parts['user']) : null;
        $password = array_key_exists('pass', $parts) ? urldecode($parts['pass']) : null;

        foreach ([
            'database' => $database,
            'host' => $host,
            'password' => $password,
            'user' => $user,
        ] as $part => $value) {
            if ($value !== null && preg_match('/[\x00-\x1F\x7F]/', $value) === 1) {
                throw DsnParserException::controlCharacter($part);
            }
        }

        return [
            'dbname' => $database,
            'host' => $host,
            'port' => $parts['port'] ?? 5432,
            'user' => $user,
            'password' => $password,
            'options' => $this->parseOptions($parts),
        ];
    }

    /**
     * @param array<string, mixed> $parts
     *
     * @throws DsnParserException
     *
     * @return array<string, string>
     */
    private function parseOptions(array $parts): array
    {
        if (!array_key_exists('query', $parts) || !is_string($parts['query'])) {
            return [];
        }

        $parsed = [];
        parse_str($parts['query'], $parsed);

        $options = [];

        foreach ($parsed as $key => $value) {
            if (in_array($key, ConnectionParameters::OPTION_KEYS, true) && is_string($value)) {
                if (preg_match('/[\x00-\x1F\x7F]/', $value) === 1) {
                    throw DsnParserException::controlCharacter("option {$key}");
                }

                $options[$key] = $value;
            }
        }

        return $options;
    }

    private function validateScheme(string $dsn): void
    {
        $validSchemes = ['postgres://', 'postgresql://', 'pgsql://'];

        foreach ($validSchemes as $scheme) {
            if (str_starts_with($dsn, $scheme)) {
                return;
            }
        }

        throw DsnParserException::unsupportedScheme($dsn);
    }
}
