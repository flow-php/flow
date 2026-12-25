<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Connection;

use Flow\ClickHouse\Client\ConnectionParameters;
use InvalidArgumentException;
use SensitiveParameter;

use function array_merge;
use function get_debug_type;
use function is_int;
use function is_string;
use function sprintf;

/**
 * @type ConnectionOverrides = array{database?: ?string, host?: ?string, port?: ?int, user?: ?string, password?: ?string, database_suffix?: ?string, settings?: array<string, null|scalar>}
 */
final class ConnectionParametersFactory
{
    /**
     * @param string $connection the name in the configuration, for the text of an error
     * @param ConnectionOverrides $overrides null keeps the part of the DSN
     *
     * @throws InvalidArgumentException
     */
    public static function create(
        string $connection,
        #[SensitiveParameter]
        string $dsn,
        #[SensitiveParameter]
        array $overrides = [],
    ): ConnectionParameters {
        try {
            $parameters = ConnectionParameters::fromDsn($dsn);

            if (($overrides['database'] ?? null) !== null) {
                $parameters = $parameters->withDatabase($overrides['database']);
            }

            if (($overrides['host'] ?? null) !== null) {
                $parameters = $parameters->withHost($overrides['host']);
            }

            if (($overrides['port'] ?? null) !== null) {
                $parameters = $parameters->withPort($overrides['port']);
            }

            if (($overrides['user'] ?? null) !== null) {
                $parameters = $parameters->withUser($overrides['user']);
            }

            if (($overrides['password'] ?? null) !== null) {
                $parameters = $parameters->withPassword($overrides['password']);
            }

            $settings = [];

            foreach ($overrides['settings'] ?? [] as $name => $value) {
                if (!is_string($value) && !is_int($value)) {
                    throw new InvalidArgumentException(sprintf(
                        'Setting "%s" must be a string or an integer, %s given. Write 1 or 0 for a setting that is on or off.',
                        $name,
                        get_debug_type($value),
                    ));
                }

                $settings[$name] = (string) $value;
            }

            return $parameters
                ->withSettings(array_merge($parameters->settings(), $settings))
                ->withDatabaseSuffix($overrides['database_suffix'] ?? '');
        } catch (InvalidArgumentException $exception) {
            throw new InvalidArgumentException(
                sprintf('ClickHouse connection "%s": %s', $connection, $exception->getMessage()),
                previous: $exception,
            );
        }
    }
}
