<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

use Flow\ClickHouse\Exception\SchemaException;
use InvalidArgumentException;

use function array_column;
use function array_diff_key;
use function array_first;
use function array_key_exists;
use function array_map;
use function array_replace;
use function array_unique;
use function array_values;
use function in_array;
use function sprintf;

/**
 * @import-type DatabaseShape from Database
 * @import-type SqlFunctionShape from SqlFunction
 *
 * @type CatalogShape = array{databases: list<DatabaseShape>, functions?: list<SqlFunctionShape>, unmanaged?: list<string>}
 */
final readonly class Catalog
{
    /**
     * @param list<Database> $databases
     * @param list<SqlFunction> $functions
     * @param list<string> $unmanaged names of objects that the catalog cannot describe
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        private array $databases,
        private array $functions = [],
        public array $unmanaged = [],
    ) {
        $database = array_first(array_diff_key($databases, array_unique($this->names())));

        if ($database !== null) {
            throw new InvalidArgumentException(sprintf(
                'The catalog has two databases named "%s". Put their objects into one database, or join two catalogs with merge().',
                $database->name,
            ));
        }

        $function = array_first(array_diff_key($functions, array_unique(array_column($functions, 'name'))));

        if ($function !== null) {
            throw new InvalidArgumentException(sprintf(
                'The catalog has two functions named "%s". Remove one of them, or join two catalogs with merge(), where the second function wins.',
                $function->name,
            ));
        }
    }

    /**
     * @param CatalogShape $data
     *
     * @throws InvalidArgumentException
     */
    public static function fromArray(array $data): self
    {
        return new self(
            array_map(Database::fromArray(...), $data['databases']),
            array_map(SqlFunction::fromArray(...), $data['functions'] ?? []),
            $data['unmanaged'] ?? [],
        );
    }

    /**
     * @return list<Database>
     */
    public function all(): array
    {
        return $this->databases;
    }

    /**
     * @return list<SqlFunction>
     */
    public function functions(): array
    {
        return $this->functions;
    }

    /**
     * @throws SchemaException
     */
    public function get(string $name): Database
    {
        foreach ($this->databases as $database) {
            if ($database->name === $name) {
                return $database;
            }
        }

        throw SchemaException::databaseNotInCatalog($name, $this->names());
    }

    public function has(string $name): bool
    {
        return in_array($name, $this->names(), true);
    }

    /**
     * @throws InvalidArgumentException
     */
    public function merge(self $other): self
    {
        $databases = [];

        foreach ([...$this->databases, ...$other->databases] as $database) {
            $databases[$database->name] = array_key_exists($database->name, $databases)
                ? $databases[$database->name]->merge($database)
                : $database;
        }

        return new self(
            array_values($databases),
            array_values(array_replace(
                array_column($this->functions, null, 'name'),
                array_column($other->functions, null, 'name'),
            )),
            array_values(array_unique([...$this->unmanaged, ...$other->unmanaged])),
        );
    }

    /**
     * @return list<string>
     */
    public function names(): array
    {
        return array_map(static fn(Database $database): string => $database->name, $this->databases);
    }

    /**
     * @return CatalogShape
     */
    public function normalize(): array
    {
        return [
            'databases' => array_map(static fn(Database $database): array => $database->normalize(), $this->databases),
            'functions' => array_map(
                static fn(SqlFunction $function): array => $function->normalize(),
                $this->functions,
            ),
            'unmanaged' => $this->unmanaged,
        ];
    }
}
