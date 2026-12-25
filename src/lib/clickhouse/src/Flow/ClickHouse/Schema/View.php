<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

use Flow\ClickHouse\Sql\Identifier;
use InvalidArgumentException;

use function sprintf;
use function strlen;
use function substr;

/**
 * @type ViewShape = array{name: string, definition: string, database?: ?string}
 */
final readonly class View
{
    /**
     * @throws InvalidArgumentException
     */
    public function __construct(
        public string $name,
        public string $definition,
        public ?string $database = null,
    ) {
        Identifier::name($name);

        if ($database !== null) {
            Identifier::name($database);
        }
    }

    /**
     * @param ViewShape $data
     *
     * @throws InvalidArgumentException
     */
    public static function fromArray(array $data): self
    {
        return new self($data['name'], $data['definition'], $data['database'] ?? null);
    }

    /**
     * @return ViewShape
     */
    public function normalize(): array
    {
        return ['name' => $this->name, 'definition' => $this->definition, 'database' => $this->database];
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toDropSql(): string
    {
        return sprintf(
            'DROP VIEW %s%s',
            $this->database === null ? '' : Identifier::name($this->database) . '.',
            Identifier::name($this->name),
        );
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toDropSqlIfExists(): string
    {
        return 'DROP VIEW IF EXISTS' . substr($this->toDropSql(), strlen('DROP VIEW'));
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toSql(): string
    {
        return sprintf(
            'CREATE VIEW %s%s AS %s',
            $this->database === null ? '' : Identifier::name($this->database) . '.',
            Identifier::name($this->name),
            $this->definition,
        );
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toSqlOrReplace(): string
    {
        return 'CREATE OR REPLACE' . substr($this->toSql(), strlen('CREATE'));
    }
}
