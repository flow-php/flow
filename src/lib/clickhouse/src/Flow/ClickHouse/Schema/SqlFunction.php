<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

use Flow\ClickHouse\Sql\Identifier;
use InvalidArgumentException;

use function sprintf;
use function strlen;
use function substr;

/**
 * @type SqlFunctionShape = array{name: string, expression: string}
 */
final readonly class SqlFunction
{
    /**
     * @param string $expression for example "(x, k) -> x * k"
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        public string $name,
        public string $expression,
    ) {
        Identifier::name($name);
    }

    /**
     * @param SqlFunctionShape $data
     *
     * @throws InvalidArgumentException
     */
    public static function fromArray(array $data): self
    {
        return new self($data['name'], $data['expression']);
    }

    /**
     * @return SqlFunctionShape
     */
    public function normalize(): array
    {
        return ['name' => $this->name, 'expression' => $this->expression];
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toDropSql(): string
    {
        return 'DROP FUNCTION ' . Identifier::name($this->name);
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toDropSqlIfExists(): string
    {
        return 'DROP FUNCTION IF EXISTS' . substr($this->toDropSql(), strlen('DROP FUNCTION'));
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toSql(): string
    {
        return sprintf('CREATE FUNCTION %s AS %s', Identifier::name($this->name), $this->expression);
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toSqlOrReplace(): string
    {
        return 'CREATE OR REPLACE' . substr($this->toSql(), strlen('CREATE'));
    }
}
