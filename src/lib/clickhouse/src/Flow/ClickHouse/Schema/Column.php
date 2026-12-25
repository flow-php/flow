<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

use Flow\ClickHouse\Sql\Identifier;
use Flow\ClickHouse\Sql\StringLiteral;
use InvalidArgumentException;

use function sprintf;

/**
 * @type ColumnShape = array{name: string, type: string, default_kind?: ?string, default_expression?: ?string, comment?: ?string, codec?: ?string, ttl?: ?string, position?: ?int}
 */
final readonly class Column
{
    public ?string $comment;

    /**
     * @param null|string $codec without CODEC, for example "Delta, ZSTD"
     * @param null|int $position the place in the table, only set for a column that is read from the server
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        public string $name,
        public string $type,
        public ?DefaultKind $defaultKind = null,
        public ?string $defaultExpression = null,
        ?string $comment = null,
        public ?string $codec = null,
        public ?string $ttl = null,
        public ?int $position = null,
    ) {
        Identifier::name($name);

        $this->comment = $comment === '' ? null : $comment;

        if ($defaultKind === null && $defaultExpression !== null) {
            throw new InvalidArgumentException(sprintf(
                'Column "%s" has the default expression "%s" without a kind. Pass a DefaultKind, for example DefaultKind::DEFAULT.',
                $name,
                $defaultExpression,
            ));
        }

        if (
            $defaultKind !== null
            && $defaultKind !== DefaultKind::EPHEMERAL
            && ($defaultExpression === null || $defaultExpression === '')
        ) {
            throw new InvalidArgumentException(sprintf(
                'Column "%s" is %s and has no expression. Only EPHEMERAL works without one.',
                $name,
                $defaultKind->value,
            ));
        }
    }

    /**
     * @param ColumnShape $data
     *
     * @throws InvalidArgumentException
     */
    public static function fromArray(array $data): self
    {
        $defaultKind = $data['default_kind'] ?? null;

        return new self(
            name: $data['name'],
            type: $data['type'],
            defaultKind: $defaultKind === null ? null : DefaultKind::from($defaultKind),
            defaultExpression: $data['default_expression'] ?? null,
            comment: $data['comment'] ?? null,
            codec: $data['codec'] ?? null,
            ttl: $data['ttl'] ?? null,
            position: $data['position'] ?? null,
        );
    }

    public function isEqual(self $other): bool
    {
        return (
            $this->name === $other->name
            && $this->type === $other->type
            && $this->defaultKind === $other->defaultKind
            && $this->defaultExpression === $other->defaultExpression
            && $this->comment === $other->comment
            && $this->codec === $other->codec
            && $this->ttl === $other->ttl
        );
    }

    /**
     * @return ColumnShape
     */
    public function normalize(): array
    {
        return [
            'name' => $this->name,
            'type' => $this->type,
            'default_kind' => $this->defaultKind?->value,
            'default_expression' => $this->defaultExpression,
            'comment' => $this->comment,
            'codec' => $this->codec,
            'ttl' => $this->ttl,
            'position' => $this->position,
        ];
    }

    /**
     * @throws InvalidArgumentException
     */
    public function toSql(): string
    {
        $sql = Identifier::name($this->name) . ' ' . $this->type;

        if ($this->defaultKind !== null) {
            $sql .= ' ' . $this->defaultKind->value;
        }

        if ($this->defaultExpression !== null) {
            $sql .= ' ' . $this->defaultExpression;
        }

        if ($this->comment !== null) {
            $sql .= ' COMMENT ' . StringLiteral::of($this->comment);
        }

        if ($this->codec !== null) {
            $sql .= ' CODEC(' . $this->codec . ')';
        }

        if ($this->ttl !== null) {
            $sql .= ' TTL ' . $this->ttl;
        }

        return $sql;
    }

    /**
     * @throws InvalidArgumentException
     */
    public function withDefault(?DefaultKind $kind, ?string $expression): self
    {
        return new self(
            $this->name,
            $this->type,
            $kind,
            $expression,
            $this->comment,
            $this->codec,
            $this->ttl,
            $this->position,
        );
    }
}
