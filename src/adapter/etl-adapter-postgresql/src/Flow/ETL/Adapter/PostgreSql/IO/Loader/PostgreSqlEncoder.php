<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\IO\Loader;

use Flow\ETL\Values\Column\Column;
use Flow\ETL\Values\Column\TextValues;
use Flow\ETL\Values\Rows;
use Flow\Types\Type;
use Flow\Types\Type\Logical\DateType;
use Flow\Types\Type\Logical\ListType;

use function Flow\Types\DSL\type_bare;

final readonly class PostgreSqlEncoder
{
    public function __construct(
        private TextValues $text = new TextValues(),
    ) {}

    /**
     * @param Type<mixed> $type
     *
     * @return list<mixed>
     */
    public function column(Type $type, Column $column): array
    {
        // bound as a datetime, a date in a text column would be stored with a time
        return $this->holdsDates($type)
            ? $this->text->of($type, $column->physicals())
            : $this->text->bindable($type, $column);
    }

    /**
     * Every column's values, in schema order, as `column()` gives them.
     *
     * @return array<string, list<mixed>>
     */
    public function columns(Rows $rows): array
    {
        $columns = [];

        foreach ($rows->schema()->definitions() as $definition) {
            $name = $definition->name();
            $columns[$name] = $this->column($definition->type(), $rows->column($name));
        }

        return $columns;
    }

    /**
     * @return list<array<string, mixed>>
     */
    public function encode(Rows $rows): array
    {
        $columns = $this->columns($rows);
        $encoded = [];

        for ($i = 0, $count = $rows->count(); $i < $count; $i++) {
            $row = [];

            foreach ($columns as $name => $column) {
                $row[$name] = $column[$i];
            }

            $encoded[] = $row;
        }

        return $encoded;
    }

    /**
     * @param Type<mixed> $type
     */
    private function holdsDates(Type $type): bool
    {
        $bare = type_bare($type);

        return $bare instanceof DateType || $bare instanceof ListType && $this->holdsDates($bare->element());
    }
}
