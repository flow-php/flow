<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Operators\BoundStep;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Operators\Transformer\Stateful;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Flow\ETL\Values\Schema\Definition\IntegerDefinition;
use SensitiveParameter;

use function Flow\Types\DSL\type_string;
use function range;

final class RunningCountTransformer implements Stateful, Transformer
{
    private int $seen = 0;

    public function __construct(
        private readonly string $column,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(type_string()->assert($data['column'] ?? null));
    }

    public function bind(Schema $input): BoundStep
    {
        return new BoundStep($this, $input->add(new IntegerDefinition($this->column)));
    }

    public function describe(): ?Description
    {
        return new Description(self::class, ['column' => $this->column]);
    }

    public function fresh(): static
    {
        return new self($this->column);
    }

    public function transform(Rows $rows, Backend $backend): Rows
    {
        $builder = $backend->builder(new IntegerDefinition($this->column));

        if ($rows->count() > 0) {
            $builder->appendMany(range($this->seen + 1, $this->seen + $rows->count()));
            $this->seen += $rows->count();
        }

        return $rows->withColumns($rows->schema()->add(new IntegerDefinition($this->column)), [
            $this->column => $builder->finish(),
        ]);
    }
}
