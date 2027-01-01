<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Operators\BoundStep;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use RuntimeException;
use SensitiveParameter;

use function Flow\Types\DSL\type_integer;
use function in_array;

final readonly class ThrowingOnIdTransformer implements Transformer
{
    public function __construct(
        private int $onId,
    ) {}

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(type_integer()->assert($data['on_id'] ?? null));
    }

    public function bind(Schema $input): BoundStep
    {
        return new BoundStep($this, $input);
    }

    public function describe(): ?Description
    {
        return new Description(self::class, ['on_id' => $this->onId]);
    }

    public function transform(Rows $rows, Backend $backend): Rows
    {
        if (in_array($this->onId, $rows->reduceToArray('id'), true)) {
            throw new RuntimeException('transformer failed on id ' . $this->onId);
        }

        return $rows;
    }
}
