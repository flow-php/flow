<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Double;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Operators\BoundStep;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Operators\Transformer\Stateful;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use RuntimeException;
use SensitiveParameter;

final readonly class FailingStatefulTransformer implements Stateful, Transformer
{
    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        throw InvalidArgumentException::because('%s runs in the parent and is never described', self::class);
    }

    public function bind(Schema $input): BoundStep
    {
        return new BoundStep($this, $input);
    }

    public function describe(): ?Description
    {
        return null;
    }

    public function fresh(): static
    {
        return new self();
    }

    public function transform(Rows $rows, Backend $backend): Rows
    {
        throw new RuntimeException('parent step failed');
    }
}
