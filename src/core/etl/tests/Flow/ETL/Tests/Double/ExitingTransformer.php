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
use SensitiveParameter;

use function fwrite;

use const STDERR;

// Only for a process launcher: in-process, its exit() would end the test run.
final readonly class ExitingTransformer implements Transformer
{
    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self();
    }

    public function bind(Schema $input): BoundStep
    {
        return new BoundStep($this, $input);
    }

    public function describe(): ?Description
    {
        return new Description(self::class, []);
    }

    public function transform(Rows $rows, Backend $backend): Rows
    {
        fwrite(STDERR, 'worker gave up');

        exit(3);
    }
}
