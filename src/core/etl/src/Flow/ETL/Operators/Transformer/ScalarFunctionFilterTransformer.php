<?php

declare(strict_types=1);

namespace Flow\ETL\Operators\Transformer;

use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\Evaluation\Filter;
use Flow\ETL\Functions\ScalarFunction;
use Flow\ETL\Operators\BoundStep;
use Flow\ETL\Operators\Transformer;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use SensitiveParameter;

use function Flow\Types\DSL\type_array;

final readonly class ScalarFunctionFilterTransformer implements Transformer
{
    /**
     * @param null|Filter $filter the predicate bound to the input schema; only bind() sets it
     * @param null|Schema $output the input schema with the columns the predicate proves not null; null when none
     */
    public function __construct(
        public ScalarFunction $function,
        private ?Filter $filter = null,
        private ?Schema $output = null,
    ) {}

    /**
     * @throws InvalidArgumentException
     */
    public function bind(Schema $input): BoundStep
    {
        $filter = Filter::bind($input, $this->function);
        $narrowed = $filter->narrow($input);

        return new BoundStep(
            new self($this->function, $filter, $narrowed->isSame($input) ? null : $narrowed),
            $narrowed,
        );
    }

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(
            $rebuild->of($data['function'] ?? null, ScalarFunction::class),
            ($data['filter'] ?? null) === null ? null : $rebuild->of($data['filter'], Filter::class),
            ($data['output'] ?? null) === null ? null : Schema::fromArray(type_array()->assert($data['output'])),
        );
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, [
            'function' => $this->function,
            'filter' => $this->filter,
            'output' => $this->output?->normalize(),
        ]);
    }

    public function transform(Rows $rows, Backend $backend): Rows
    {
        $kept = ($this->filter ?? Filter::bind($rows->schema(), $this->function))->filter($rows, $backend);

        return $this->output === null ? $kept : $kept->matchTo($this->output, $backend);
    }
}
