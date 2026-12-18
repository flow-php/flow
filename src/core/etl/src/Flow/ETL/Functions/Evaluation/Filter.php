<?php

declare(strict_types=1);

namespace Flow\ETL\Functions\Evaluation;

use Flow\ETL\Foundation\Describe\Describable;
use Flow\ETL\Foundation\Describe\Description;
use Flow\ETL\Foundation\Describe\Rebuild;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Functions\Between;
use Flow\ETL\Functions\Comparison;
use Flow\ETL\Functions\Conjuncts;
use Flow\ETL\Functions\IsIn;
use Flow\ETL\Functions\IsNotNull;
use Flow\ETL\Functions\IsNull;
use Flow\ETL\Functions\Literal;
use Flow\ETL\Functions\Not;
use Flow\ETL\Functions\Reference\Reference;
use Flow\ETL\Functions\ReferenceResolver;
use Flow\ETL\Functions\ScalarFunction;
use Flow\ETL\Values\Column\Backend;
use Flow\ETL\Values\Rows;
use Flow\ETL\Values\Schema;
use Flow\Types\Type\Comparison\Operator;
use SensitiveParameter;

use function array_keys;
use function array_values;
use function count;
use function Flow\Types\DSL\type_boolean;
use function range;

final readonly class Filter implements Describable
{
    /**
     * @param list<ScalarFunction> $predicates resolved against the bound schema
     */
    private function __construct(
        private array $predicates,
    ) {}

    /**
     * @throws InvalidArgumentException
     */
    public static function bind(Schema $schema, ScalarFunction ...$predicates): self
    {
        $resolver = new ReferenceResolver();
        $conjuncts = new Conjuncts();
        $resolved = [];

        foreach ($predicates as $predicate) {
            // a row an All keeps is TRUE for every conjunct, and each conjunct alone evaluates natively, an All does not
            foreach ($conjuncts->of($resolver->bind($predicate, $schema, 'filter', type_boolean())) as $conjunct) {
                $resolved[] = $conjunct;
            }
        }

        return new self($resolved);
    }

    public static function fromDescription(#[SensitiveParameter] array $data, Rebuild $rebuild): static
    {
        return new self(array_values($rebuild->all($data['predicates'] ?? null, ScalarFunction::class)));
    }

    public function describe(): ?Description
    {
        return Description::compose(self::class, ['predicates' => $this->predicates]);
    }

    /**
     * $input with each column made not nullable when a predicate cannot be TRUE for a null in it.
     */
    public function narrow(Schema $input): Schema
    {
        $narrowed = $input;

        foreach ($this->predicates as $predicate) {
            $operands = match (true) {
                $predicate instanceof IsNotNull, $predicate instanceof Between => [$predicate->children()[0]],
                $predicate instanceof Not && $predicate->children()[0] instanceof IsNull => [
                    $predicate->children()[0]->children()[0],
                ],
                $predicate instanceof IsIn => [$predicate->children()[1]],
                $predicate instanceof Comparison => self::nullRejectingOperands($predicate),
                default => [],
            };

            foreach ($operands as $operand) {
                if (!$operand instanceof Reference) {
                    continue;
                }

                $definition = $narrowed->findDefinition($operand->name());

                if ($definition !== null && $definition->isNullable()) {
                    $narrowed = $narrowed->replace($operand->name(), $definition->makeNullable(false));
                }
            }
        }

        return $narrowed;
    }

    /**
     * The rows every predicate is TRUE for, in order; a source may have applied the ones it answers before.
     */
    public function filter(Rows $rows, Backend $backend): Rows
    {
        if ($this->predicates === []) {
            return $rows;
        }

        $kept = $rows->isEmpty() ? [] : range(0, $rows->count() - 1);

        foreach ($this->predicates as $predicate) {
            if ($kept === []) {
                break;
            }

            $truths = array_keys(new Selection($kept)->truths($predicate, $rows, $backend), true, true);

            if (count($kept) === $rows->count()) {
                $kept = $truths;

                continue;
            }

            $next = [];

            foreach ($truths as $row) {
                $next[] = $kept[$row];
            }

            $kept = $next;
        }

        return count($kept) === $rows->count() ? $rows : $rows->gather($kept);
    }

    /**
     * @return list<ScalarFunction>
     */
    private static function nullRejectingOperands(Comparison $comparison): array
    {
        [$left, $right] = $comparison->children();

        return match ($comparison->operator) {
            // null === null is TRUE and null === 5 is FALSE: only a non-null literal on the other side rejects null
            Operator::IDENTICAL => [
                ...(self::isLiteral($right, nullValue: false) ? [$left] : []),
                ...(self::isLiteral($left, nullValue: false) ? [$right] : []),
            ],
            Operator::NOT_IDENTICAL => [
                ...(self::isLiteral($right, nullValue: true) ? [$left] : []),
                ...(self::isLiteral($left, nullValue: true) ? [$right] : []),
            ],
            default => [$left, $right],
        };
    }

    private static function isLiteral(ScalarFunction $function, bool $nullValue): bool
    {
        return $function instanceof Literal && ($function->value() === null) === $nullValue;
    }
}
