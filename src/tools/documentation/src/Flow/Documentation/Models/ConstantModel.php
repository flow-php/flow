<?php

declare(strict_types=1);

namespace Flow\Documentation\Models;

use PhpParser\Node\Expr;
use PhpParser\PrettyPrinter\Standard;
use Roave\BetterReflection\Reflection\ReflectionClassConstant;
use Roave\BetterReflection\Reflection\ReflectionEnumCase;

final readonly class ConstantModel
{
    public function __construct(
        public string $name,
        public ?string $value,
    ) {}

    public static function fromReflection(ReflectionClassConstant $reflectionConstant): self
    {
        return new self($reflectionConstant->getName(), self::sourceText($reflectionConstant->getValueExpression()));
    }

    public static function fromEnumCase(ReflectionEnumCase $reflectionCase): self
    {
        return new self(
            $reflectionCase->getName(),
            $reflectionCase->hasValueExpression() ? self::sourceText($reflectionCase->getValueExpression()) : null,
        );
    }

    /**
     * @return array{name: string, value: ?string}
     */
    public function normalize(): array
    {
        return ['name' => $this->name, 'value' => $this->value];
    }

    private static function sourceText(Expr $expression): string
    {
        return new Standard()->prettyPrintExpr($expression);
    }
}
