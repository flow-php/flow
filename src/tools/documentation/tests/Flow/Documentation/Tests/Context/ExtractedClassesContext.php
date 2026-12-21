<?php

declare(strict_types=1);

namespace Flow\Documentation\Tests\Context;

use Flow\Documentation\ClassesExtractor;
use Flow\Documentation\Models\ClassModel;
use Flow\Documentation\Models\ConstantModel;
use Flow\Documentation\Models\MethodModel;
use Flow\Documentation\Models\PropertyModel;
use Roave\BetterReflection\BetterReflection;
use Roave\BetterReflection\Reflector\DefaultReflector;
use Roave\BetterReflection\SourceLocator\SourceStubber\PhpStormStubsSourceStubber;
use Roave\BetterReflection\SourceLocator\Type\AggregateSourceLocator;
use Roave\BetterReflection\SourceLocator\Type\AutoloadSourceLocator;
use Roave\BetterReflection\SourceLocator\Type\PhpInternalSourceLocator;

use function array_map;
use function dirname;
use function Flow\Types\DSL\type_array;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;
use function iterator_to_array;
use function ksort;

final class ExtractedClassesContext
{
    /**
     * @param list<string> $roots
     * @param list<string> $phpExtensions
     * @param list<string> $excludedNamespaces
     *
     * @return array<string, ClassModel>
     */
    public function extract(array $roots, array $phpExtensions = [], array $excludedNamespaces = []): array
    {
        $classes = [];

        foreach ($this->extractor($phpExtensions, $excludedNamespaces)->extract($roots) as $class) {
            $classes[$class->name] = $class;
        }

        ksort($classes);

        return $classes;
    }

    /**
     * @param list<string> $roots
     *
     * @return array<string, string>
     */
    public function unresolvedSupertypes(array $roots): array
    {
        $extraction = $this->extractor([], [])->extract($roots);
        iterator_to_array($extraction, false);

        return $extraction->getReturn();
    }

    /**
     * @param list<string> $excludedNamespaces
     *
     * @return list<string>
     */
    public function typesUnderDoubles(array $excludedNamespaces = []): array
    {
        return $this->extractor([], $excludedNamespaces)->typesUnder([dirname(__DIR__) . '/Double/Api']);
    }

    /**
     * @param list<string> $phpExtensions
     * @param list<string> $excludedNamespaces
     */
    public function extractor(array $phpExtensions, array $excludedNamespaces): ClassesExtractor
    {
        $betterReflection = new BetterReflection();

        return new ClassesExtractor(
            dirname(__DIR__) . '/',
            new DefaultReflector(new AggregateSourceLocator([
                new AutoloadSourceLocator($betterReflection->astLocator(), $betterReflection->phpParser()),
                new PhpInternalSourceLocator(
                    $betterReflection->astLocator(),
                    new PhpStormStubsSourceStubber($betterReflection->phpParser(), 80500),
                ),
            ])),
            $phpExtensions,
            $excludedNamespaces,
        );
    }

    /**
     * @return list<string>
     */
    public function methodNames(ClassModel $class): array
    {
        return array_map(static fn(MethodModel $method): string => $method->name, $class->methods);
    }

    /**
     * @return array{kind: string, abstract: bool, final: bool, readonly: bool, line: ?int}
     */
    public function kindAndModifiers(ClassModel $class): array
    {
        return [
            'kind' => $class->kind,
            'abstract' => $class->abstract,
            'final' => $class->final,
            'readonly' => $class->readonly,
            'line' => $class->line,
        ];
    }

    /**
     * @return list<string>
     */
    public function normalizedIds(ClassModel $class): array
    {
        $normalized = $class->normalize();
        $ids = [$normalized['id']];

        foreach (['methods', 'static_methods', 'properties', 'constants', 'cases'] as $members) {
            foreach (type_list(type_array())->assert($normalized[$members]) as $member) {
                $ids[] = $member['id'];
            }
        }

        return type_list(type_string())->assert($ids);
    }

    /**
     * @return list<array{name: string, value: ?string}>
     */
    public function normalizedConstants(ClassModel $class): array
    {
        return array_map(static fn(ConstantModel $constant): array => $constant->normalize(), $class->constants);
    }

    /**
     * @return list<array{name: string, value: ?string}>
     */
    public function normalizedCases(ClassModel $class): array
    {
        return array_map(static fn(ConstantModel $case): array => $case->normalize(), $class->cases);
    }

    /**
     * @return list<array<string, mixed>>
     */
    public function normalizedProperties(ClassModel $class): array
    {
        return array_map(static fn(PropertyModel $property): array => $property->normalize(), $class->properties);
    }

    /**
     * @return list<array{name: string, line: ?int, abstract: bool, final: bool}>
     */
    public function methodLinesAndModifiers(ClassModel $class): array
    {
        return array_map(static fn(MethodModel $method): array => [
            'name' => $method->name,
            'line' => $method->line,
            'abstract' => $method->abstract,
            'final' => $method->final,
        ], $class->methods);
    }

    /**
     * @return list<string>
     */
    public function staticMethodNames(ClassModel $class): array
    {
        return array_map(static fn(MethodModel $method): string => $method->name, $class->staticMethods);
    }
}
