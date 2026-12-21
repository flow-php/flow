<?php

declare(strict_types=1);

namespace Flow\Documentation;

use Flow\Documentation\Models\ClassModel;
use Flow\Documentation\Models\ConstantModel;
use Flow\Documentation\Models\MethodModel;
use Flow\Documentation\Models\PropertyModel;
use Generator;
use ReflectionClassConstant;
use ReflectionMethod;
use ReflectionProperty;
use Roave\BetterReflection\BetterReflection;
use Roave\BetterReflection\Reflection\ReflectionEnum;
use Roave\BetterReflection\Reflector\DefaultReflector;
use Roave\BetterReflection\Reflector\Exception\IdentifierNotFound;
use Roave\BetterReflection\Reflector\Reflector;
use Roave\BetterReflection\SourceLocator\Type\DirectoriesSourceLocator;

use function array_filter;
use function array_key_exists;
use function array_map;
use function array_merge;
use function array_pop;
use function array_values;
use function base64_encode;
use function in_array;
use function ltrim;
use function realpath;
use function sort;
use function str_contains;
use function str_replace;
use function str_starts_with;

final readonly class ClassesExtractor
{
    private const array PUBLIC_CONTRACT_MAGIC_METHODS = ['__construct', '__invoke'];

    /**
     * @param list<string> $phpExtensions
     * @param list<string> $excludedNamespaces
     */
    public function __construct(
        private string $repositoryRootPath,
        private Reflector $reflector,
        private array $phpExtensions = [],
        private array $excludedNamespaces = [],
    ) {}

    /**
     * @param list<string> $roots
     *
     * @return \Generator<int, ClassModel, mixed, array<string, string>>
     */
    public function extract(array $roots): Generator
    {
        $queue = $roots;
        $extracted = [];
        $unresolvedSupertypes = [];

        while ($queue !== []) {
            $className = array_pop($queue);

            if (array_key_exists($className, $extracted) || !$this->isExtractedType($className)) {
                continue;
            }

            $extracted[$className] = true;
            $reflectionClass = $this->reflector->reflectClass($className);
            $parentClassName = $reflectionClass->getParentClassName();

            try {
                $supertypes = array_values(array_filter(
                    array_merge(
                        $parentClassName !== null ? [$parentClassName] : [],
                        $reflectionClass->getInterfaceNames(),
                        $reflectionClass->getTraitNames(),
                    ),
                    $this->isExtractedType(...),
                ));
                $reflectionMethods = $reflectionClass->getMethods(ReflectionMethod::IS_PUBLIC);
                $reflectionConstants = $reflectionClass->getConstants(ReflectionClassConstant::IS_PUBLIC);
            } catch (IdentifierNotFound $unresolved) {
                $unresolvedSupertypes[$className] = $unresolved->getIdentifier()->getName();
                $supertypes = array_merge(
                    $parentClassName !== null ? [$parentClassName] : [],
                    $reflectionClass->getInterfaceClassNames(),
                    $reflectionClass->getTraitClassNames(),
                );
                $reflectionMethods = $reflectionClass->getImmediateMethods(ReflectionMethod::IS_PUBLIC);
                $reflectionConstants = $reflectionClass->getImmediateConstants(ReflectionClassConstant::IS_PUBLIC);
            }

            $queue = array_merge($queue, $supertypes);
            $methods = [];
            $staticMethods = [];
            $inheritedMethods = [];

            foreach ($reflectionMethods as $reflectionMethod) {
                if (
                    str_starts_with($reflectionMethod->getName(), '__')
                    && !in_array($reflectionMethod->getName(), self::PUBLIC_CONTRACT_MAGIC_METHODS, true)
                ) {
                    continue;
                }

                // Trait methods report the using class as declaring class; only the file tells them apart.
                if (
                    $reflectionMethod->getDeclaringClass()->getName() !== $className
                    || $reflectionMethod->getFileName() !== $reflectionClass->getFileName()
                ) {
                    $declaringClass = $reflectionMethod->getDeclaringClass()->getName() !== $className
                        ? $reflectionMethod->getDeclaringClass()->getName()
                        : $reflectionMethod->getImplementingClass()->getName();

                    // Implicit enum methods (cases, from, tryFrom) have no file and belong to the type itself.
                    if ($declaringClass !== $className && $this->isExtractedType($declaringClass)) {
                        $inheritedMethods[] = [
                            'name' => $reflectionMethod->getName(),
                            'declaring_class' => $declaringClass,
                        ];
                    }

                    continue;
                }

                $method = MethodModel::fromReflection($reflectionMethod);

                foreach ($method->referencedTypes() as $type) {
                    if ($type->namespace !== null) {
                        $queue[] = ltrim($type->namespace . '\\' . $type->name, '\\');
                    }
                }

                if ($reflectionMethod->isStatic()) {
                    $staticMethods[] = $method;
                } else {
                    $methods[] = $method;
                }
            }

            $constants = [];

            foreach ($reflectionConstants as $reflectionConstant) {
                if ($reflectionConstant->getDeclaringClass()->getName() === $className) {
                    $constants[] = ConstantModel::fromReflection($reflectionConstant);
                }
            }

            $fileName = $reflectionClass->getFileName();
            $docComment = $reflectionClass->getDocComment();

            yield new ClassModel(
                $className,
                $fileName !== null ? $this->relativePath($fileName) : '',
                match (true) {
                    $reflectionClass->isInterface() => 'interface',
                    $reflectionClass->isTrait() => 'trait',
                    $reflectionClass->isEnum() => 'enum',
                    default => 'class',
                },
                $reflectionClass->isAbstract(),
                $reflectionClass->isFinal(),
                $reflectionClass->isReadOnly(),
                $parentClassName,
                $reflectionClass->getInterfaceClassNames(),
                $reflectionClass->getTraitClassNames(),
                $reflectionClass->isInternal() ? null : $reflectionClass->getStartLine(),
                $methods,
                $staticMethods,
                // Enums cannot declare properties; name and value are implicit.
                $reflectionClass instanceof ReflectionEnum
                    ? []
                    : array_values(array_map(
                        PropertyModel::fromReflection(...),
                        $reflectionClass->getImmediateProperties(ReflectionProperty::IS_PUBLIC),
                    )),
                $constants,
                $reflectionClass instanceof ReflectionEnum
                    ? array_values(array_map(ConstantModel::fromEnumCase(...), $reflectionClass->getCases()))
                    : [],
                $inheritedMethods,
                $docComment !== null ? base64_encode($docComment) : null,
            );
        }

        return $unresolvedSupertypes;
    }

    /**
     * @param list<string> $directories
     *
     * @return list<string>
     */
    public function typesUnder(array $directories): array
    {
        $types = [];
        $reflector = new DefaultReflector(
            new DirectoriesSourceLocator($directories, new BetterReflection()->astLocator()),
        );

        foreach ($reflector->reflectAllClasses() as $reflectionClass) {
            if (!$reflectionClass->isAnonymous() && !$this->isExcluded($reflectionClass->getName())) {
                $types[] = $reflectionClass->getName();
            }
        }

        sort($types);

        return $types;
    }

    private function isExcluded(string $className): bool
    {
        foreach ($this->excludedNamespaces as $excludedNamespace) {
            if (str_starts_with($className, $excludedNamespace)) {
                return true;
            }
        }

        return false;
    }

    private function isExtractedType(string $className): bool
    {
        if ($this->isExcluded($className)) {
            return false;
        }

        try {
            $reflectionClass = $this->reflector->reflectClass($className);
        } catch (IdentifierNotFound) {
            return false;
        }

        if ($reflectionClass->isInternal()) {
            return in_array($reflectionClass->getExtensionName(), $this->phpExtensions, true);
        }

        $fileName = $reflectionClass->getFileName();

        return (
            $fileName !== null
            && str_starts_with((string) realpath($fileName), $this->repositoryRootPath)
            && !str_contains($this->relativePath($fileName), 'vendor/')
        );
    }

    private function relativePath(string $fileName): string
    {
        return ltrim(str_replace($this->repositoryRootPath, '', (string) realpath($fileName)), '/');
    }
}
