<?php

declare(strict_types=1);

namespace Flow\Documentation\Tests\Unit;

use ArrayIterator;
use DateInterval;
use DateTime;
use DateTimeImmutable;
use DateTimeInterface;
use DateTimeZone;
use Flow\Documentation\Models\MethodModel;
use Flow\Documentation\Tests\Context\ExtractedClassesContext;
use Flow\Documentation\Tests\Double\Api\AnonymousStepFactory;
use Flow\Documentation\Tests\Double\Api\BaseStep;
use Flow\Documentation\Tests\Double\Api\Chain;
use Flow\Documentation\Tests\Double\Api\Describable;
use Flow\Documentation\Tests\Double\Api\Mode;
use Flow\Documentation\Tests\Double\Api\Option;
use Flow\Documentation\Tests\Double\Api\Pipeline;
use Flow\Documentation\Tests\Double\Api\Step;
use Flow\Documentation\Tests\Double\Shape\Callback;
use Flow\Documentation\Tests\Double\Shape\NamedCallback;
use Flow\Documentation\Tests\Double\Shape\SaveMode;
use Flow\Documentation\Tests\Double\Shape\Settings;
use Flow\Documentation\Tests\Double\Shape\Task;
use Flow\Documentation\Tests\Double\Unresolvable\UnresolvableStep;
use PHPUnit\Framework\TestCase;
use Stringable;

use function array_column;
use function array_filter;
use function array_keys;
use function array_map;
use function array_values;

final class ClassesExtractorTest extends TestCase
{
    private ExtractedClassesContext $context;

    protected function setUp(): void
    {
        $this->context = new ExtractedClassesContext();
    }

    public function test_follows_return_parameter_and_supertypes_within_the_repository(): void
    {
        $classes = $this->context->extract([Pipeline::class]);

        static::assertSame(
            [
                BaseStep::class,
                Chain::class,
                Describable::class,
                Mode::class,
                Option::class,
                Pipeline::class,
                Step::class,
            ],
            array_keys($classes),
        );
    }

    public function test_parent_interfaces_and_traits_are_separate(): void
    {
        $classes = $this->context->extract([Pipeline::class]);

        static::assertNull($classes[Pipeline::class]->parent);
        static::assertSame([Describable::class, Stringable::class], $classes[Pipeline::class]->interfaces);
        static::assertSame([Chain::class], $classes[Pipeline::class]->traits);
        static::assertSame(BaseStep::class, $classes[Step::class]->parent);
        static::assertSame([], $classes[Step::class]->interfaces);
    }

    public function test_kind_and_modifiers_of_each_type_kind(): void
    {
        $classes = $this->context->extract([Settings::class, Task::class, Pipeline::class]);

        static::assertSame(
            ['kind' => 'class', 'abstract' => false, 'final' => true, 'readonly' => true, 'line' => 7],
            $this->context->kindAndModifiers($classes[Settings::class]),
        );
        static::assertSame(
            ['kind' => 'class', 'abstract' => true, 'final' => false, 'readonly' => false, 'line' => 7],
            $this->context->kindAndModifiers($classes[Task::class]),
        );
        static::assertSame('interface', $classes[Describable::class]->kind);
        static::assertSame('trait', $classes[Chain::class]->kind);
        static::assertSame('enum', $classes[Mode::class]->kind);
    }

    public function test_enum_cases_carry_values(): void
    {
        $classes = $this->context->extract([SaveMode::class, Mode::class]);

        static::assertSame(
            [['name' => 'Append', 'value' => "'append'"], ['name' => 'Overwrite', 'value' => "'overwrite'"]],
            $this->context->normalizedCases($classes[SaveMode::class]),
        );
        static::assertSame(
            [['name' => 'FAST', 'value' => null], ['name' => 'SAFE', 'value' => null]],
            $this->context->normalizedCases($classes[Mode::class]),
        );
        static::assertSame([], $classes[SaveMode::class]->constants);
    }

    public function test_type_and_members_carry_fqsen_ids(): void
    {
        $classes = $this->context->extract([Pipeline::class, Settings::class, SaveMode::class]);

        static::assertSame(
            [
                '\\' . Pipeline::class,
                ...array_map(static fn(string $member): string => '\\' . Pipeline::class . '::' . $member, [
                    ...array_map(static fn(string $name): string => $name . '()', [
                        ...$this->context->methodNames($classes[Pipeline::class]),
                        ...$this->context->staticMethodNames($classes[Pipeline::class]),
                    ]),
                    'NAME',
                ]),
            ],
            $this->context->normalizedIds($classes[Pipeline::class]),
        );
        static::assertContains(
            '\\' . Settings::class . '::$name',
            $this->context->normalizedIds($classes[Settings::class]),
        );
        static::assertSame(
            ['\\' . SaveMode::class, '\\' . SaveMode::class . '::Append', '\\' . SaveMode::class . '::Overwrite'],
            $this->context->normalizedIds($classes[SaveMode::class]),
        );
    }

    public function test_enum_does_not_list_its_implicit_methods_as_inherited(): void
    {
        $classes = $this->context->extract([SaveMode::class, Mode::class]);

        static::assertSame([], $classes[SaveMode::class]->inheritedMethods);
        static::assertSame([], $classes[Mode::class]->inheritedMethods);
    }

    public function test_enum_does_not_list_its_implicit_properties(): void
    {
        $classes = $this->context->extract([SaveMode::class, Mode::class]);

        static::assertSame([], $classes[SaveMode::class]->properties);
        static::assertSame([], $classes[Mode::class]->properties);
    }

    public function test_public_constructor_and_invoke_are_extracted_and_other_magic_methods_are_not(): void
    {
        static::assertSame(
            ['__construct', '__invoke'],
            array_column(
                $this->context->methodLinesAndModifiers($this->context->extract([Callback::class])[Callback::class]),
                'name',
            ),
        );
    }

    public function test_inherited_constructor_and_invoke_name_their_declaring_class(): void
    {
        static::assertSame(
            [
                ['name' => '__construct', 'declaring_class' => Callback::class],
                ['name' => '__invoke', 'declaring_class' => Callback::class],
            ],
            $this->context->extract([NamedCallback::class, Callback::class])[NamedCallback::class]->inheritedMethods,
        );
    }

    public function test_public_promoted_readonly_property_is_extracted(): void
    {
        static::assertSame(
            [
                [
                    'name' => 'name',
                    'type' => [[
                        'name' => 'string',
                        'namespace' => null,
                        'is_nullable' => false,
                        'is_variadic' => false,
                    ]],
                    'readonly' => true,
                    'static' => false,
                    'doc_comment' => null,
                ],
            ],
            $this->context->normalizedProperties($this->context->extract([Settings::class])[Settings::class]),
        );
    }

    public function test_normalized_type_carries_every_field_the_site_reads(): void
    {
        static::assertSame(
            [
                'id' => '\\' . Step::class,
                'name' => Step::class,
                'repository_path' => 'Double/Api/Step.php',
                'kind' => 'class',
                'abstract' => false,
                'final' => true,
                'readonly' => false,
                'parent' => BaseStep::class,
                'interfaces' => [],
                'traits' => [],
                'line' => 7,
                'methods' => [
                    [
                        'id' => '\\' . Step::class . '::next()',
                        'name' => 'next',
                        'parameters' => [],
                        'return_type' => [[
                            'name' => 'Pipeline',
                            'namespace' => 'Flow\Documentation\Tests\Double\Api',
                            'is_nullable' => false,
                            'is_variadic' => false,
                        ]],
                        'doc_comment' => null,
                        'line' => 9,
                        'abstract' => false,
                        'final' => false,
                    ],
                ],
                'static_methods' => [],
                'properties' => [],
                'constants' => [],
                'cases' => [],
                'inherited_methods' => [['name' => 'base', 'declaring_class' => BaseStep::class]],
                'doc_comment' => null,
            ],
            $this->context->extract([Step::class])[Step::class]->normalize(),
        );
    }

    public function test_inherited_public_method_names_declaring_class(): void
    {
        $classes = $this->context->extract([Pipeline::class]);

        static::assertSame(
            [['name' => 'base', 'declaring_class' => BaseStep::class]],
            $classes[Step::class]->inheritedMethods,
        );
        static::assertSame(
            [['name' => 'chained', 'declaring_class' => Chain::class]],
            $classes[Pipeline::class]->inheritedMethods,
        );
    }

    public function test_method_line_and_modifiers(): void
    {
        static::assertSame(
            [
                ['name' => 'run', 'line' => 9, 'abstract' => true, 'final' => false],
                ['name' => 'name', 'line' => 11, 'abstract' => false, 'final' => true],
            ],
            $this->context->methodLinesAndModifiers($this->context->extract([Task::class])[Task::class]),
        );
    }

    public function test_keeps_only_public_instance_methods_declared_in_the_type(): void
    {
        $classes = $this->context->extract([Pipeline::class]);

        static::assertSame(
            ['describe', 'step', 'untyped', 'configure'],
            $this->context->methodNames($classes[Pipeline::class]),
        );
        static::assertSame(['chained'], $this->context->methodNames($classes[Chain::class]));
        static::assertSame(['next'], $this->context->methodNames($classes[Step::class]));
        static::assertSame(['base'], $this->context->methodNames($classes[BaseStep::class]));
    }

    public function test_keeps_public_static_methods_apart_from_instance_methods(): void
    {
        $classes = $this->context->extract([Pipeline::class]);

        static::assertSame(['create', 'inMode'], $this->context->staticMethodNames($classes[Pipeline::class]));
    }

    public function test_keeps_public_constants_with_their_source_values(): void
    {
        $classes = $this->context->extract([Pipeline::class, Settings::class]);

        static::assertSame(
            [['name' => 'NAME', 'value' => "'pipeline'"]],
            $this->context->normalizedConstants($classes[Pipeline::class]),
        );
        static::assertSame(
            [['name' => 'LIMIT', 'value' => '10']],
            $this->context->normalizedConstants($classes[Settings::class]),
        );
    }

    public function test_keeps_the_source_path_relative_to_the_repository(): void
    {
        $classes = $this->context->extract([Pipeline::class]);

        static::assertSame('Double/Api/Pipeline.php', $classes[Pipeline::class]->repositoryPath);
    }

    public function test_untyped_parameter_is_exported_without_types(): void
    {
        $classes = $this->context->extract([Pipeline::class]);

        static::assertSame([], $classes[Pipeline::class]->methods[2]->parameters->arguments[0]->type->types);
    }

    public function test_php_built_in_types_of_listed_extensions_are_extracted(): void
    {
        $classes = $this->context->extract([DateTimeImmutable::class, ArrayIterator::class], ['date']);

        static::assertSame(
            [
                DateInterval::class,
                DateTime::class,
                DateTimeImmutable::class,
                DateTimeInterface::class,
                DateTimeZone::class,
            ],
            array_keys($classes),
        );
        static::assertSame('', $classes[DateTimeImmutable::class]->repositoryPath);
    }

    public function test_php_built_in_methods_carry_their_tentative_return_type(): void
    {
        $format = array_values(array_filter(
            $this->context->extract([DateTimeInterface::class], ['date'])[DateTimeInterface::class]->methods,
            static fn(MethodModel $method): bool => $method->name === 'format',
        ));

        static::assertSame('string', $format[0]->returnType->toString());
    }

    public function test_excluded_namespace_is_not_extracted(): void
    {
        static::assertSame([], $this->context->extract([Pipeline::class], [], ['Flow\Documentation\Tests\Double\\']));
    }

    public function test_excluded_type_reached_by_a_signature_is_not_extracted(): void
    {
        static::assertSame(
            [BaseStep::class, Chain::class, Describable::class, Option::class, Pipeline::class, Step::class],
            array_keys($this->context->extract([Pipeline::class], [], [Mode::class])),
        );
    }

    public function test_types_under_lists_classes_interfaces_enums_and_traits_without_anonymous_classes(): void
    {
        static::assertSame(
            [
                AnonymousStepFactory::class,
                BaseStep::class,
                Chain::class,
                Describable::class,
                Mode::class,
                Option::class,
                Pipeline::class,
                Step::class,
            ],
            $this->context->typesUnderDoubles(),
        );
    }

    public function test_types_under_skips_excluded_namespaces(): void
    {
        static::assertSame(
            [
                AnonymousStepFactory::class,
                BaseStep::class,
                Chain::class,
                Describable::class,
                Pipeline::class,
                Step::class,
            ],
            $this->context->typesUnderDoubles([Mode::class, Option::class]),
        );
    }

    public function test_type_with_unresolvable_supertype_is_extracted_with_its_declared_names(): void
    {
        $classes = $this->context->extract([UnresolvableStep::class]);

        static::assertSame([Describable::class, Option::class, UnresolvableStep::class], array_keys($classes));
        static::assertSame(
            ['Vendor\Missing\Contract', Describable::class],
            $classes[UnresolvableStep::class]->interfaces,
        );
        static::assertSame(['describe', 'configure'], $this->context->methodNames($classes[UnresolvableStep::class]));
        static::assertSame(
            [['name' => 'NAME', 'value' => "'unresolvable'"]],
            $this->context->normalizedConstants($classes[UnresolvableStep::class]),
        );
        static::assertSame([], $classes[UnresolvableStep::class]->inheritedMethods);
    }

    public function test_unresolvable_supertypes_are_returned_after_the_extraction(): void
    {
        static::assertSame(
            [UnresolvableStep::class => 'Vendor\Missing\Contract'],
            $this->context->unresolvedSupertypes([UnresolvableStep::class, Pipeline::class]),
        );
    }

    public function test_types_outside_the_repository_are_skipped(): void
    {
        static::assertSame(
            [],
            $this->context->extract([DateTimeImmutable::class, 'Flow\Documentation\Tests\Double\Api\Missing']),
        );
    }
}
