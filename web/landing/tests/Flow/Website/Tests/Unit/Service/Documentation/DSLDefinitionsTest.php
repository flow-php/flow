<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Unit\Service\Documentation;

use Flow\Website\Model\Documentation\DSLDefinition;
use Flow\Website\Service\Documentation\DSLDefinitions;
use PHPUnit\Framework\TestCase;

use function array_map;

final class DSLDefinitionsTest extends TestCase
{
    private const string FIXTURES = __DIR__ . '/../../../Fixtures/ApiReference';

    public function test_in_namespace_returns_the_functions_of_that_namespace(): void
    {
        static::assertSame(
            ['df', 'dremel_shred', 'ref', 'telemetry_bundle'],
            array_map(
                static fn(DSLDefinition $definition): string => $definition->name(),
                DSLDefinitions::fromJson(self::FIXTURES . '/dsl.json')->inNamespace('Flow\\DSL')->all(),
            ),
        );
    }

    public function test_in_namespace_does_not_take_the_functions_of_a_child_namespace(): void
    {
        static::assertSame([], DSLDefinitions::fromJson(self::FIXTURES . '/dsl.json')->inNamespace('Flow')->all());
    }

    public function test_in_namespace_of_an_empty_name_returns_nothing(): void
    {
        static::assertSame([], DSLDefinitions::fromJson(self::FIXTURES . '/dsl.json')->inNamespace('')->all());
    }
}
