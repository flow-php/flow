<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Values\Schema;

use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Tests\FlowTestCase;
use Flow\ETL\Values\Schema\Definitions;

use function Flow\Types\DSL\type_integer;

final class DefinitionsTest extends FlowTestCase
{
    public function test_from_array_refuses_a_ref_that_is_not_a_string(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Definition array must have a string "ref" key');

        Definitions::fromArray(['ref' => 1, 'type' => type_integer()->normalize()]);
    }

    public function test_from_array_refuses_a_nullable_that_is_not_a_bool(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIsOrContains('Definition array must have a bool "nullable" key');

        Definitions::fromArray(['ref' => 'a', 'type' => type_integer()->normalize(), 'nullable' => 'yes']);
    }

    public function test_from_array_without_a_nullable_key_is_not_nullable(): void
    {
        static::assertFalse(
            Definitions::fromArray(['ref' => 'a', 'type' => type_integer()->normalize()])->isNullable(),
        );
    }

    public function test_from_array_reads_a_true_nullable(): void
    {
        static::assertTrue(
            Definitions::fromArray([
                'ref' => 'a',
                'type' => type_integer()->normalize(),
                'nullable' => true,
            ])->isNullable(),
        );
    }
}
