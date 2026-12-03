<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Functions;

use Flow\ETL\Foundation\Exception\SchemaNotDerivableException;
use Flow\ETL\Functions\StructureValues;
use Flow\ETL\Tests\FlowTestCase;
use Flow\Types\Type\Logical\StructureType;

use function Flow\Types\DSL\structure_element;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_optional;

final class StructureValuesTest extends FlowTestCase
{
    public function test_unifies_required_and_optional_field_types(): void
    {
        static::assertSame(
            'float',
            StructureValues::type('fn', StructureType::fromElements([
                'a' => type_integer(),
                'b' => structure_element('b', type_float(), optional: true),
            ]))->toString(),
        );
    }

    public function test_a_nullable_field_makes_the_unified_type_nullable(): void
    {
        static::assertSame(
            '?float',
            StructureValues::type('fn', StructureType::fromElements([
                'a' => type_integer(),
                'b' => type_optional(type_float()),
            ]))->toString(),
        );
    }

    public function test_refuses_fields_that_do_not_unify(): void
    {
        $this->expectException(SchemaNotDerivableException::class);
        $this->expectExceptionMessageIsOrContains('whose field types do not unify');

        StructureValues::type('fn', StructureType::fromElements([
            'a' => type_boolean(),
            'b' => type_list(type_integer()),
        ]));
    }
}
