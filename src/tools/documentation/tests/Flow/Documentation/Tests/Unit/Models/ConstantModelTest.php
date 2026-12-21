<?php

declare(strict_types=1);

namespace Flow\Documentation\Tests\Unit\Models;

use Flow\Documentation\Models\ConstantModel;
use Flow\Documentation\Tests\Double\Shape\Counters;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Roave\BetterReflection\Reflection\ReflectionClass;
use Roave\BetterReflection\Reflection\ReflectionClassConstant;

use function Flow\Types\DSL\type_instance_of;

final class ConstantModelTest extends TestCase
{
    /**
     * @param non-empty-string $name
     */
    #[TestWith(['BASE', '1'])]
    #[TestWith(['ALIAS', 'self::BASE'])]
    #[TestWith(['SHIFTED', '1 << 2'])]
    public function test_a_constant_value_is_exported_as_source(string $name, string $value): void
    {
        static::assertSame(
            ['name' => $name, 'value' => $value],
            ConstantModel::fromReflection(type_instance_of(
                ReflectionClassConstant::class,
            )->assert(ReflectionClass::createFromName(Counters::class)->getConstant($name)))->normalize(),
        );
    }
}
