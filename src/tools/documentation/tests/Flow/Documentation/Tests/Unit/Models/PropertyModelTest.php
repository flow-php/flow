<?php

declare(strict_types=1);

namespace Flow\Documentation\Tests\Unit\Models;

use Flow\Documentation\Models\PropertyModel;
use Flow\Documentation\Tests\Double\Shape\Counters;
use PHPUnit\Framework\TestCase;
use Roave\BetterReflection\Reflection\ReflectionProperty;

use function base64_encode;

final class PropertyModelTest extends TestCase
{
    public function test_a_static_property_is_exported_as_static(): void
    {
        static::assertSame(
            [
                'name' => 'instances',
                'type' => [['name' => 'int', 'namespace' => null, 'is_nullable' => false, 'is_variadic' => false]],
                'readonly' => false,
                'static' => true,
                'doc_comment' => null,
            ],
            PropertyModel::fromReflection(ReflectionProperty::createFromName(
                Counters::class,
                'instances',
            ))->normalize(),
        );
    }

    public function test_a_doc_comment_is_exported_base64_encoded(): void
    {
        static::assertSame(
            base64_encode('/** Total processed rows. */'),
            PropertyModel::fromReflection(ReflectionProperty::createFromName(Counters::class, 'rows'))->docComment,
        );
    }
}
