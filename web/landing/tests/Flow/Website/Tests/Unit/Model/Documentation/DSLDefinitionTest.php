<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Unit\Model\Documentation;

use Flow\Website\Model\Documentation\DSLDefinition;
use PHPUnit\Framework\TestCase;

use function base64_encode;

final class DSLDefinitionTest extends TestCase
{
    private const array SELF = ['name' => 'self', 'namespace' => null, 'is_nullable' => false, 'is_variadic' => false];

    public function test_to_string_prints_the_signature_without_the_doc_comment(): void
    {
        static::assertSame(
            'run() : self',
            new DSLDefinition([
                'name' => 'run',
                'parameters' => [],
                'return_type' => [self::SELF],
                'doc_comment' => base64_encode('/** Ends the pipeline. */'),
            ])->toString(),
        );
    }
}
