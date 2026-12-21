<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Mother;

use Flow\Website\Service\Documentation\ApiReference;
use Flow\Website\Service\Documentation\DSLDefinitions;
use Flow\Website\Service\Manifest\Manifest;

final class ApiReferenceMother
{
    private const string FIXTURES = __DIR__ . '/../Fixtures/ApiReference';

    public static function fixture(): ApiReference
    {
        return ApiReference::fromJson(
            self::FIXTURES . '/api.json',
            new Manifest(self::FIXTURES . '/manifest.json'),
            DSLDefinitions::fromJson(self::FIXTURES . '/dsl.json'),
        );
    }

    public static function reverse(): ApiReference
    {
        return ApiReference::fromJson(
            self::FIXTURES . '/reverse-api.json',
            new Manifest(self::FIXTURES . '/manifest.json'),
            DSLDefinitions::fromJson(self::FIXTURES . '/reverse-dsl.json'),
        );
    }
}
