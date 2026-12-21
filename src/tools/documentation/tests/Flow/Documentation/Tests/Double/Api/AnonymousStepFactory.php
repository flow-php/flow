<?php

declare(strict_types=1);

namespace Flow\Documentation\Tests\Double\Api;

final class AnonymousStepFactory
{
    public static function create(): BaseStep
    {
        return new class extends BaseStep {};
    }
}
