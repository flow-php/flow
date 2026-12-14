<?php

declare(strict_types=1);

namespace Flow\Telemetry\Tests\Unit\ErrorHandler;

use Flow\Telemetry\ErrorHandler\NullErrorHandler;
use PHPUnit\Framework\Attributes\DoesNotPerformAssertions;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class NullErrorHandlerTest extends TestCase
{
    #[DoesNotPerformAssertions]
    public function test_does_nothing_when_invoked(): void
    {
        $handler = new NullErrorHandler();

        $handler->handle(new RuntimeException('boom'));
    }
}
