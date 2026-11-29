<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Foundation\Exception;

use Flow\ETL\Foundation\Exception\RequiredPHPVersionException;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Tests\FlowTestCase;

final class RequiredPHPVersionExceptionTest extends FlowTestCase
{
    public function test_the_message_names_the_class_and_the_version(): void
    {
        $previous = new RuntimeException('cause');
        $exception = new RequiredPHPVersionException('HtmlEntry', '8.4', $previous);

        static::assertSame(
            'To use HtmlEntry class, you need to upgrade your PHP version to: 8.4+.',
            $exception->getMessage(),
        );
        static::assertSame($previous, $exception->getPrevious());
    }
}
