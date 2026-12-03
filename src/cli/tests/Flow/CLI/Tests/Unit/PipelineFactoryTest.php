<?php

declare(strict_types=1);

namespace Flow\CLI\Tests\Unit;

use Flow\CLI\PipelineFactory;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Foundation\Exception\InvalidFileFormatException;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\Filesystem\DSL\path;

final class PipelineFactoryTest extends FlowTestCase
{
    public function test_empty_php_file(): void
    {
        $this->expectException(InvalidArgumentException::class);

        $factory = new PipelineFactory(path(__DIR__ . '/../Fixtures/empty.php'));
        $factory->fromPHP();
    }

    public function test_non_existing_file(): void
    {
        $this->expectException(InvalidFileFormatException::class);

        $factory = new PipelineFactory(path('fake'));
        $factory->fromPHP();
    }

    public function test_non_php_file(): void
    {
        $this->expectExceptionMessageIsOrContains('Expected "php" file format, "txt" given.');
        $this->expectException(InvalidFileFormatException::class);

        $factory = new PipelineFactory(path(__DIR__ . '/../Fixtures/empty.txt'));
        $factory->fromPHP();
    }

    public function test_with_data_frame_in_file(): void
    {
        $factory = new PipelineFactory(path(__DIR__ . '/../Fixtures/with-dataframe.php'));
        $factory->fromPHP();

        $this->addToAssertionCount(1);
    }

    public function test_without_data_frame_in_file(): void
    {
        $this->expectExceptionMessageIsOrContains('Expecting Flow-PHP DataFrame, received: ');
        $this->expectException(InvalidArgumentException::class);

        $factory = new PipelineFactory(path(__DIR__ . '/../Fixtures/without-dataframe.php'));
        $factory->fromPHP();
    }
}
