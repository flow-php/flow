<?php

declare(strict_types=1);

namespace Flow\Telemetry\Tests\Unit\ErrorHandler;

use Flow\Telemetry\ErrorHandler\StreamHandler;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\DoesNotPerformAssertions;
use PHPUnit\Framework\TestCase;
use RuntimeException;

use function array_filter;
use function array_values;
use function bin2hex;
use function explode;
use function file_get_contents;
use function glob;
use function is_dir;
use function is_file;
use function mkdir;
use function random_bytes;
use function rmdir;
use function sys_get_temp_dir;
use function unlink;

final class StreamHandlerTest extends TestCase
{
    private string $tmpDir = '';

    protected function setUp(): void
    {
        $this->tmpDir = sys_get_temp_dir() . '/flow-telemetry-stream-handler-' . bin2hex(random_bytes(6));
        mkdir($this->tmpDir, 0755, true);
    }

    protected function tearDown(): void
    {
        if (!is_dir($this->tmpDir)) {
            return;
        }

        $files = glob($this->tmpDir . '/*');

        if ($files === false) {
            return;
        }

        foreach ($files as $file) {
            if (is_file($file)) {
                unlink($file);
            }
        }

        @rmdir($this->tmpDir);
    }

    public function test_appends_formatted_throwable_with_newline_to_destination(): void
    {
        $destination = $this->tmpDir . '/errors.log';
        $handler = new StreamHandler($destination);

        $handler->handle(new RuntimeException('boom'));

        $contents = (string) file_get_contents($destination);

        static::assertStringContainsString('[flow-telemetry]', $contents);
        static::assertStringContainsString('RuntimeException', $contents);
        static::assertStringContainsString('boom', $contents);
        static::assertStringEndsWith("\n", $contents);
    }

    public function test_appends_one_line_per_handle_call(): void
    {
        $destination = $this->tmpDir . '/errors.log';
        $handler = new StreamHandler($destination);

        $handler->handle(new RuntimeException('first'));
        $handler->handle(new RuntimeException('second'));

        $contents = (string) file_get_contents($destination);
        $lines = array_values(array_filter(explode("\n", $contents), static fn(string $line): bool => $line !== ''));

        static::assertCount(2, $lines);
        static::assertStringContainsString('first', $lines[0]);
        static::assertStringContainsString('second', $lines[1]);
    }

    public function test_creates_parent_directories_when_enabled(): void
    {
        $destination = $this->tmpDir . '/nested/dir/errors.log';
        $handler = new StreamHandler($destination, createDirectories: true);

        $handler->handle(new RuntimeException('boom'));

        static::assertFileExists($destination);
    }

    #[DoesNotPerformAssertions]
    public function test_supports_php_stream_wrappers(): void
    {
        $handler = new StreamHandler('php://memory');

        $handler->handle(new RuntimeException('boom'));
    }

    #[DoesNotPerformAssertions]
    public function test_swallows_failures_when_destination_is_unwritable(): void
    {
        $handler = new StreamHandler('/nonexistent-root-only-dir/errors.log', createDirectories: false);

        $handler->handle(new RuntimeException('boom'));
    }

    public function test_throws_on_empty_destination(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new StreamHandler('');
    }

    public function test_throws_on_invalid_file_permissions(): void
    {
        $this->expectException(InvalidArgumentException::class);

        new StreamHandler($this->tmpDir . '/errors.log', filePermissions: 01000);
    }

    public function test_uses_a_custom_message_prefix(): void
    {
        $destination = $this->tmpDir . '/errors.log';
        $handler = new StreamHandler($destination, messagePrefix: '[custom]');

        $handler->handle(new RuntimeException('boom'));

        static::assertStringContainsString('[custom]', (string) file_get_contents($destination));
    }
}
