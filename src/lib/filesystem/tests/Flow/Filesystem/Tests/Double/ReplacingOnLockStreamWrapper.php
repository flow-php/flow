<?php

declare(strict_types=1);

namespace Flow\Filesystem\Tests\Double;

use function clearstatcache;
use function fclose;
use function feof;
use function flock;
use function fopen;
use function fread;
use function fseek;
use function fstat;
use function ftell;
use function rename;
use function stat;
use function stream_wrapper_register;
use function stream_wrapper_restore;
use function stream_wrapper_unregister;
use function unlink;

final class ReplacingOnLockStreamWrapper
{
    /** @var null|resource */
    public $context;

    private static bool $locksFail = false;

    private static ?string $replacement = null;

    /** @var resource */
    private $handle;

    private string $path = '';

    public static function install(?string $replacement = null): void
    {
        self::$locksFail = false;
        self::$replacement = $replacement;
        self::register();
    }

    public static function installWithFailingLocks(): void
    {
        self::install();
        self::$locksFail = true;
    }

    private static function register(): void
    {
        stream_wrapper_unregister('file');
        stream_wrapper_register('file', self::class);
    }

    public function stream_close(): void
    {
        fclose($this->handle);
    }

    public function stream_eof(): bool
    {
        return feof($this->handle);
    }

    public function stream_lock(int $operation): bool
    {
        stream_wrapper_restore('file');

        if (self::$locksFail) {
            // flock() reads errno for would-block, and a user wrapper leaves the errno of an earlier call
            @fopen($this->path . '.missing', 'rb');
            self::register();

            return false;
        }

        if (self::$replacement !== null) {
            rename(self::$replacement, $this->path);
            self::$replacement = null;
        }

        $locked = flock($this->handle, $operation);
        self::register();

        return $locked;
    }

    public function stream_open(string $path, string $mode): bool
    {
        stream_wrapper_restore('file');
        $handle = @fopen($path, $mode);
        self::register();

        if ($handle === false) {
            return false;
        }

        $this->handle = $handle;
        $this->path = $path;

        return true;
    }

    /**
     * @param int<1, max> $count
     */
    public function stream_read(int $count): string
    {
        return (string) fread($this->handle, $count);
    }

    public function stream_seek(int $offset, int $whence = SEEK_SET): bool
    {
        return fseek($this->handle, $offset, $whence) === 0;
    }

    public function stream_set_option(): bool
    {
        return false;
    }

    /** @return array<array-key, int>|false */
    public function stream_stat(): array|false
    {
        return fstat($this->handle);
    }

    public function stream_tell(): int
    {
        return (int) ftell($this->handle);
    }

    public function unlink(string $path): bool
    {
        stream_wrapper_restore('file');
        $removed = unlink($path);
        self::register();

        return $removed;
    }

    /** @return array<array-key, int>|false */
    public function url_stat(string $path): array|false
    {
        stream_wrapper_restore('file');
        clearstatcache(true, $path);
        $stat = @stat($path);
        self::register();

        return $stat;
    }
}
