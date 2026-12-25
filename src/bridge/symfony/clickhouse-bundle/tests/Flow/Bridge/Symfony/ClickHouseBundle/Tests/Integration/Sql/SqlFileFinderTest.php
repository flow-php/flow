<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Sql;

use Flow\Bridge\Symfony\ClickHouseBundle\Sql\SqlFileFinder;
use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context\FilesystemContext;
use Flow\Filesystem\Path;
use PHPUnit\Framework\TestCase;

use function array_map;
use function basename;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path;

final class SqlFileFinderTest extends TestCase
{
    protected SqlFileFinder $finder;

    protected FilesystemContext $fs;

    protected function setUp(): void
    {
        $this->fs = new FilesystemContext();
        $this->finder = new SqlFileFinder(native_local_filesystem());
    }

    protected function tearDown(): void
    {
        $this->fs->cleanup();
    }

    public function test_finds_single_sql_file_by_exact_path(): void
    {
        $file = $this->fs->writeFile('query.sql', 'SELECT 1');

        static::assertEquals([$file], $this->finder->find($file));
    }

    public function test_finds_sql_files_in_a_directory_of_a_filesystem_mounted_under_another_protocol(): void
    {
        $this->fs->writeFile('a.sql', 'SELECT 1');
        $this->fs->writeFile('nested/b.sql', 'SELECT 2');

        static::assertEqualsCanonicalizing(
            ['a.sql', 'b.sql'],
            array_map(static fn(Path $path): string => basename(
                $path->path(),
            ), new SqlFileFinder(native_local_filesystem('warehouse'))->find(path('warehouse://' . $this->fs->path()->path()))),
        );
    }

    public function test_finds_sql_files_recursively_in_directory(): void
    {
        $this->fs->writeFile('a.sql', 'SELECT 1');
        $this->fs->writeFile('nested/deep/b.sql', 'SELECT 2');
        $this->fs->writeFile('nested/c.sql', 'SELECT 3');

        static::assertEqualsCanonicalizing(
            ['a.sql', 'b.sql', 'c.sql'],
            array_map(static fn(Path $path): string => basename($path->path()), $this->finder->find($this->fs->path())),
        );
    }

    public function test_finds_sql_files_via_glob_pattern(): void
    {
        $this->fs->writeFile('one.sql', 'SELECT 1');
        $this->fs->writeFile('two.sql', 'SELECT 2');
        $this->fs->writeFile('skip.txt', 'nope');

        static::assertCount(2, $this->finder->find($this->fs->path('*.sql')));
    }

    public function test_returns_empty_list_for_empty_directory(): void
    {
        static::assertSame([], $this->finder->find($this->fs->path()));
    }

    public function test_skips_non_sql_extensions_in_directory(): void
    {
        $file = $this->fs->writeFile('keep.sql', 'SELECT 1');
        $this->fs->writeFile('skip.txt', 'nope');
        $this->fs->writeFile('skip.md', 'nope');

        static::assertEquals([$file], $this->finder->find($this->fs->path()));
    }

    public function test_skips_non_sql_files_matched_by_broad_glob(): void
    {
        $file = $this->fs->writeFile('a.sql', 'SELECT 1');
        $this->fs->writeFile('b.txt', 'nope');

        static::assertEquals([$file], $this->finder->find($this->fs->path('*')));
    }
}
