<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use PHPUnit\Framework\Attributes\TestWith;

final class NarrowScreenTest extends EndToEndTestCase
{
    #[TestWith(['/blog/2026-07-23/performance-optimizations/', 390])]
    #[TestWith(['/blog/2026-07-23/performance-optimizations/', 360])]
    #[TestWith(['/blog/2026-11-02/flow-php-release-0470/', 390])]
    #[TestWith(['/blog/2026-11-02/flow-php-release-0470/', 360])]
    #[TestWith(['/changelog/', 390])]
    #[TestWith(['/changelog/', 360])]
    #[TestWith(['/documentation/components/core/floe/', 390])]
    #[TestWith(['/documentation/components/core/floe/', 360])]
    #[TestWith(['/documentation/upgrading/', 390])]
    #[TestWith(['/documentation/upgrading/', 360])]
    #[TestWith(['/playground/', 390])]
    #[TestWith(['/playground/', 360])]
    #[TestWith(['/work-shop/ai/claude-skills/', 390])]
    #[TestWith(['/work-shop/ai/claude-skills/', 360])]
    public function test_page_fits_a_narrow_screen(string $path, int $width): void
    {
        $browser = $this->playwrightBrowser();
        $page = $this->pageOf($browser);
        $page->setViewportSize($width, 844);
        $browser->visit($path);
        $page->waitForFunction(
            '() => { const files = document.getElementById("file-select"); return files === null || files.options.length > 1; }',
        );

        static::assertSame(
            [$width, $width],
            $page->evaluate('() => [window.innerWidth, document.documentElement.scrollWidth]'),
        );
    }
}
