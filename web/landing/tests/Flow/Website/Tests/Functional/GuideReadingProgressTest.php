<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

final class GuideReadingProgressTest extends EndToEndTestCase
{
    private const string PROGRESS_AT = <<<'JS'
        async (position) => {
            const article = document.querySelector('[data-reading-progress-target="article"]');
            const top = article.getBoundingClientRect().top + window.scrollY;

            window.scrollTo({top: top + (article.offsetHeight - window.innerHeight) * position, behavior: 'instant'});
            await new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve)));

            return Math.round(
                parseFloat(
                    document
                        .querySelector('[data-reading-progress-target="bar"]')
                        .style.getPropertyValue('--reading-progress'),
                ) * 100,
            );
        }
        JS;

    public function test_the_bar_follows_the_position_in_the_guide_and_not_in_the_page(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/guides/read-large-csv-file-in-php/');
        $page = $this->pageOf($browser);
        $page->waitForSelector('[data-reading-progress-target="bar"][aria-hidden="true"]', ['state' => 'attached']);

        static::assertSame(0, $page->evaluate(self::PROGRESS_AT, 0));
        static::assertSame(50, $page->evaluate(self::PROGRESS_AT, 0.5));
        static::assertSame(100, $page->evaluate(self::PROGRESS_AT, 1));
        static::assertSame(100, $page->evaluate(self::PROGRESS_AT, 1.2));
    }
}
