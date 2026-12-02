<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use Flow\Website\Service\Examples;

use function array_filter;
use function array_map;
use function array_values;
use function dirname;
use function in_array;

final class ExamplesHubFilterTest extends EndToEndTestCase
{
    public function test_read_and_csv_leave_the_reading_examples_with_csv(): void
    {
        $expected = array_values(array_map(
            static fn(array $card): string => $card['topic'] . '/' . $card['example'],
            array_filter(
                (new Examples(dirname(__DIR__, 5) . '/content/examples'))->cards(),
                static fn(array $card): bool => $card['topic'] === 'reading' && in_array('CSV', $card['tags'], true),
            ),
        ));

        $this->recordPostHog($browser = $this->playwrightBrowser());
        $browser->visit('/examples/');
        $page = $this->pageOf($browser);
        $page->waitForSelector('[data-tag-filter-selected]');

        $page->click('details:has([data-tag-filter-actions]):not([open]) > summary');
        $page->click('[data-tag-filter-actions] button[data-tag-filter-tag-param="Read"]');
        $page->click('details:has([data-tag-filter-bar]):not([open]) > summary');
        $page->click('[data-tag-filter-bar] button[data-tag-filter-tag-param="CSV"]');

        static::assertNotSame([], $expected);
        static::assertSame('#Read,CSV', $page->evaluate('() => window.location.hash'));
        static::assertSame(
            $expected,
            $page->evaluate(
                '() => [...document.querySelectorAll("[data-tag-filter-card]")].filter((card) => card.offsetParent !== null).map((card) => card.dataset.tagFilterCard)',
            ),
        );
        static::assertSame(
            [
                ['site:filter_change', 'examples', 'Read'],
                ['site:filter_change', 'examples', 'CSV'],
            ],
            array_map(static fn(array $event): array => [
                $event['name'],
                $event['properties']['hub'] ?? null,
                $event['properties']['filter'] ?? null,
            ], $this->capturedEvents($browser)),
        );
    }
}
