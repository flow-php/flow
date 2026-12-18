<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

final class OutboundLinkTest extends EndToEndTestCase
{
    public function test_link_to_another_host_reports_its_target(): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $browser->visit('/');
        $page = $this->pageOf($browser);
        $page->evaluate("() => document.addEventListener('click', (event) => event.preventDefault(), true)");

        $page->click('header a[href="https://github.com/flow-php/flow"] >> visible=true >> nth=0');

        static::assertSame(
            [[
                'name' => 'site:outbound_click',
                'properties' => ['link_host' => 'github.com', 'link_url' => 'https://github.com/flow-php/flow'],
            ]],
            $this->capturedEvents($browser),
        );
    }

    public function test_link_to_the_same_host_reports_nothing(): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $browser->visit('/');
        $page = $this->pageOf($browser);
        $page->evaluate("() => document.addEventListener('click', (event) => event.preventDefault(), true)");

        $page->click('header a[href^="/"] >> visible=true >> nth=0');

        static::assertSame([], $this->capturedEvents($browser));
    }
}
