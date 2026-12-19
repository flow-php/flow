<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use PHPUnit\Framework\Attributes\TestWith;

use function Flow\Types\DSL\type_string;

final class CodeCopyTest extends EndToEndTestCase
{
    #[TestWith(['/', 'button[data-clipboard-target="#command"]', 'install_command'])]
    #[TestWith(['/reading/array/', '#code button[data-controller="clipboard"]', 'example'])]
    #[TestWith([
        '/documentation/dsl/core/ref/',
        'button[data-clipboard-kind-value="dsl_function"] >> nth=0',
        'dsl_function',
    ])]
    #[TestWith([
        '/documentation/quick-start/',
        'article button[data-clipboard-kind-value="documentation"] >> nth=0',
        'documentation',
    ])]
    public function test_copy_button_reports_the_kind_of_code(string $path, string $button, string $kind): void
    {
        $this->recordPostHog($browser = $this->playwrightBrowser());
        $browser->visit($path);
        $page = $this->pageOf($browser);

        $page->click($button);
        $page->waitForSelector('button.copied');

        static::assertSame(
            [['name' => 'site:code_copy', 'properties' => ['code_kind' => $kind]]],
            $this->capturedEvents($browser),
        );
    }

    #[TestWith(['/documentation/quick-start/'])]
    #[TestWith(['/reading/array/'])]
    #[TestWith(['/blog/2026-11-17/flow-php-release-0480/'])]
    public function test_copy_button_of_folded_sample_copies_full_source(string $path): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit($path);
        $page = $this->pageOf($browser);
        $page->evaluate(
            '() => document.addEventListener("copy", () => { window.__copied = document.getSelection().toString(); })',
        );

        $page->click('.code-sample-box:has(details.code-imports) button[data-controller="clipboard"] >> nth=0');
        $page->waitForSelector('button.copied');

        $copied = type_string()->assert($page->evaluate('() => window.__copied'));
        $uses = type_string()->assert($page->evaluate(
            '() => [...document.querySelector(".code-sample-box details.code-imports").childNodes].filter(node => node.nodeType === Node.TEXT_NODE).map(node => node.textContent).join("")',
        ));

        static::assertStringStartsWith('<?php', $copied);
        static::assertStringContainsString($uses, $copied);
    }
}
