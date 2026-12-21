<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use PHPUnit\Framework\Attributes\TestWith;
use Playwright\Page\PageInterface;

use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_union;
use function sprintf;

final class CodeViewerTest extends EndToEndTestCase
{
    public function heightDelta(PageInterface $page, string $box): string
    {
        return type_string()->assert($page->evaluate(sprintf(
            '() => { const box = document.querySelector(%s); const editor = box.querySelector(".cm-editor"); const pre = box.querySelector("pre.code-sample");'
            . ' const mounted = box.getBoundingClientRect().height; pre.hidden = false; editor.style.setProperty("display", "none", "important");'
            . ' const server = box.getBoundingClientRect().height; pre.hidden = true; editor.style.removeProperty("display"); return String(mounted - server); }',
            json_encode($box),
        )));
    }

    #[TestWith(['/documentation/quick-start/', '.code-sample-box:has(.code-imports)'])]
    #[TestWith([
        '/documentation/components/bridges/symfony-filesystem-bundle/',
        '.code-sample-box[data-code-viewer-language-value="bash"]',
    ])]
    #[TestWith([
        '/documentation/components/bridges/symfony-filesystem-bundle/',
        '.code-sample-box:has(.code-imports):has(button[data-clipboard-text^="use "])',
    ])]
    #[TestWith([
        '/documentation/components/bridges/symfony-filesystem-bundle/',
        '.code-sample-box:has(.code-imports):has(button[data-clipboard-text^="namespace "])',
    ])]
    #[TestWith(['/blog/2026-11-17/flow-php-release-0480/', '.code-sample-box:has(.code-imports)'])]
    public function test_mounted_viewer_keeps_the_height_of_the_server_sample(string $path, string $box): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit($path);
        $page = $this->pageOf($browser);
        $page->locator($box . ' >> nth=0')->scrollIntoViewIfNeeded();
        $page->waitForSelector($box . ' .cm-editor');

        static::assertSame('0', $this->heightDelta($page, $box));
        static::assertTrue($page->evaluate(sprintf(
            '() => document.querySelector(%s + " pre.code-sample").hidden',
            json_encode($box),
        )));
        static::assertTrue($page->evaluate(sprintf(
            '() => { const box = document.querySelector(%1$s).getBoundingClientRect(); const button = document.querySelector(%1$s + " .code-sample-copy").getBoundingClientRect();'
            . ' return button.top >= box.top && button.bottom <= box.bottom && button.left >= box.left && button.right <= box.right; }',
            json_encode($box),
        )));
    }

    public function test_copy_button_swaps_to_check_and_shows_copied_label(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/quick-start/');
        $page = $this->pageOf($browser);
        $page->click('.code-sample-box .code-sample-copy >> nth=0');
        $page->waitForSelector('.code-sample-copy.copied');

        static::assertSame(
            ['visible', 'none', 'block'],
            $page->evaluate(
                '() => { const box = document.querySelector(".code-sample-box"); return [getComputedStyle(box.querySelector(".code-sample-copied")).visibility, getComputedStyle(box.querySelector(".code-sample-copy-icon")).display, getComputedStyle(box.querySelector(".code-sample-check-icon")).display]; }',
            ),
        );
    }

    public function test_viewer_folds_php_imports_and_unfolds_by_keyboard(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/quick-start/');
        $page = $this->pageOf($browser);
        $placeholder = '.code-sample-box .cm-useImportsPlaceholder';
        $page->locator('.code-sample-box:has(.code-imports)')->scrollIntoViewIfNeeded();
        $page->waitForSelector($placeholder);

        static::assertSame(
            '0',
            $page->evaluate(
                '() => document.querySelector(".code-sample-box:has(.code-imports) .cm-scroller").getAttribute("tabindex")',
            ),
        );

        $page->locator($placeholder)->press('Enter');

        static::assertSame(
            0,
            $page->evaluate(sprintf('() => document.querySelectorAll(%s).length', json_encode($placeholder))),
        );
        static::assertTrue($page->evaluate('() => document.activeElement.classList.contains("cm-scroller")'));
    }

    public function test_gutter_arrow_folds_and_unfolds_imports_and_stays_visible(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/quick-start/');
        $page = $this->pageOf($browser);
        $box = '.code-sample-box:has(.code-imports)';
        $page->locator($box)->scrollIntoViewIfNeeded();
        $page->waitForSelector($box . ' .cm-useImportsMarker');

        static::assertSame(['m9 6 6 6-6 6 20 false', 'Show the use imports', true, 0], $this->marker($page, $box));

        $page->click($box . ' .cm-useImportsMarker');

        static::assertSame(['m6 9 6 6 6-6 20 true', 'Hide the use imports', true, 2], $this->marker($page, $box));

        $page->click($box . ' .cm-useImportsMarker');

        static::assertSame(['m9 6 6 6-6 6 20 false', 'Show the use imports', true, 0], $this->marker($page, $box));

        $page->locator($box . ' .cm-useImportsPlaceholder')->focus();
        $page->keyboard()->press('Enter');
        $page->keyboard()->press('Tab');

        static::assertSame(
            'Hide the use imports',
            $page->evaluate('() => document.activeElement.getAttribute("aria-label")'),
        );

        $page->keyboard()->press('Enter');

        static::assertSame(['m9 6 6 6-6 6 20 false', 'Show the use imports', true, 0], $this->marker($page, $box));
        static::assertTrue($page->evaluate('() => document.activeElement.classList.contains("cm-useImportsMarker")'));

        $page->keyboard()->press('Space');

        static::assertSame(['m6 9 6 6 6-6 20 true', 'Hide the use imports', true, 2], $this->marker($page, $box));
        static::assertTrue($page->evaluate('() => document.activeElement.classList.contains("cm-useImportsMarker")'));
    }

    /**
     * @return list<bool|int|string>
     */
    public function marker(PageInterface $page, string $box): array
    {
        return type_list(type_union(type_string(), type_boolean(), type_integer()))
            ->assert($page->evaluate(sprintf(
                '() => { const box = document.querySelector(%s); const marker = box.querySelector(".cm-useImportsMarker"); const rect = marker.getBoundingClientRect(); const style = getComputedStyle(marker);'
                . ' return [marker.querySelector("path").getAttribute("d") + " " + marker.querySelector("svg").getBoundingClientRect().width + " " + marker.getAttribute("aria-expanded"), marker.title, rect.width > 0 && rect.height >= 22 && style.opacity === "1" && style.visibility === "visible", [...box.querySelectorAll(".cm-line")].filter(line => line.textContent.startsWith("use ") && !line.querySelector(".cm-useImportsPlaceholder")).length]; }',
                json_encode($box),
            )));
    }

    #[TestWith(['/documentation/quick-start/', '.code-sample-box:has(.code-imports)'])]
    #[TestWith([
        '/documentation/components/bridges/symfony-filesystem-bundle/',
        '.code-sample-box[data-code-viewer-language-value="bash"]',
    ])]
    public function test_mount_keeps_the_gutter_width_and_the_first_code_character_in_place(
        string $path,
        string $box,
    ): void {
        $browser = $this->playwrightBrowser();
        $browser->visit($path);
        $page = $this->pageOf($browser);
        $page->locator($box . ' >> nth=0')->scrollIntoViewIfNeeded();
        $page->waitForSelector($box . ' .cm-editor');

        static::assertSame(
            '0,0,0',
            $page->evaluate(sprintf(
                '() => { const box = document.querySelector(%s); const pre = box.querySelector("pre.code-sample"); const editor = box.querySelector(".cm-editor");'
                . ' const firstChar = (root) => { const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT); for (let node = walker.nextNode(); node; node = walker.nextNode()) { if (node.textContent.trim() !== "" && !node.parentElement.closest(".cm-gutters")) { const range = document.createRange(); range.setStart(node, node.textContent.search(/\\S/)); range.setEnd(node, node.textContent.search(/\\S/) + 1); return range.getBoundingClientRect(); } } };'
                . ' const mounted = firstChar(editor.querySelector(".cm-content")); const mountedGutter = editor.querySelector(".cm-content").getBoundingClientRect().left - editor.getBoundingClientRect().left; pre.hidden = false; editor.style.setProperty("display", "none", "important"); const server = firstChar(pre.querySelector(".code-sample-code")); const serverGutter = pre.querySelector(".code-sample-code").getBoundingClientRect().left - pre.getBoundingClientRect().left; pre.hidden = true; editor.style.removeProperty("display");'
                . ' return [mountedGutter - serverGutter, mounted.left - server.left, mounted.top - server.top].join(","); }',
                json_encode($box),
            )),
        );
        [$serverNumbers, $editorNumbers] = type_list(type_string())
            ->assert($page->evaluate(sprintf(
                '() => { const box = document.querySelector(%s);'
                . ' return [box.querySelector(".code-sample-numbers").textContent.split("\\n").join(","), [...box.querySelectorAll(".cm-lineNumbers .cm-gutterElement")].filter(element => element.style.visibility !== "hidden").map(element => element.textContent).join(",")]; }',
                json_encode($box),
            )));

        static::assertSame($serverNumbers, $editorNumbers);
        static::assertSame(
            '0',
            $page->evaluate(sprintf(
                '() => { const box = document.querySelector(%s); const pre = box.querySelector("pre.code-sample"); const editor = box.querySelector(".cm-editor");'
                . ' const numberOne = (node) => { const range = document.createRange(); range.setStart(node, 0); range.setEnd(node, 1); return range.getBoundingClientRect().left; };'
                . ' const mounted = numberOne([...editor.querySelectorAll(".cm-lineNumbers .cm-gutterElement")].find(element => element.textContent === "1").firstChild);'
                . ' pre.hidden = false; editor.style.setProperty("display", "none", "important"); const server = numberOne(pre.querySelector(".code-sample-numbers").firstChild); pre.hidden = true; editor.style.removeProperty("display");'
                . ' return String(mounted - server); }',
                json_encode($box),
            )),
        );
    }

    public function test_signature_card_headers_fit_a_narrow_screen(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/api/namespace/flow.etl.dsl/?group=scalar-functions');
        $page = $this->pageOf($browser);
        $page->setViewportSize(390, 844);

        static::assertSame(
            [],
            $page->evaluate(
                '() => [...document.querySelectorAll(".code-sample-header")].flatMap(header => { const box = header.getBoundingClientRect(); return [...header.querySelectorAll(".code-sample-heading > *, .code-sample-actions > *")].filter(child => { const rect = child.getBoundingClientRect(); return rect.width > 0 && (rect.left < box.left - 0.5 || rect.right > box.right + 0.5); }).map(() => header.textContent.trim().slice(0, 40)); })',
            ),
        );
    }

    public function test_copy_buttons_share_one_width_on_a_narrow_screen(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/quick-start/');
        $page = $this->pageOf($browser);
        $page->setViewportSize(390, 844);

        static::assertGreaterThanOrEqual(
            2,
            $page->evaluate('() => document.querySelectorAll(".code-sample-copy").length'),
        );
        static::assertSame(
            [28],
            $page->evaluate(
                '() => [...new Set([...document.querySelectorAll(".code-sample-copy")].map(button => Math.round(button.getBoundingClientRect().width)))]',
            ),
        );
    }

    public function test_header_label_reads_at_13px_without_background(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/quick-start/');
        $page = $this->pageOf($browser);

        static::assertSame(
            ['13px', 'rgba(0, 0, 0, 0)', '13px', 'rgba(0, 0, 0, 0)'],
            $page->evaluate(
                '() => [".code-sample-language", ".code-sample-lines"].flatMap(selector => { const style = getComputedStyle(document.querySelector(".code-sample-box " + selector)); return [style.fontSize, style.backgroundColor]; })',
            ),
        );
    }

    public function test_code_starts_at_the_same_x_in_every_sample(): void
    {
        $browser = $this->playwrightBrowser();
        $browser->visit('/documentation/components/bridges/symfony-filesystem-bundle/');
        $page = $this->pageOf($browser);

        static::assertSame(
            1,
            $page->evaluate(
                '() => new Set([...document.querySelectorAll(".code-sample-box")].map(box => { const code = box.querySelector(".cm-content") ?? box.querySelector(".code-sample-code"); return Math.round((code.getBoundingClientRect().left - box.getBoundingClientRect().left) * 10); })).size',
            ),
        );
    }
}
