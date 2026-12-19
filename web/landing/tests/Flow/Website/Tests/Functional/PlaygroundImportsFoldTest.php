<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Functional;

use Playwright\Page\PageInterface;

use function array_filter;
use function array_values;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_string;
use function str_ends_with;
use function str_starts_with;

final class PlaygroundImportsFoldTest extends EndToEndTestCase
{
    public function test_playground_folds_use_block_on_load(): void
    {
        $page = $this->pageOf($this->openPlayground('/playground/'));
        $page->waitForSelector('.cm-content .cm-useImportsPlaceholder');

        static::assertSame([], $this->visibleUseLines($page));
        static::assertSame(
            "use \u{2026} 3 imports",
            $page->evaluate('() => document.querySelector(".cm-content .cm-useImportsPlaceholder").textContent'),
        );

        static::assertSame(
            'Show the 3 use imports',
            $page->evaluate('() => document.querySelector(".cm-content .cm-useImportsPlaceholder").title'),
        );
        static::assertSame(
            0,
            $page->evaluate('() => document.querySelectorAll(".cm-content .cm-useImportsPlaceholder svg").length'),
        );

        static::assertSame(
            [1, 20],
            $page->evaluate(
                '() => [document.querySelectorAll(".cm-foldGutter").length, document.querySelector(".cm-foldGutter .cm-foldChevron svg").getBoundingClientRect().width]',
            ),
        );

        static::assertSame(
            'BUTTON',
            $page->evaluate('() => document.querySelector(".cm-content .cm-useImportsPlaceholder").tagName'),
        );

        $page->locator('.cm-content .cm-useImportsPlaceholder')->press('Enter');

        static::assertSame(
            [
                'use function Flow\\ETL\\Adapter\\CSV\\from_csv;',
                'use function Flow\\ETL\\DSL\\{data_frame, to_output};',
            ],
            $this->visibleUseLines($page),
        );
        static::assertTrue($page->evaluate(
            '() => document.querySelector(".cm-editor").contains(document.activeElement)',
        ));
    }

    public function test_playground_folds_a_multiline_array_with_the_chevron(): void
    {
        $page = $this->pageOf($this->openPlayground('/playground/'));
        $page->waitForSelector('.cm-content .cm-useImportsPlaceholder');
        $this->setPlaygroundCode($page, "<?php\n\n\$rows = [\n    'a',\n    'b',\n];\n");
        $chevron = '.cm-foldGutter .cm-gutterElement:not([style*=visibility]) .cm-foldChevron';
        $page->waitForSelector('.cm-foldGutter .cm-gutterElement:not([style*=visibility]) .cm-foldChevron');

        static::assertSame(
            ['Fold', 20],
            $page->evaluate(
                '() => { const marker = document.querySelector(".cm-foldGutter .cm-gutterElement:not([style*=visibility]) .cm-foldChevron"); return [marker.title, marker.querySelector("svg").getBoundingClientRect().width]; }',
            ),
        );

        $page->click($chevron);

        static::assertSame(
            ['Unfold', 0],
            $page->evaluate(
                '() => [document.querySelector(".cm-foldGutter .cm-gutterElement:not([style*=visibility]) .cm-foldChevron").title, [...document.querySelectorAll(".cm-content .cm-line")].filter(line => line.textContent.trim() === "\'a\',").length]',
            ),
        );

        $page->click($chevron);

        static::assertSame(
            ['Fold', 1],
            $page->evaluate(
                '() => [document.querySelector(".cm-foldGutter .cm-gutterElement:not([style*=visibility]) .cm-foldChevron").title, [...document.querySelectorAll(".cm-content .cm-line")].filter(line => line.textContent.trim() === "\'a\',").length]',
            ),
        );
    }

    /**
     * @return list<string>
     */
    public function visibleUseLines(PageInterface $page): array
    {
        return array_values(array_filter(
            type_list(type_string())
                ->assert($page->evaluate(
                    '() => [...document.querySelectorAll(".cm-content .cm-line")].map(line => line.textContent)',
                )),
            static fn(string $line): bool => str_starts_with($line, 'use ') && str_ends_with($line, ';'),
        ));
    }
}
