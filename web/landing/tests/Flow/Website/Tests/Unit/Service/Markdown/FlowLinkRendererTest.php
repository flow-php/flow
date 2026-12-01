<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Unit\Service\Markdown;

use Flow\Website\Service\Markdown\FlowLinkRenderer;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class FlowLinkRendererTest extends TestCase
{
    #[TestWith(['/documentation/components/core/join.md', '/documentation/components/core/join/'])]
    #[TestWith(['/documentation/components/core/join', '/documentation/components/core/join/'])]
    #[TestWith(['/documentation/components/core/join/', '/documentation/components/core/join/'])]
    #[TestWith([
        '/documentation/components/adapters/parquet.md#filters',
        '/documentation/components/adapters/parquet/#filters',
    ])]
    #[TestWith(['/playground?snippet=abc', '/playground/?snippet=abc'])]
    #[TestWith(['/documentation/upgrading-0.16-0.35.md', '/documentation/upgrading-0.16-0.35/'])]
    #[TestWith(['/writing/#example', '/writing/#example'])]
    #[TestWith([
        '/documentation/api/core/classes/Flow-ETL-DataFrame.html#method_limit',
        '/documentation/api/core/classes/Flow-ETL-DataFrame.html#method_limit',
    ])]
    #[TestWith(['/src/core/etl/src/Flow/ETL/Function', '/src/core/etl/src/Flow/ETL/Function'])]
    #[TestWith(['./join.md', './join'])]
    #[TestWith(['#anchor', '#anchor'])]
    #[TestWith(['https://example.com/page.md', 'https://example.com/page.md'])]
    #[TestWith(['mailto:contact@example.com', 'mailto:contact@example.com'])]
    public function test_page_href(string $href, string $expected): void
    {
        static::assertSame($expected, FlowLinkRenderer::pageHref($href));
    }
}
