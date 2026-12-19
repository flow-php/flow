<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Unit\Service\Markdown;

use Flow\Website\Service\Markdown\FlowCodeRenderer;
use Flow\Website\Tests\Double\NullChildNodeRenderer;
use Flow\Website\Twig\FlowExtension;
use InvalidArgumentException;
use League\CommonMark\Extension\CommonMark\Node\Block\FencedCode;
use League\CommonMark\Node\Block\Paragraph;
use PHPUnit\Framework\TestCase;
use Symfony\Bridge\Twig\Extension\AssetExtension;
use Symfony\Component\Asset\Packages;
use Symfony\Component\Asset\PathPackage;
use Symfony\Component\Asset\VersionStrategy\EmptyVersionStrategy;
use Symfony\Component\DomCrawler\Crawler;
use Twig\Environment;
use Twig\Loader\FilesystemLoader;

use function Flow\Types\DSL\type_string;

final class FlowCodeRendererTest extends TestCase
{
    public function render(string $code, string $language = ''): Crawler
    {
        $node = new FencedCode(3, '`', 0);
        $node->setInfo($language);
        $node->setLiteral($code);

        return new Crawler($this->renderer()->render($node, new NullChildNodeRenderer()));
    }

    public function renderer(): FlowCodeRenderer
    {
        $twig = new Environment(new FilesystemLoader(__DIR__ . '/../../../../../../../templates'));
        $twig->addExtension(new AssetExtension(new Packages(new PathPackage('/', new EmptyVersionStrategy()))));
        $twig->addExtension(new FlowExtension());

        return new FlowCodeRenderer($twig);
    }

    public function test_copy_button_carries_full_source(): void
    {
        $code = "<?php\n\nuse Foo\\Bar;\n\necho 'a < b';\n";
        $button = $this->render($code, 'php')->filter(
            'div[data-controller="code-viewer"] button[data-controller="clipboard"]',
        );

        static::assertSame($code, $button->attr('data-clipboard-text'));
        static::assertSame('documentation', $button->attr('data-clipboard-kind-value'));
        static::assertNull($button->attr('data-clipboard-target'));
    }

    public function test_fence_without_language_renders_code_viewer_without_language(): void
    {
        $block = $this->render("plain text\n");

        static::assertSame(
            '',
            $block->filter('div[data-controller="code-viewer"]')->attr('data-code-viewer-language-value'),
        );
        static::assertSame(
            "plain text\n",
            $block->filter('pre.code-sample .code-sample-code')->text(normalizeWhitespace: false),
        );
        static::assertSame('1', $block->filter('pre.code-sample .code-sample-numbers')->text());
    }

    public function test_header_counts_lines_of_the_full_source(): void
    {
        $header = $this->render("<?php\n\nuse Foo\\{A, B};\nuse Baz\\C;\n\necho 'a < b';\n", 'php')->filter(
            '.code-sample-header',
        );

        static::assertSame('PHP', $header->filter('.code-sample-language')->text());
        static::assertSame("\u{B7} 6 lines", $header->filter('.code-sample-lines')->text());
    }

    public function test_header_counts_one_line_in_singular(): void
    {
        static::assertSame(
            "\u{B7} 1 line",
            $this->render("key: value\n", 'yaml')->filter('.code-sample-lines')->text(),
        );
        static::assertSame('1 line', $this->render('plain text')->filter('.code-sample-lines')->text());
        static::assertCount(0, $this->render('plain text')->filter('.code-sample-language'));
    }

    public function test_identical_blocks_get_the_same_id(): void
    {
        static::assertSame(
            $this->render('echo 1;')->filter('pre')->attr('id'),
            $this->render('echo 1;')->filter('pre')->attr('id'),
        );
        static::assertNotSame(
            $this->render('echo 1;')->filter('pre')->attr('id'),
            $this->render('echo 2;')->filter('pre')->attr('id'),
        );
    }

    public function test_php_fence_renders_code_viewer_with_folded_imports(): void
    {
        $block = $this->render("<?php\n\nuse Foo\\{A, B};\nuse Baz\\C;\n\necho 'a < b';\n", 'php');
        $pre = $block->filter('div[data-controller="code-viewer"] > pre.code-sample');
        $details = $pre->filter('details.code-imports');

        static::assertSame('php', $block->filter('div')->attr('data-code-viewer-language-value'));
        static::assertNull($details->attr('open'));
        static::assertSame("use \u{2026} 3 imports", $details->filter('summary.code-imports-placeholder')->text());
        static::assertSame(
            "<?php\n\nuse \u{2026} 3 importsuse Foo\\{A, B};\nuse Baz\\C;\n\necho 'a < b';\n",
            $pre->filter('.code-sample-code')->text(normalizeWhitespace: false),
        );
        static::assertSame("1\n2\n3\n5\n6", $pre->filter('.code-sample-numbers')->text(normalizeWhitespace: false));
        static::assertSame("\n\n", $pre->filter('.code-sample-fold')->text(normalizeWhitespace: false));
        static::assertCount(0, $block->filter('.code-sample-title'));
        static::assertCount(0, $block->filter('summary svg, img[src$="package.svg"]'));
        static::assertMatchesRegularExpression('/^code-[0-9a-f]{12}$/', type_string()->assert($pre->attr('id')));
    }

    public function test_throws_on_incompatible_node_type(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Incompatible node type: ' . Paragraph::class);

        $this->renderer()->render(new Paragraph(), new NullChildNodeRenderer());
    }

    public function test_yaml_fence_renders_code_viewer_with_language(): void
    {
        $block = $this->render("key: value\n", 'yaml');

        static::assertSame(
            'yaml',
            $block->filter('div[data-controller="code-viewer"]')->attr('data-code-viewer-language-value'),
        );
        static::assertCount(0, $block->filter('details'));
        static::assertSame(
            "key: value\n",
            $block->filter('pre.code-sample .code-sample-code')->text(normalizeWhitespace: false),
        );
    }
}
