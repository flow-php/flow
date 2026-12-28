<?php

declare(strict_types=1);

namespace Flow\Website\Service\Markdown;

use InvalidArgumentException;
use League\CommonMark\Extension\CommonMark\Node\Inline\Link;
use League\CommonMark\Node\Node;
use League\CommonMark\Renderer\ChildNodeRendererInterface;
use League\CommonMark\Renderer\NodeRendererInterface;
use League\CommonMark\Util\HtmlElement;

use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_union;

class FlowLinkRenderer implements NodeRendererInterface
{
    public function __construct() {}

    public static function pageHref(string $href): string
    {
        $urlParts = parse_url($href);

        if (isset($urlParts['scheme']) || isset($urlParts['host'])) {
            return $href;
        }

        $href = type_string()->assert(preg_replace('/\.md(?=$|[?#])/', '', $href));

        if (!str_starts_with($href, '/') || str_starts_with($href, '/src')) {
            return $href;
        }

        $path = substr($href, offset: 0, length: strcspn($href, '?#'));

        if (str_ends_with($path, '/') || preg_match('/\.[a-z][a-z0-9]*$/i', $path) === 1) {
            return $href;
        }

        return $path . '/' . substr($href, strlen($path));
    }

    public function render(Node $node, ChildNodeRendererInterface $childRenderer)
    {
        if (!$node instanceof Link) {
            throw new InvalidArgumentException('Incompatible node type: ' . $node::class);
        }

        $attrs = [];

        foreach (type_map(type_string(), type_union(
            type_string(),
            type_list(type_string()),
            type_boolean(),
        ))->assert($node->data->get('attributes')) as $name => $value) {
            $attrs[(string) $name] = $value;
        }

        $node->setUrl(self::pageHref($node->getUrl()));

        if (str_starts_with($node->getUrl(), '/src')) {
            $node->setUrl('https://github.com/flow-php/flow/blob/1.x' . $node->getUrl());
            $attrs['target'] = '_blank';
        }

        $attrs['href'] = $node->getUrl();

        $title = $node->getTitle();

        if ($title !== null && $title !== '') {
            $attrs['title'] = $title;
        }

        return new HtmlElement('a', $attrs, $childRenderer->renderNodes($node->children()));
    }
}
