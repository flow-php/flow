<?php

declare(strict_types=1);

namespace Flow\Website\Service\Markdown;

use InvalidArgumentException;
use League\CommonMark\Extension\CommonMark\Node\Block\FencedCode;
use League\CommonMark\Node\Node;
use League\CommonMark\Renderer\ChildNodeRendererInterface;
use League\CommonMark\Renderer\NodeRendererInterface;
use Twig\Environment;

class FlowCodeRenderer implements NodeRendererInterface
{
    public function __construct(
        private readonly Environment $twig,
    ) {}

    public function render(Node $node, ChildNodeRendererInterface $childRenderer): string
    {
        if (!$node instanceof FencedCode) {
            throw new InvalidArgumentException('Incompatible node type: ' . $node::class);
        }

        return $this->twig->render('partials/code_sample.html.twig', [
            'code' => $node->getLiteral(),
            'language' => $node->getInfoWords()[0] ?? '',
            'copy_kind' => 'documentation',
            'code_id' => 'code-' . substr(hash('xxh3', $node->getLiteral()), 0, 12),
        ]);
    }
}
