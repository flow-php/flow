<?php

declare(strict_types=1);

namespace Flow\Website\Controller;

use Flow\Website\Model\Documentation\Page;
use Flow\Website\Model\TagCounts;
use Flow\Website\Service\Documentation\Pages;
use Flow\Website\Service\Examples;
use Flow\Website\Service\Examples\ExampleNotFound;
use Symfony\Bundle\FrameworkBundle\Controller\AbstractController;
use Symfony\Component\DependencyInjection\Attribute\Autowire;
use Symfony\Component\HttpFoundation\BinaryFileResponse;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Routing\Attribute\Route;

use function array_filter;
use function array_values;
use function file_exists;
use function implode;
use function in_array;
use function usort;

final class ExamplesController extends AbstractController
{
    public function __construct(
        private readonly Examples $examples,
        #[Autowire(service: 'guides.pages')]
        private readonly Pages $guides,
    ) {}

    #[Route(
        '/playground/{topic}/{example}/data/{path}',
        name: 'example_data',
        requirements: ['path' => '.+'],
        priority: 15,
    )]
    public function data(string $topic, string $example, string $path): Response
    {
        $filePath = $this->examples->dataFilePath($topic, $example, $path);

        if (null === $filePath || !file_exists($filePath)) {
            throw $this->createNotFoundException();
        }

        return new BinaryFileResponse($filePath);
    }

    #[Route('/{topic}/{example}/', name: 'example', priority: -140)]
    public function example(string $topic, string $example): Response
    {
        try {
            $firstOption = $this->examples->firstOption($topic, $example);

            return $this->render('example/index.html.twig', [
                'topicsNavigation' => $this->examples->topicsNavigation(),
                'examplesNavigation' => $this->examples->examplesNavigation($topic),
                'optionsNavigation' => $this->examples->optionsNavigation($topic, $example),
                'currentTopic' => $topic,
                'currentExample' => $example,
                'currentOption' => null,
                'topicMeta' => $this->examples->meta($topic),
                'pageMeta' => $this->examples->meta($topic, $example, $firstOption),
                'description' => $this->examples->description($topic, $example, $firstOption),
                'documentation' => $this->examples->documentation($topic, $example, $firstOption),
                'code' => $this->examples->code($topic, $example, $firstOption),
                'playgroundUrl' => $this->examples->playgroundUrl($topic, $example, $firstOption),
                'guides' => $this->guidesUsing(implode('/', array_filter([$topic, $example, $firstOption]))),
            ]);
        } catch (ExampleNotFound) {
            throw $this->createNotFoundException();
        }
    }

    #[Route('/examples/', name: 'examples', options: ['sitemap' => true], priority: 10)]
    public function index(): Response
    {
        $cards = $this->examples->cards();
        $counts = TagCounts::fromCards($cards);

        return $this->render('example/hub.html.twig', [
            'cards' => $cards,
            'actions' => $counts->actions(),
            'tags' => $counts->tags(),
        ]);
    }

    #[Route('/playground/{topic}/{example}/{option}/', name: 'example_option_playground', priority: 10)]
    public function exampleOptionPlayground(string $topic, string $example, string $option): Response
    {
        try {
            return $this->render('example/playground.html.twig', [
                'topic' => $topic,
                'example' => $example,
                'option' => $option,
                'code' => $this->examples->code($topic, $example, $option),
                'data_files' => $this->examples->dataFiles($topic, $example, $option),
                'backUrl' => $this->generateUrl('example_option', [
                    'topic' => $topic,
                    'example' => $example,
                    'option' => $option,
                ]),
            ]);
        } catch (ExampleNotFound) {
            throw $this->createNotFoundException();
        }
    }

    #[Route('/playground/{topic}/{example}/', name: 'example_playground', priority: 5)]
    public function examplePlayground(string $topic, string $example): Response
    {
        try {
            $firstOption = $this->examples->firstOption($topic, $example);

            return $this->render('example/playground.html.twig', [
                'topic' => $topic,
                'example' => $example,
                'option' => $firstOption,
                'code' => $this->examples->code($topic, $example, $firstOption),
                'data_files' => $this->examples->dataFiles($topic, $example, $firstOption),
                'backUrl' => $this->generateUrl($firstOption ? 'example_option' : 'example', array_filter([
                    'topic' => $topic,
                    'example' => $example,
                    'option' => $firstOption,
                ])),
            ]);
        } catch (ExampleNotFound) {
            throw $this->createNotFoundException();
        }
    }

    #[Route('/{topic}/{example}/{option}/', name: 'example_option', priority: -150)]
    public function option(string $topic, string $example, string $option): Response
    {
        try {
            return $this->render('example/index.html.twig', [
                'topicsNavigation' => $this->examples->topicsNavigation(),
                'examplesNavigation' => $this->examples->examplesNavigation($topic),
                'optionsNavigation' => $this->examples->optionsNavigation($topic, $example),
                'currentTopic' => $topic,
                'currentExample' => $example,
                'currentOption' => $option,
                'topicMeta' => $this->examples->meta($topic),
                'pageMeta' => $this->examples->meta($topic, $example, $option),
                'description' => $this->examples->description($topic, $example, $option),
                'documentation' => $this->examples->documentation($topic, $example, $option),
                'code' => $this->examples->code($topic, $example, $option),
                'playgroundUrl' => $this->examples->playgroundUrl($topic, $example, $option),
                'guides' => $this->guidesUsing($topic . '/' . $example . '/' . $option),
            ]);
        } catch (ExampleNotFound) {
            throw $this->createNotFoundException();
        }
    }

    #[Route(
        '/playground/{topic}/{example}/{option}/data/{path}',
        name: 'example_option_data',
        requirements: ['path' => '.+'],
        priority: 20,
    )]
    public function optionData(string $topic, string $example, string $option, string $path): Response
    {
        $filePath = $this->examples->dataFilePath($topic, $example, $path, $option);

        if (null === $filePath || !file_exists($filePath)) {
            throw $this->createNotFoundException();
        }

        return new BinaryFileResponse($filePath);
    }

    /**
     * @return list<Page>
     */
    private function guidesUsing(string $examplePath): array
    {
        $guides = array_values(array_filter($this->guides->all(), static fn(Page $guide): bool => in_array(
            $examplePath,
            $guide->examples(),
            true,
        )));

        usort($guides, static fn(Page $left, Page $right): int => $left->path <=> $right->path);

        return $guides;
    }
}
