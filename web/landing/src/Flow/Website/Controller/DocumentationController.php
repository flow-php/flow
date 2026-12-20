<?php

declare(strict_types=1);

namespace Flow\Website\Controller;

use Flow\ETL\API\DataFrame;
use Flow\ETL\Flow;
use Flow\Website\Model\Documentation\DSLDefinition;
use Flow\Website\Model\Documentation\Module;
use Flow\Website\Model\Documentation\Page;
use Flow\Website\Service\Documentation\DSLDefinitions;
use Flow\Website\Service\Documentation\Pages;
use Flow\Website\Service\Examples;
use Flow\Website\Service\Manifest\PackageMeta;
use Symfony\Bundle\FrameworkBundle\Controller\AbstractController;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Routing\Attribute\Route;

use function array_column;
use function array_intersect;
use function file_exists;
use function file_get_contents;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_string;
use function is_file;
use function lcfirst;
use function method_exists;
use function str_ends_with;
use function str_replace;
use function ucwords;

final class DocumentationController extends AbstractController
{
    public function __construct(
        private readonly Pages $pages,
        private readonly DSLDefinitions $dslDefinitions,
        private readonly Examples $examples,
        private readonly PackageMeta $packageMeta,
    ) {}

    #[Route('/documentation/api/{page}', name: 'documentation_api', requirements: ['page' => '.*'])]
    public function apiPage(string $page): Response
    {
        $projectDir = type_string()->assert($this->getParameter('kernel.project_dir'));
        $docsDir = $projectDir . '/build/documentation/api';

        if (!file_exists($docsDir . '/' . $page) || !is_file($docsDir . '/' . $page)) {
            if (!str_ends_with($page, '.html')) {
                return $this->redirectToRoute('documentation_api', ['page' => $page . '/index.html']);
            }
        }

        if (file_exists($docsDir . '/' . $page)) {
            $extension = pathinfo($docsDir . '/' . $page, PATHINFO_EXTENSION);

            $contentType = match ($extension) {
                'css' => 'text/css',
                'js' => 'application/javascript',
                default => 'text/html',
            };

            $body = type_string()->assert(file_get_contents($docsDir . '/' . $page));

            if ($extension === 'html') {
                $body = str_replace(
                    '</head>',
                    '<link rel="stylesheet" href="/styles/api-overrides.css"></head>',
                    $body,
                );
            }

            return new Response($body, 200, [
                'Content-Type' => $contentType,
            ]);
        }

        throw $this->createNotFoundException();
    }

    #[Route('/documentation/dsl/{module}/{function}/', name: 'documentation_dsl_function')]
    public function dslFunction(string $module, string $function): Response
    {
        $modules = $this->dslDefinitions->modules();

        $definition = $this->dslDefinitions->fromModule(Module::fromName($module))->get($function);

        if ($definition === null) {
            throw $this->createNotFoundException();
        }

        $examples = [];

        foreach ($definition->examples() as $example) {
            $examples[] = [
                'code' => $this->examples->code($example->topic, $example->name, $example->option),
                'topic' => $example->topic,
                'name' => $example->name,
                'option' => $example->option,
            ];
        }

        return $this->render('documentation/dsl/function.html.twig', [
            'module_name' => $module,
            'modules' => $modules,
            'definition' => $definition,
            'examples' => $examples,
            'types' => $this->dslDefinitions->types(),
            'searchFacets' => $this->dslFacets($module),
            'pipeStep' => $this->pipeStep($definition),
        ]);
    }

    #[Route('/documentation/dsl/', name: 'documentation_dsl_index')]
    #[Route('/documentation/dsl/{module}/', name: 'documentation_dsl')]
    public function dslModule(string $module = 'core'): Response
    {
        $modules = $this->dslDefinitions->modules();

        return $this->render('documentation/dsl.html.twig', [
            'module_name' => $module,
            'modules' => $modules,
            'definitions' => $this->dslDefinitions->fromModule(Module::fromName($module)),
            'types' => $this->dslDefinitions->types(),
            'searchFacets' => $this->dslFacets($module),
        ]);
    }

    #[Route('/documentation/', name: 'documentation', options: ['sitemap' => true])]
    public function index(): Response
    {
        $page = $this->pages->get('introduction.md');

        return $this->render('documentation/page.html.twig', [
            'page' => $page,
            'searchFacets' => $this->pageFacets($page),
        ]);
    }

    public function navigationLeft(string $currentPath = ''): Response
    {
        $modules = $this->dslDefinitions->modules();

        return $this->render('documentation/navigation_left.html.twig', [
            'examples' => $this->examples,
            'modules' => $modules,
            'types' => $this->dslDefinitions->types(),
            'currentPath' => $currentPath,
        ]);
    }

    public function navigationRight(string $currentPath = ''): Response
    {
        return $this->render('documentation/navigation_right.html.twig', [
            'currentPath' => $currentPath,
        ]);
    }

    #[Route('/documentation/{path}/', name: 'documentation_page', requirements: ['path' => '.*'], priority: -100)]
    public function page(string $path): Response
    {
        if (!$this->pages->exists($path)) {
            throw $this->createNotFoundException('Documentation page not found: ' . $path);
        }

        $page = $this->pages->get($path);

        return $this->render('documentation/page.html.twig', [
            'page' => $page,
            'searchFacets' => $this->pageFacets($page),
        ]);
    }

    /**
     * @return null|array{method?: array{call: string, url: string}}
     */
    private function pipeStep(DSLDefinition $definition): ?array
    {
        $returnNamespaces = array_column(
            type_list(type_map(type_string(), type_mixed()))->assert($definition->data()['return_type'] ?? []),
            'namespace',
        );

        if (array_intersect($returnNamespaces, ['Flow\\ETL\\API\\Pipe', 'Flow\\ETL\\API\\Transformation']) === []) {
            return null;
        }

        $method = lcfirst(str_replace('_', '', ucwords($definition->name(), '_')));

        foreach (['DataFrame' => DataFrame::class, 'Flow' => Flow::class] as $owner => $class) {
            if (method_exists($class, $method)) {
                return ['method' => [
                    'call' => $owner . '::' . $method . '()',
                    'url' =>
                        $this->generateUrl('documentation_api', [
                            'page' => 'core/classes/' . str_replace('\\', '-', $class) . '.html',
                        ])
                            . '#method_'
                            . $method,
                ]];
            }
        }

        return [];
    }

    /**
     * @return array{kind: string, component?: string}
     */
    private function dslFacets(string $module): array
    {
        $facets = ['kind' => 'DSL'];

        $component = $this->packageMeta->forDslModule($module);

        if ($component !== null) {
            $facets['component'] = $component;
        }

        return $facets;
    }

    /**
     * @return array{kind: string, component?: string}
     */
    private function pageFacets(Page $page): array
    {
        $facets = ['kind' => 'Docs'];

        $packageName = $page->package();
        $component = $packageName === null ? null : $this->packageMeta->forPackage($packageName);

        if ($component !== null) {
            $facets['component'] = $component;
        }

        return $facets;
    }
}
