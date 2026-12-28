<?php

declare(strict_types=1);

namespace Flow\Website\Controller;

use Flow\Website\Model\Documentation\DSLDefinition;
use Flow\Website\Model\Documentation\Page;
use Flow\Website\Model\Documentation\Signature;
use Flow\Website\Model\Documentation\Type;
use Flow\Website\Service\Documentation\ApiReference;
use Flow\Website\Service\Documentation\DSLDefinitions;
use Flow\Website\Service\Documentation\Pages;
use Flow\Website\Service\Examples;
use Flow\Website\Service\Manifest\Manifest;
use Flow\Website\Service\Manifest\PackageMeta;
use Flow\Website\WorkShop\Listings;
use Symfony\Bundle\FrameworkBundle\Controller\AbstractController;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Routing\Attribute\Route;

use function array_column;
use function array_combine;
use function array_diff_key;
use function array_filter;
use function array_flip;
use function array_key_exists;
use function array_key_last;
use function array_keys;
use function array_map;
use function array_sum;
use function array_values;
use function arsort;
use function count;
use function explode;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function ksort;
use function ltrim;
use function str_starts_with;
use function strlen;
use function strrpos;
use function strval;
use function substr;

final class DocumentationController extends AbstractController
{
    public function __construct(
        private readonly Pages $pages,
        private readonly DSLDefinitions $dslDefinitions,
        private readonly Examples $examples,
        private readonly PackageMeta $packageMeta,
    ) {}

    #[Route('/documentation/api/', name: 'documentation_api_hub')]
    public function apiHub(ApiReference $apiReference): Response
    {
        return $this->render('documentation/api/hub.html.twig', $this->hubPage($apiReference));
    }

    #[Route('/documentation/api/type/{slug}/', name: 'documentation_api_type')]
    public function apiType(string $slug, ApiReference $apiReference, Manifest $manifest): Response
    {
        $type = $apiReference->type($apiReference->idAt('type', $slug) ?? '') ?? throw $this->createNotFoundException();

        return $this->render('documentation/api/class.html.twig', $this->classPage($type, $apiReference, $manifest));
    }

    #[Route('/documentation/api/namespace/{slug}/', name: 'documentation_api_namespace')]
    public function apiNamespace(string $slug, ApiReference $apiReference, Manifest $manifest): Response
    {
        $namespace = trim($apiReference->idAt('namespace', $slug) ?? throw $this->createNotFoundException(), '\\');

        foreach ($apiReference->packages() as $package) {
            if ($apiReference->namespaceNode($package['name'], $namespace) !== null) {
                return $this->namespacePage($apiReference, $manifest, $package['name'], $namespace, false);
            }
        }

        $functions = $this->dslDefinitions->inNamespace($namespace)->all();

        return $this->namespacePage(
            $apiReference,
            $manifest,
            type_string()->assert(($functions[0] ?? throw $this->createNotFoundException())->data()['package']),
            $namespace,
            false,
        );
    }

    #[Route('/documentation/api/package/{vendor}/{name}/', name: 'documentation_api_package')]
    public function apiPackage(string $vendor, string $name, ApiReference $apiReference, Manifest $manifest): Response
    {
        $packageName = $apiReference->idAt('package', $vendor . '/' . $name) ?? throw $this->createNotFoundException();

        return $this->namespacePage(
            $apiReference,
            $manifest,
            $packageName,
            $apiReference->rootNamespace($packageName),
            true,
        );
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
        return $this->render('documentation/navigation_left.html.twig', [
            'examples' => $this->examples,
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
        $workShop = $page->workShop();

        return $this->render('documentation/page.html.twig', [
            'page' => $page,
            'searchFacets' => $this->pageFacets($page),
            'listing' => $workShop === null ? null : new Listings()->findBySlug($workShop['listing']),
        ]);
    }

    /**
     * @param array<array-key, mixed> $type
     *
     * @return array<string, mixed>
     */
    private function classPage(array $type, ApiReference $apiReference, Manifest $manifest): array
    {
        $name = type_string()->assert($type['name']);
        $packageName = type_string()->assert($type['package']);
        $methods = type_list(type_map(type_string(), type_mixed()))->assert($type['methods']);
        $staticMethods = type_list(type_map(type_string(), type_mixed()))->assert($type['static_methods']);
        $inherited = type_list(type_map(type_string(), type_string()))->assert($type['inherited_methods']);
        $referenced = [
            ...($type['parent'] !== null ? [type_string()->assert($type['parent'])] : []),
            ...type_list(type_string())->assert($type['interfaces']),
            ...type_list(type_string())->assert($type['traits']),
            ...array_column($inherited, 'declaring_class'),
        ];
        $signatures = [];
        $signatureLinks = [];
        $namespace = substr($name, 0, (int) strrpos($name, '\\'));
        $aliasLinks = $apiReference->aliasLinks($name);
        $docs = ['type' => $apiReference->linkedDocSections(
            $apiReference->docSections(type_optional(type_string())->assert($type['doc_comment'])),
            [],
            $namespace,
            $packageName,
            $aliasLinks,
        )];

        foreach ([...$staticMethods, ...$methods] as $index => $method) {
            $methodName = type_string()->assert($method['name']);
            $signatures[$methodName] = new Signature($method)->toString(
                implode(' ', array_filter([
                    'public',
                    ($method['abstract'] ?? false) === true ? 'abstract' : null,
                    ($method['final'] ?? false) === true ? 'final' : null,
                    $index < count($staticMethods) ? 'static' : null,
                    'function',
                ]))
                    . ' ',
            );
            $signatureLinks[$methodName] = $this->typeLinks($apiReference, new Signature($method));
            $methodSections = $apiReference->docSections(type_optional(type_string())->assert($method['doc_comment']));
            $docs['methods'][$methodName] = $apiReference->linkedDocSections(
                $methodSections,
                new Signature($method)->referencedTypes(),
                $namespace,
                $packageName,
                array_diff_key($aliasLinks, array_flip(array_column($methodSections['aliases'], 'variable'))),
            );
        }

        foreach (type_list(type_map(type_string(), type_mixed()))->assert($type['properties']) as $property) {
            $docs['properties'][type_string()->assert($property['name'])] = $apiReference->docSections(
                type_optional(type_string())->assert($property['doc_comment']),
            );
        }

        $links = [];

        foreach ($referenced as $referencedName) {
            $address = $apiReference->address('\\' . $referencedName);

            if ($address !== null) {
                $links[$referencedName] = $address;
            }
        }

        $creators = array_map(fn(DSLDefinition $definition): array => [
            'name' => $definition->name(),
            'url' => type_string()->assert($apiReference->address(type_string()->assert($definition->data()['id']))),
        ], $apiReference->createdBy($name));
        $typeUrl = static fn(string $typeName): ?string => $apiReference->address('\\' . $typeName);
        $methodReference =
            /** @param array{type: string, method: string} $reference */
            static fn(array $reference): array => [
                'type' => $reference['type'],
                'short_type' => substr($reference['type'], (int) strrpos($reference['type'], '\\') + 1),
                'namespace' => substr($reference['type'], 0, (int) strrpos($reference['type'], '\\')),
                'method' => $reference['method'],
                'url' => $apiReference->address('\\' . $reference['type'] . '::' . $reference['method'] . '()'),
            ];

        $line = type_optional(type_integer())->assert($type['line']);
        $sourceFileUrl = 'https://github.com/flow-php/flow/blob/1.x/' . type_string()->assert($type['repository_path']);

        return [
            'type' => $type,
            'short_name' => substr($name, (int) strrpos($name, '\\') + 1),
            'namespace' => $namespace,
            'source_url' => $sourceFileUrl . ($line !== null ? '#L' . $line : ''),
            'source_file_url' => $sourceFileUrl,
            'signatures' => $signatures,
            'signature_links' => $signatureLinks,
            'docs' => $docs,
            'supertype_arguments' => $apiReference->supertypeArguments($docs['type']['tags']),
            'links' => $links,
            'anchors' => array_merge(...array_map(
                static fn(string $key): array => array_combine(
                    array_map(static fn(array $member): string => type_string()->assert(
                        $member['id'],
                    ), type_list(type_map(type_string(), type_mixed()))->assert($type[$key] ?? [])),
                    array_map(
                        static fn(
                            array $member,
                        ): string => type_string()->assert($apiReference->anchor(type_string()->assert($member['id']))),
                        type_list(type_map(type_string(), type_mixed()))->assert($type[$key] ?? []),
                    ),
                ),
                ['methods', 'static_methods', 'properties', 'constants', 'cases'],
            )),
            'inherited_urls' => array_map(static fn(array $inherited): ?string => $apiReference->address(
                '\\'
                . type_string()->assert($inherited['declaring_class'])
                . '::'
                . type_string()->assert($inherited['name'])
                . '()',
            ), type_list(type_map(type_string(), type_mixed()))->assert($type['inherited_methods'])),
            'creators' => $creators,
            'implementers' => array_map(static fn(string $implementer): array => [
                'name' => $implementer,
                'short_name' => substr($implementer, (int) strrpos($implementer, '\\') + 1),
                'namespace' => substr($implementer, 0, (int) strrpos($implementer, '\\')),
                'kind' => $apiReference->type('\\' . $implementer)['kind'] ?? 'class',
                'url' => $typeUrl($implementer),
            ], $apiReference->implementersOf($name)),
            'returned_by' => array_map($methodReference, $apiReference->returnedBy($name)),
            'thrown_by' => array_map($methodReference, $apiReference->thrownBy($name)),
            'package_documentation_url' => type_optional(type_string())
                ->assert(
                    type_map(type_string(), type_mixed())->assert(
                        $manifest->byName($packageName)['links'] ?? [],
                    )['documentation'] ?? null,
                ),
            'nav' => $this->namespaceNavigation($apiReference, $packageName, $namespace, $name, $manifest),
        ];
    }

    /**
     * @return array<string, mixed>
     */
    private function hubPage(ApiReference $apiReference): array
    {
        $kinds = ['core' => 'Core', 'adapter' => 'Adapters', 'lib' => 'Libraries', 'bridge' => 'Bridges'];
        $groups = ['cli' => 'core'];
        $packages = [];
        $sections = [];

        foreach ($apiReference->packages() as $package) {
            $entry = [...$package, 'url' => type_string()->assert($apiReference->address($package['name']))];
            $packages[$package['name']] = $entry;
            $sections[$groups[$entry['kind']] ?? $entry['kind']][] = $entry;
        }

        $entryPoints = [];

        foreach ([
            'DataFrame' => 'Flow\\ETL\\API\\DataFrame',
            'Flow' => 'Flow\\ETL\\Flow',
            'Rows' => 'Flow\\ETL\\Values\\Rows',
            'Schema' => 'Flow\\ETL\\Values\\Schema',
        ] as $label => $typeName) {
            $address = $apiReference->address('\\' . $typeName);

            if ($address !== null) {
                $entryPoints[] = ['label' => $label, 'url' => $address];
            }
        }

        $technologyCounts = [];

        foreach ($packages as $entry) {
            foreach ($entry['technologies'] as $technology) {
                $technologyCounts[$technology] = ($technologyCounts[$technology] ?? 0) + 1;
            }
        }

        ksort($technologyCounts);

        return [
            'kind_counts' => array_filter(array_combine(
                array_values($kinds),
                array_map(static fn(string $kind): int => count($sections[$kind] ?? []), array_keys($kinds)),
            )),
            'technology_counts' => $technologyCounts,
            'totals' => [
                'packages' => count($packages),
                'functions' => array_sum(array_column($packages, 'functions')),
                'types' => array_sum(array_column($packages, 'types')),
            ],
            'entry_points' => [
                [
                    'label' => 'DSL functions',
                    'url' => type_string()->assert($apiReference->address('\\Flow\\ETL\\DSL\\')),
                ],
                ...$entryPoints,
            ],
            'sections' => array_values(array_filter(
                array_map(
                    static fn(string $label, string $kind): array => [
                        'kind' => $kind,
                        'label' => $label,
                        'packages' => $sections[$kind] ?? [],
                    ],
                    $kinds,
                    array_keys($kinds),
                ),
                static fn(array $section): bool => $section['packages'] !== [],
            )),
        ];
    }

    /**
     * @return array<string, mixed>
     */
    private function definitionDocs(ApiReference $apiReference, DSLDefinition $definition): array
    {
        return $apiReference->linkedDocSections(
            $apiReference->docSections(
                type_optional(type_string())->assert($definition->data()['doc_comment'] ?? null),
            ),
            new Signature($definition->data())->referencedTypes(),
            type_string()->assert($definition->data()['namespace']),
            type_optional(type_string())->assert($definition->data()['package'] ?? null),
        );
    }

    /**
     * @return array{docs: array<string, array<string, mixed>>, links: array<string, array<string, string>>}
     */
    private function signatureCards(ApiReference $apiReference, DSLDefinitions $definitions): array
    {
        $cards = ['docs' => [], 'links' => []];

        foreach ($definitions->all() as $definition) {
            $cards['docs'][$definition->name()] = $this->definitionDocs($apiReference, $definition);
            $cards['links'][$definition->name()] = $this->typeLinks($apiReference, new Signature($definition->data()));
        }

        return $cards;
    }

    private function namespacePage(
        ApiReference $apiReference,
        Manifest $manifest,
        string $packageName,
        string $namespace,
        bool $isPackagePage,
    ): Response {
        $package = $manifest->byName($packageName) ?? [];

        return $this->render('documentation/api/namespace.html.twig', [
            'package_name' => $packageName,
            'namespace' => $namespace,
            'is_package_page' => $isPackagePage,
            'documentation_url' => $isPackagePage
                ? type_map(type_string(), type_string())->assert($package['links'] ?? [])['documentation'] ?? null
                : null,
            'github_url' => $isPackagePage && array_key_exists('path', $package)
                ? 'https://github.com/flow-php/flow/tree/1.x/' . type_string()->assert($package['path'])
                : null,
            'nav' => $this->namespaceNavigation(
                $apiReference,
                $packageName,
                $namespace,
                null,
                $manifest,
                $isPackagePage,
            ),
            ...$this->namespaceFunctions($apiReference, $isPackagePage ? null : $namespace),
        ]);
    }

    /**
     * @return array{function_groups: list<array{label: string, slug: string, definitions: list<DSLDefinition>}>, function_rows: list<array{name: string, url: string, group: string}>, docs: array<string, array<string, mixed>>, links: array<string, array<string, string>>}
     */
    private function namespaceFunctions(ApiReference $apiReference, ?string $namespace): array
    {
        $definitions = $namespace === null
            ? $this->dslDefinitions->inNamespace('')
            : $this->dslDefinitions->inNamespace($namespace);
        $groups = array_map(static fn(Type $type): array => [
            'label' => $type->value,
            'slug' => $type->slug(),
            'definitions' => $definitions->onlyType($type)->all(),
        ], $definitions->types());
        $rows = [];

        foreach ($groups as $group) {
            foreach ($group['definitions'] as $definition) {
                $rows[] = [
                    'name' => $definition->name(),
                    'url' => '#function_' . $definition->name(),
                    'group' => $group['slug'],
                ];
            }
        }

        return [
            'function_groups' => $groups,
            'function_rows' => $rows,
            ...$this->signatureCards($apiReference, $definitions),
        ];
    }

    /**
     * @return array<string, string>
     */
    private function typeLinks(ApiReference $apiReference, Signature $signature): array
    {
        $links = [];

        foreach ($signature->referencedTypes() as $shortName => $fullName) {
            $address = $apiReference->address('\\' . $fullName);

            if ($address !== null) {
                $links[$shortName] = $address;
            }
        }

        return $links;
    }

    /**
     * @return null|array{name: string, url: string, types: int, functions: int, functions_url: null|string, function_namespaces: list<array{namespace: string, count: int, url: string}>}
     */
    private function referencePackage(ApiReference $apiReference, string $packageName): ?array
    {
        foreach ($apiReference->packages() as $package) {
            if ($package['name'] === $packageName) {
                $functionNamespaces = $this->functionNamespaces($apiReference, $packageName);

                return [
                    'name' => $packageName,
                    'url' => type_string()->assert($apiReference->address($package['name'])),
                    'types' => $package['types'],
                    'functions' => $package['functions'],
                    'functions_url' => $functionNamespaces[0]['url'] ?? null,
                    'function_namespaces' => $functionNamespaces,
                ];
            }
        }

        return null;
    }

    /**
     * @return list<array{namespace: string, count: int, url: string}>
     */
    private function functionNamespaces(ApiReference $apiReference, string $packageName): array
    {
        $counts = [];

        foreach ($this->dslDefinitions->all() as $definition) {
            if (($definition->data()['package'] ?? null) === $packageName) {
                $namespace = type_string()->assert($definition->data()['namespace']);
                $counts[$namespace] = ($counts[$namespace] ?? 0) + 1;
            }
        }

        arsort($counts);

        return array_map(
            static fn(string $namespace, int $count): array => [
                'namespace' => $namespace,
                'count' => $count,
                'url' => type_string()->assert($apiReference->address('\\' . $namespace . '\\')),
            ],
            array_map(strval(...), array_keys($counts)),
            array_values($counts),
        );
    }

    /**
     * @return array<string, mixed>
     */
    private function namespaceNavigation(
        ApiReference $apiReference,
        string $packageName,
        string $namespace,
        ?string $currentType,
        Manifest $manifest,
        bool $isPackagePage = false,
    ): array {
        $root = $apiReference->rootNamespace($packageName);
        $node = $apiReference->namespaceNode($packageName, $namespace) ?? [
            'namespace' => $namespace,
            'count' => 0,
            'children' => [],
        ];
        $namespaceUrl = static fn(string $listed): string => type_string()->assert($apiReference->address(
            '\\' . $listed . '\\',
        ));
        $parentNamespace = substr($namespace, 0, (int) strrpos($namespace, '\\'));
        $parentUrl = $namespace === $root ? null : $apiReference->address('\\' . $parentNamespace . '\\');

        $breadcrumb = [
            ['label' => 'Reference', 'url' => $this->generateUrl('documentation_api_hub')],
            ['label' => $packageName, 'url' => $apiReference->address($packageName)],
        ];

        if (!$isPackagePage) {
            $level = '';

            foreach (explode('\\', $namespace) as $segment) {
                $level = ltrim($level . '\\' . $segment, '\\');
                $breadcrumb[] = ['label' => $segment, 'url' => $apiReference->address('\\' . $level . '\\')];
            }
        }

        if ($currentType !== null) {
            $breadcrumb[] = ['label' => substr($currentType, strlen($namespace) + 1), 'url' => null];
        } else {
            $breadcrumb[array_key_last($breadcrumb)]['url'] = null;
        }

        $sourceRoot = type_string()->assert($manifest->byName($packageName)['path'] ?? '') . '/src/';

        return [
            'breadcrumb' => $breadcrumb,
            'package' => $this->referencePackage($apiReference, $packageName),
            'parent' => $parentUrl === null ? null : ['namespace' => $parentNamespace, 'url' => $parentUrl],
            'full_name' => $currentType ?? $namespace,
            'source_root' => $sourceRoot,
            'heading' => ['namespace' => $namespace, 'count' => $node['count'], 'url' => $namespaceUrl($namespace)],
            'children' => array_map(static fn(array $child): array => [
                'segment' => $child['segment'],
                'count' => $child['count'],
                'url' => $namespaceUrl($child['namespace']),
            ], $node['children']),
            'types' => array_map(
                fn(array $listedType): array => [
                    'name' => substr(type_string()->assert($listedType['name']), strlen($namespace) + 1),
                    'kind' => $listedType['kind'],
                    'url' => $apiReference->address(type_string()->assert($listedType['id'])),
                    'current' => $listedType['name'] === $currentType,
                    'source' => str_starts_with(type_string()->assert($listedType['repository_path']), $sourceRoot)
                        ? substr(type_string()->assert($listedType['repository_path']), strlen($sourceRoot))
                        : type_string()->assert($listedType['repository_path']),
                    'source_url' =>
                        'https://github.com/flow-php/flow/blob/1.x/'
                            . type_string()->assert($listedType['repository_path']),
                    'summary' => explode(
                        "\n",
                        $apiReference->docSections(
                            type_optional(type_string())->assert($listedType['doc_comment'] ?? null),
                        )['description'][0] ?? '',
                    )[0],
                ],
                $apiReference->typesByNamespace($packageName)[$namespace] ?? [],
            ),
        ];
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
