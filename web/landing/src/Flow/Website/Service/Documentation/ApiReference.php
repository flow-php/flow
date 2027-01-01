<?php

declare(strict_types=1);

namespace Flow\Website\Service\Documentation;

use Flow\Website\Model\Documentation\DSLDefinition;
use Flow\Website\Service\Manifest\Manifest;

use function array_filter;
use function array_key_exists;
use function array_keys;
use function array_map;
use function array_pop;
use function array_slice;
use function array_sum;
use function array_values;
use function base64_decode;
use function count;
use function explode;
use function file_get_contents;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function implode;
use function in_array;
use function json_decode;
use function ksort;
use function ltrim;
use function mb_strtolower;
use function min;
use function preg_match;
use function preg_replace;
use function preg_split;
use function rtrim;
use function sort;
use function str_contains;
use function str_ends_with;
use function str_replace;
use function str_starts_with;
use function strcmp;
use function strlen;
use function strrpos;
use function strval;
use function substr;
use function trim;
use function usort;

use const PREG_SPLIT_DELIM_CAPTURE;
use const PREG_SPLIT_NO_EMPTY;

/**
 * @type DocSegment = array{text: string, url: ?string, fqn: ?string, code?: true}
 * @type DocBlock = array{kind: 'list'|'pre'|'text', text: string}
 * @type DocTag = array{name: string, variable: string, text: string}
 */
final class ApiReference
{
    public const array SUPERTYPE_TAGS = [
        'implements',
        'extends',
        'use',
        'template-implements',
        'template-extends',
        'template-use',
    ];

    private const string URL_PREFIX = '/documentation/api/';

    /**
     * @var null|array<string, list<string>>
     */
    private ?array $implementers = null;

    /**
     * @var null|array<string, list<array{type: string, method: string}>>
     */
    private ?array $returners = null;

    /**
     * @var null|array<string, list<array{type: string, method: string}>>
     */
    private ?array $throwers = null;

    /**
     * @var null|array<string, list<string>>
     */
    private ?array $typesByShortName = null;

    /**
     * @var null|array{type: array<string, string>, namespace: array<string, string>, anchor: array<string, string>}
     */
    private ?array $ids = null;

    /**
     * @var null|list<array{name: string, namespace: string, types: int, functions: int, description: ?string, kind: string, technologies: list<string>, documentation: ?string}>
     */
    private ?array $packages = null;

    /**
     * @var null|array<string, array<string, list<array<array-key, mixed>>>>
     */
    private ?array $typesByPackage = null;

    /**
     * @param array<string, array<array-key, mixed>> $typesByName
     * @param list<string> $packagesWithReference
     */
    private function __construct(
        private readonly array $typesByName,
        private readonly array $packagesWithReference,
        private readonly Manifest $manifest,
        private readonly DSLDefinitions $dslDefinitions,
    ) {}

    public static function fromJson(string $apiPath, Manifest $manifest, DSLDefinitions $dslDefinitions): self
    {
        $typesByName = [];

        foreach (type_list(type_map(type_string(), type_mixed()))
            ->assert(json_decode(
                type_string()->assert(file_get_contents($apiPath)),
                true,
                512,
                JSON_THROW_ON_ERROR,
            )) as $type) {
            $typesByName[type_string()->assert($type['name'])] = $type;
        }

        $packagesWithReference = [];

        foreach ($manifest->all() as $name => $package) {
            if (array_key_exists('api', type_map(type_string(), type_string())->assert($package['links'] ?? []))) {
                $packagesWithReference[] = $name;
            }
        }

        return new self($typesByName, $packagesWithReference, $manifest, $dslDefinitions);
    }

    public function address(string $id): ?string
    {
        $ids = $this->ids();

        if (in_array($id, $this->packagesWithReference, true)) {
            return self::pageAddress($id);
        }

        if (str_ends_with($id, '\\')) {
            return ($ids['namespace'][self::slug($id)] ?? null) === $id ? self::pageAddress($id) : null;
        }

        if (($ids['type'][self::slug($id)] ?? null) === $id) {
            return self::pageAddress($id);
        }

        $anchor = $this->anchor($id);

        if ($anchor === null) {
            return null;
        }

        $separator = strrpos($id, '::');
        $owner = $separator === false ? substr($id, 0, (int) strrpos($id, '\\') + 1) : substr($id, 0, $separator);
        $page = $this->address($owner);

        return $page === null ? null : $page . '#' . $anchor;
    }

    private static function pageAddress(string $pageId): string
    {
        if (!str_contains($pageId, '\\')) {
            return self::URL_PREFIX . 'package/' . $pageId . '/';
        }

        return self::URL_PREFIX . (str_ends_with($pageId, '\\') ? 'namespace/' : 'type/') . self::slug($pageId) . '/';
    }

    public function anchor(string $id): ?string
    {
        return $this->ids()['anchor'][$id] ?? null;
    }

    /**
     * @param 'namespace'|'package'|'type' $kind
     */
    public function idAt(string $kind, string $slug): ?string
    {
        if ($kind === 'package') {
            return in_array($slug, $this->packagesWithReference, true) ? $slug : null;
        }

        return $this->ids()[$kind][$slug] ?? null;
    }

    /**
     * @return null|array<array-key, mixed>
     */
    public function type(string $id): ?array
    {
        $type = $this->typesByName[ltrim($id, '\\')] ?? null;

        return $type !== null && in_array(type_string()->assert($type['package']), $this->packagesWithReference, true)
            ? $type
            : null;
    }

    /**
     * @return array<string, list<array<array-key, mixed>>>
     */
    public function typesByNamespace(string $packageName): array
    {
        return $this->typesByPackage()[$packageName] ?? [];
    }

    public function rootNamespace(string $packageName): string
    {
        $root = null;

        foreach (array_keys($this->typesByNamespace($packageName)) as $namespace) {
            $segments = explode('\\', $namespace);
            $root ??= $segments;
            $shared = 0;

            while ($shared < count($root) && $shared < count($segments) && $root[$shared] === $segments[$shared]) {
                $shared++;
            }

            $root = array_slice($root, 0, $shared);
        }

        return implode('\\', $root ?? []);
    }

    /**
     * @return null|array{namespace: string, count: int, children: list<array{segment: string, namespace: string, count: int}>}
     */
    public function namespaceNode(string $packageName, string $namespace): ?array
    {
        $counts = array_map(count(...), $this->typesByNamespace($packageName));
        $root = $this->rootNamespace($packageName);

        if ($namespace !== $root && !str_starts_with($namespace, $root . '\\')) {
            return null;
        }

        $count = 0;
        $children = [];

        foreach ($counts as $countedNamespace => $typeCount) {
            if ($countedNamespace === $namespace) {
                $count += $typeCount;
            } elseif (str_starts_with($countedNamespace, $namespace . '\\')) {
                $count += $typeCount;
                $segment = explode('\\', substr($countedNamespace, strlen($namespace) + 1))[0];
                $children[$segment] = ($children[$segment] ?? 0) + $typeCount;
            }
        }

        if ($count === 0) {
            return null;
        }

        ksort($children);

        return [
            'namespace' => $namespace,
            'count' => $count,
            'children' => array_map(
                static fn(string $segment, int $childCount): array => [
                    'segment' => $segment,
                    'namespace' => $namespace . '\\' . $segment,
                    'count' => $childCount,
                ],
                array_map(strval(...), array_keys($children)),
                array_values($children),
            ),
        ];
    }

    /**
     * @return array{type: array<string, string>, namespace: array<string, string>, anchor: array<string, string>}
     */
    private function ids(): array
    {
        if ($this->ids !== null) {
            return $this->ids;
        }

        $ids = ['type' => [], 'namespace' => [], 'anchor' => []];
        $anchors = [
            'methods' => 'method_',
            'static_methods' => 'method_',
            'properties' => 'property_',
            'constants' => 'constant_',
            'cases' => 'case_',
        ];

        foreach ($this->typesByName as $typeName => $type) {
            if ($this->type($typeName) === null) {
                continue;
            }

            $typeId = type_string()->assert($type['id']);
            $ids['type'][self::slug($typeId)] = $typeId;

            foreach ($anchors as $key => $prefix) {
                foreach (type_list(type_map(type_string(), type_mixed()))->assert($type[$key] ?? []) as $member) {
                    $ids['anchor'][type_string()->assert($member['id'])] =
                        $prefix . mb_strtolower(type_string()->assert($member['name']));
                }
            }
        }

        foreach ($this->packagesWithReference as $packageName) {
            foreach ([$this->rootNamespace($packageName), ...$this->namespacesBelowRoot($packageName)] as $namespace) {
                if ($namespace !== '') {
                    $ids['namespace'][self::slug('\\' . $namespace . '\\')] = '\\' . $namespace . '\\';
                }
            }
        }

        foreach ($this->dslDefinitions->all() as $definition) {
            $package = type_optional(type_string())->assert($definition->data()['package'] ?? null);

            if ($package === null || !in_array($package, $this->packagesWithReference, true)) {
                continue;
            }

            $namespaceId = '\\' . type_string()->assert($definition->data()['namespace']) . '\\';
            $ids['namespace'][self::slug($namespaceId)] = $namespaceId;
            $ids['anchor'][type_string()->assert($definition->data()['id'])] =
                'function_' . mb_strtolower($definition->name());
        }

        ksort($ids['namespace']);

        return $this->ids = $ids;
    }

    /**
     * @return array<string, array<string, list<array<array-key, mixed>>>>
     */
    private function typesByPackage(): array
    {
        if ($this->typesByPackage !== null) {
            return $this->typesByPackage;
        }

        $types = array_values($this->typesByName);
        usort($types, static fn(array $left, array $right): int => strcmp(
            type_string()->assert($left['name']),
            type_string()->assert($right['name']),
        ));
        $index = [];

        foreach ($types as $type) {
            $typeName = type_string()->assert($type['name']);
            $index[type_string()->assert($type['package'])][substr($typeName, 0, (int) strrpos($typeName, '\\'))][] =
                $type;
        }

        foreach ($index as $package => $namespaces) {
            ksort($namespaces);
            $index[$package] = $namespaces;
        }

        return $this->typesByPackage = $index;
    }

    private static function slug(string $id): string
    {
        return mb_strtolower(str_replace('\\', '.', trim($id, '\\')));
    }

    /**
     * @return list<string>
     */
    private function namespacesBelowRoot(string $packageName): array
    {
        $root = $this->rootNamespace($packageName);
        $namespaces = [];

        foreach (array_keys($this->typesByNamespace($packageName)) as $namespace) {
            while ($namespace !== $root && str_starts_with($namespace, $root . '\\')) {
                $namespaces[$namespace] = true;
                $namespace = substr($namespace, 0, (int) strrpos($namespace, '\\'));
            }
        }

        ksort($namespaces);

        return array_map(strval(...), array_keys($namespaces));
    }

    public function functionCount(string $packageName): int
    {
        $path = type_optional(type_string())->assert($this->manifest->byName($packageName)['path'] ?? null);

        return $path === null ? 0 : $this->dslDefinitions->fromPackagePath($path)->count();
    }

    /**
     * @return list<array{name: string, namespace: string, types: int, functions: int, description: ?string, kind: string, technologies: list<string>, documentation: ?string}>
     */
    public function packages(): array
    {
        return $this->packages ??= array_map(function (string $packageName): array {
            $manifestPackage = type_map(type_string(), type_mixed())->assert($this->manifest->byName($packageName));

            return [
                'name' => $packageName,
                'namespace' => $this->rootNamespace($packageName),
                'types' => array_sum(array_map(count(...), $this->typesByNamespace($packageName))),
                'functions' => $this->functionCount($packageName),
                'description' => $this->manifest->description($packageName),
                'kind' => type_string()->assert($manifestPackage['type']),
                'technologies' => type_list(type_string())->assert($manifestPackage['technologies'] ?? []),
                'documentation' =>
                    type_map(type_string(), type_string())->assert($manifestPackage['links'])['documentation'] ?? null,
            ];
        }, $this->packagesWithReference);
    }

    /**
     * @return list<string>
     */
    public function pages(): array
    {
        $pages = [
            '',
            ...array_map(
                static fn(string $packageName): string => 'package/' . $packageName,
                $this->packagesWithReference,
            ),
            ...array_map(static fn(string $slug): string => 'type/' . $slug, array_keys($this->ids()['type'])),
        ];

        $typeNamespaces = [];

        foreach ($this->packagesWithReference as $packageName) {
            foreach ([$this->rootNamespace($packageName), ...$this->namespacesBelowRoot($packageName)] as $namespace) {
                $typeNamespaces[self::slug($namespace)] = 'namespace/' . self::slug($namespace);
            }
        }

        foreach (array_keys($this->ids()['namespace']) as $slug) {
            $typeNamespaces[$slug] = 'namespace/' . $slug;
        }

        ksort($typeNamespaces);

        return [...$pages, ...array_values($typeNamespaces)];
    }

    /**
     * @param array<string, string> $signatureTypes
     */
    public function resolveTypeName(
        string $name,
        array $signatureTypes,
        string $ownerNamespace,
        ?string $packageName,
    ): ?string {
        if (str_contains($name, '\\')) {
            return array_key_exists(ltrim($name, '\\'), $this->typesByName) ? ltrim($name, '\\') : null;
        }

        if (array_key_exists($name, $signatureTypes)) {
            return $signatureTypes[$name];
        }

        if (array_key_exists($ownerNamespace . '\\' . $name, $this->typesByName)) {
            return $ownerNamespace . '\\' . $name;
        }

        $samePackage = array_values(array_filter(
            $this->typesNamed($name),
            fn(string $candidate): bool => ($this->typesByName[$candidate]['package'] ?? null) === $packageName,
        ));

        if ($packageName !== null && $samePackage !== []) {
            return count($samePackage) === 1 ? $samePackage[0] : null;
        }

        return count($this->typesNamed($name)) === 1 ? $this->typesNamed($name)[0] : null;
    }

    /**
     * @return list<string>
     */
    public function typesNamed(string $shortName): array
    {
        if ($this->typesByShortName === null) {
            $typesByShortName = [];

            foreach (array_keys($this->typesByName) as $name) {
                $typesByShortName[substr($name, (int) strrpos($name, '\\') + 1)][] = $name;
            }

            $this->typesByShortName = $typesByShortName;
        }

        return $this->typesByShortName[$shortName] ?? [];
    }

    /**
     * @return list<string>
     */
    public function implementersOf(string $typeName): array
    {
        if ($this->implementers === null) {
            $implementers = [];

            foreach ($this->typesByName as $name => $type) {
                if (
                    !in_array($type['kind'] ?? null, ['class', 'enum'], true)
                    || ($type['abstract'] ?? false) === true
                ) {
                    continue;
                }

                foreach (array_keys($this->supertypesOf($name)) as $supertype) {
                    $implementers[$supertype][] = $name;
                }
            }

            foreach ($implementers as $supertype => $names) {
                sort($names);
                $implementers[$supertype] = $names;
            }

            $this->implementers = $implementers;
        }

        return $this->implementers[$typeName] ?? [];
    }

    /**
     * @return list<array{type: string, method: string}>
     */
    public function returnedBy(string $typeName): array
    {
        if ($this->returners === null) {
            $this->returners = [];

            foreach ($this->typesByName as $name => $type) {
                foreach ($this->methodsOf($type) as $method) {
                    foreach (type_list(type_map(type_string(), type_mixed()))
                        ->assert($method['return_type'] ?? []) as $returnType) {
                        $returned = ltrim(
                            (string) type_optional(type_string())->assert($returnType['namespace'] ?? null) . '\\'
                                . type_string()->assert($returnType['name']),
                            '\\',
                        );

                        if ($returned !== $name && array_key_exists($returned, $this->typesByName)) {
                            $this->returners[$returned][] = [
                                'type' => $name,
                                'method' => type_string()->assert($method['name']),
                            ];
                        }
                    }
                }
            }
        }

        return $this->returners[$typeName] ?? [];
    }

    /**
     * @return list<array{type: string, method: string}>
     */
    public function thrownBy(string $typeName): array
    {
        if ($this->throwers === null) {
            $this->throwers = [];

            foreach ($this->typesByName as $name => $type) {
                $package = type_string()->assert($type['package']);

                foreach ($this->methodsOf($type) as $method) {
                    $docComment = type_optional(type_string())->assert($method['doc_comment'] ?? null);

                    foreach ($this->docSections($docComment)['tags'] as $tag) {
                        if ($tag['name'] !== 'throws') {
                            continue;
                        }

                        $thrown = $this->resolveThrown(explode(' ', $tag['text'])[0], $package);

                        if ($thrown !== null) {
                            $this->throwers[$thrown][] = [
                                'type' => $name,
                                'method' => type_string()->assert($method['name']),
                            ];
                        }
                    }
                }
            }
        }

        return $this->throwers[$typeName] ?? [];
    }

    /**
     * @return list<DSLDefinition>
     */
    public function createdBy(string $typeName): array
    {
        $creators = [];

        foreach ($this->dslDefinitions->all() as $definition) {
            if (($definition->data()['package'] ?? null) === null) {
                continue;
            }

            foreach (type_list(type_map(type_string(), type_mixed()))
                ->assert($definition->data()['return_type']) as $returnType) {
                if (
                    type_string()->assert($returnType['namespace'] ?? '')
                        . '\\'
                        . type_string()->assert($returnType['name'])
                    === $typeName
                ) {
                    $creators[] = $definition;
                }
            }
        }

        return $creators;
    }

    /**
     * @return array<string, true>
     */
    private function supertypesOf(string $typeName): array
    {
        $type = $this->typesByName[$typeName] ?? null;

        if ($type === null) {
            return [];
        }

        $supertypes = [];

        foreach ([
            ...(($type['parent'] ?? null) !== null ? [type_string()->assert($type['parent'])] : []),
            ...type_list(type_string())->assert($type['interfaces'] ?? []),
        ] as $supertype) {
            $supertypes[$supertype] = true;
            $supertypes += $this->supertypesOf($supertype);
        }

        return $supertypes;
    }

    /**
     * @param array<array-key, mixed> $type
     *
     * @return list<array<array-key, mixed>>
     */
    private function methodsOf(array $type): array
    {
        return type_list(type_map(type_string(), type_mixed()))->assert([
            ...type_list(type_mixed())->assert($type['static_methods'] ?? []),
            ...type_list(type_mixed())->assert($type['methods'] ?? []),
        ]);
    }

    private function resolveThrown(string $reference, string $package): ?string
    {
        $reference = ltrim($reference, '\\');

        if (array_key_exists($reference, $this->typesByName)) {
            return $reference;
        }

        $matches = array_values(array_filter(
            array_keys($this->typesByName),
            fn(string $name): bool => (
                $this->typesByName[$name]['package'] === $package
                && str_ends_with($name, '\\' . $reference)
            ),
        ));

        return count($matches) === 1 ? $matches[0] : null;
    }

    /**
     * @param array{description: list<string>, blocks: list<DocBlock>, tags: list<DocTag>, aliases: list<array{name: string, variable: string, text: string, anchor: string}>} $sections
     * @param array<string, string> $signatureTypes
     * @param array<string, array{url: string, definition: string}> $aliasLinks
     *
     * @return array{
     *     description: list<string>,
     *     blocks: list<array{kind: 'list'|'pre'|'text', text: string, segments: list<DocSegment>|list<list<DocSegment>>}>,
     *     tags: list<array{name: string, variable: string, text: string, type_segments?: list<DocSegment>, text_segments?: list<DocSegment>}>,
     *     aliases: list<array{name: string, variable: string, text: string, anchor: string, type_segments: list<DocSegment>, text_segments: list<DocSegment>}>
     * }
     */
    public function linkedDocSections(
        array $sections,
        array $signatureTypes,
        string $ownerNamespace,
        ?string $packageName,
        array $aliasLinks = [],
    ): array {
        $leadingType = self::leadingType(...);
        $plain = static fn(string $text): array => ['text' => $text, 'url' => null, 'fqn' => null];
        $link = function (string $name, string $text, string $member = '') use (
            $signatureTypes,
            $ownerNamespace,
            $packageName,
            $plain,
            $aliasLinks,
        ): array {
            if ($member === '' && array_key_exists($name, $aliasLinks)) {
                return ['text' => $text, 'url' => $aliasLinks[$name]['url'], 'fqn' => $aliasLinks[$name]['definition']];
            }

            $fullName = $this->resolveTypeName($name, $signatureTypes, $ownerNamespace, $packageName);
            $address = $fullName === null ? null : $this->address('\\' . $fullName . $member);

            return (
                $address === null
                    ? $plain($text)
                    : [
                        'text' => $text,
                        'url' => $address,
                        'fqn' => $fullName,
                    ]
            );
        };
        $linkId = function (string $id, string $text) use ($plain): array {
            $address = $this->address($id);

            return $address === null ? $plain($text) : ['text' => $text, 'url' => $address, 'fqn' => null];
        };
        $typeSegments = static fn(string $type): array => array_map(static fn(string $part): array => preg_match(
            '#^\\\\?[A-Z]\w*(?:\\\\\w+)*$#',
            $part,
        ) === 1
                ? $link($part, $part)
                : $plain(
                    $part,
                ), type_list(type_string())->assert(preg_split('#(\\\\?[A-Za-z_]\w*(?:\\\\\w+)*)#', $type, -1, PREG_SPLIT_DELIM_CAPTURE | PREG_SPLIT_NO_EMPTY)));
        $textSegments = static fn(string $text): array => array_map(static fn(string $part): array => match (true) {
            preg_match('#^`(\\\\?[A-Z]\w*(?:\\\\\w+)*)`$#', $part, $type) === 1 => $link($type[1], $type[1]),
            preg_match('#^`?([A-Z]\w*)::(\w+)\(\)`?$#', $part, $method) === 1 => $link(
                $method[1],
                $method[1] . '::' . $method[2] . '()',
                '::' . $method[2] . '()',
            ),
            preg_match('#^\{@see\s+\\\\([\w\\\\]+)\(\)\s*\}$#', $part, $function) === 1 => $linkId(
                '\\' . $function[1] . '()',
                $function[1] . '()',
            ) + ['code' => true],
            preg_match('#^\{@see\s+\\\\?([A-Z][\w\\\\]*)(?:::(\w+)\(\))?\s*\}$#', $part, $see) === 1 => $link(
                $see[1],
                $see[1] . (($see[2] ?? '') === '' ? '' : '::' . $see[2] . '()'),
                ($see[2] ?? '') === '' ? '' : '::' . $see[2] . '()',
            ) + ['code' => true],
            preg_match('#^`([^`]+)`$#', $part, $code) === 1 => $plain($code[1]) + ['code' => true],
            default => $plain($part),
        }, type_list(type_string())->assert(preg_split('#(`[^`]+`|\{@see\s+[^}]+\}|\b[A-Z]\w*::\w+\(\))#', $text, -1, PREG_SPLIT_DELIM_CAPTURE | PREG_SPLIT_NO_EMPTY)));

        return [
            ...$sections,
            'blocks' => array_map(
                static fn(array $block): array => (
                    $block
                    + ['segments' => match ($block['kind']) {
                        'text' => $textSegments($block['text']),
                        'list' => array_map($textSegments, explode("\n", $block['text'])),
                        'pre' => [],
                    }]
                ),
                $sections['blocks'],
            ),
            'tags' => array_map(static function (array $tag) use ($typeSegments, $textSegments, $leadingType): array {
                if (!in_array($tag['name'], [...self::SUPERTYPE_TAGS, 'param', 'return', 'throws'], true)) {
                    return $tag;
                }

                [$type, $description] = $leadingType($tag['text']);

                return $tag + ['type_segments' => $typeSegments($type), 'text_segments' => $textSegments($description)];
            }, $sections['tags']),
            'aliases' => array_map(static function (array $alias) use (
                $typeSegments,
                $textSegments,
                $leadingType,
                $aliasLinks,
            ): array {
                if ($alias['name'] === 'import-type' && array_key_exists($alias['variable'], $aliasLinks)) {
                    return (
                        $alias
                        + [
                            'type_segments' => [[
                                'text' => $alias['text'],
                                'url' => $aliasLinks[$alias['variable']]['url'],
                                'fqn' => $aliasLinks[$alias['variable']]['definition'],
                            ]],
                            'text_segments' => [],
                        ]
                    );
                }

                [$type, $description] = $alias['name'] === 'import-type'
                    ? [$alias['text'], '']
                    : $leadingType($alias['text']);

                return (
                    $alias + ['type_segments' => $typeSegments($type), 'text_segments' => $textSegments($description)]
                );
            }, $sections['aliases']),
        ];
    }

    /**
     * @param list<array{name: string, text: string, type_segments?: list<DocSegment>, ...}> $tags
     *
     * @return array<string, list<DocSegment>>
     */
    public function supertypeArguments(array $tags): array
    {
        $arguments = [];

        foreach ($tags as $tag) {
            $parts = [];

            if (
                in_array($tag['name'], self::SUPERTYPE_TAGS, true)
                && preg_match('#^\\\\?(?:\w+\\\\)*(\w+)<.+>$#', $tag['text'], $parts) === 1
            ) {
                $arguments[$parts[1]] = array_slice($tag['type_segments'] ?? [], 1);
            }
        }

        return $arguments;
    }

    /**
     * @return array<string, array{url: string, definition: string}>
     */
    public function aliasLinks(string $typeName): array
    {
        $type = $this->type($typeName);

        if ($type === null) {
            return [];
        }

        $name = type_string()->assert($type['name']);
        $links = [];

        foreach ($this->declaredAliases($type) as $variable => $alias) {
            if ($alias['name'] !== 'import-type') {
                $links[$variable] = ['url' => '#' . $alias['anchor'], 'definition' => $alias['definition']];

                continue;
            }

            $source = $this->resolveTypeName(
                $alias['text'],
                [],
                substr($name, 0, (int) strrpos($name, '\\')),
                type_string()->assert($type['package']),
            );
            $sourceType = $source === null ? null : $this->type($source);
            $declared = $sourceType === null ? null : $this->declaredAliases($sourceType)[$variable] ?? null;

            if ($source !== null && $declared !== null) {
                $links[$variable] = [
                    'url' => type_string()->assert($this->address('\\' . $source)) . '#' . $declared['anchor'],
                    'definition' => $declared['definition'],
                ];
            }
        }

        return $links;
    }

    /**
     * @param array<array-key, mixed> $type
     *
     * @return array<string, array{name: string, text: string, anchor: string, definition: string}>
     */
    private function declaredAliases(array $type): array
    {
        $aliases = [];

        foreach ($this->docSections(
            type_optional(type_string())->assert($type['doc_comment'] ?? null),
        )['aliases'] as $alias) {
            $isTemplate = str_starts_with($alias['name'], 'template');
            $definition = self::leadingType($alias['text'])[0];
            $aliases[$alias['variable']] = [
                'name' => $alias['name'],
                'text' => $alias['text'],
                'anchor' => $alias['anchor'],
                'definition' => match (true) {
                    $alias['name'] === 'import-type' => $alias['variable'] . ' from ' . $alias['text'],
                    $isTemplate => 'template ' . $alias['variable'] . ($definition === '' ? '' : ' of ' . $definition),
                    default => $alias['variable'] . ' = ' . $definition,
                },
            ];
        }

        return $aliases;
    }

    /**
     * @return array{
     *     description: list<string>,
     *     blocks: list<array{kind: 'list'|'pre'|'text', text: string}>,
     *     tags: list<array{name: string, variable: string, text: string}>,
     *     aliases: list<array{name: string, variable: string, text: string, anchor: string}>
     * }
     */
    public function docSections(?string $docComment): array
    {
        $description = [];
        $tagLines = [];

        foreach (explode(
            "\n",
            $docComment === null ? '' : type_string()->assert(base64_decode($docComment, true)),
        ) as $line) {
            $raw = rtrim((string) preg_replace(['#^\s*(/\*\*|\*/|\*) ?#', '#\*/$#'], '', rtrim($line)));
            $text = trim($raw);

            if (str_starts_with($text, '@')) {
                $tagLines[] = $text;
            } elseif ($tagLines !== [] && $text !== '') {
                $tagLines[count($tagLines) - 1] .= ' ' . $text;
            } elseif ($tagLines === []) {
                $description[] = $raw;
            }
        }

        $blocks = self::descriptionBlocks($description);
        $tags = array_map(self::tag(...), $tagLines);
        $isAlias = static fn(array $tag): bool => in_array(
            $tag['name'],
            ['type', 'phpstan-type', 'psalm-type', 'import-type', 'template', 'template-covariant'],
            true,
        );

        return [
            'description' => array_map(static fn(array $block): string => $block['text'], $blocks),
            'blocks' => $blocks,
            'tags' => array_values(array_filter($tags, static fn(array $tag): bool => !$isAlias($tag))),
            'aliases' => array_map(static fn(array $alias): array => [
                ...$alias,
                'anchor' =>
                    (str_starts_with($alias['name'], 'template') ? 'template_' : 'alias_')
                        . mb_strtolower($alias['variable']),
            ], array_values(array_filter($tags, $isAlias))),
        ];
    }

    /**
     * @param list<string> $lines
     *
     * @return list<array{kind: 'list'|'pre'|'text', text: string}>
     */
    private static function descriptionBlocks(array $lines): array
    {
        /** @var list<array{kind: 'list'|'pre'|'text', lines: list<string>}> $blocks */
        $blocks = [];
        /** @var null|array{kind: 'list'|'pre'|'text', lines: list<string>} $current */
        $current = null;
        $fenced = false;

        foreach ($lines as $line) {
            $trimmed = trim($line);

            if (str_starts_with($trimmed, '```')) {
                if ($current !== null) {
                    $blocks[] = $current;
                }

                $current = $fenced ? null : ['kind' => 'pre', 'lines' => []];
                $fenced = !$fenced;

                continue;
            }

            if ($fenced && $current !== null) {
                $current['lines'][] = $line;

                continue;
            }

            $kind = match (true) {
                $trimmed === '' => null,
                str_starts_with($trimmed, '|') || str_starts_with($trimmed, '+-') => 'pre',
                preg_match('#^\s*(?:[-*]|\d+\.)\s+\S#', $line) === 1 => 'list',
                preg_match('#^\s{2,}\S#', $line) === 1 => 'pre',
                default => 'text',
            };

            if (
                $kind === 'pre'
                && $current !== null
                && $current['kind'] === 'list'
                && !str_starts_with($trimmed, '|')
            ) {
                $current['lines'][] = (string) array_pop($current['lines']) . ' ' . $trimmed;

                continue;
            }

            if ($current !== null && $current['kind'] !== $kind) {
                $blocks[] = $current;
                $current = null;
            }

            if ($kind === null) {
                continue;
            }

            $current ??= ['kind' => $kind, 'lines' => []];
            $current['lines'][] = match ($kind) {
                'list' => (string) preg_replace('#^\s*(?:[-*]|\d+\.)\s+#', '', $line),
                'text' => $trimmed,
                'pre' => $line,
            };
        }

        if ($current !== null) {
            $blocks[] = $current;
        }

        return array_values(array_filter(
            array_map(static fn(array $block): array => [
                'kind' => $block['kind'],
                'text' => $block['kind'] === 'pre' ? self::dedent($block['lines']) : implode("\n", $block['lines']),
            ], $blocks),
            static fn(array $block): bool => trim($block['text']) !== '',
        ));
    }

    /**
     * @param list<string> $lines
     */
    private static function dedent(array $lines): string
    {
        $margin = min(array_map(static fn(string $line): int => trim($line) === ''
            ? PHP_INT_MAX
            : strlen($line) - strlen(ltrim($line)), $lines));

        return implode("\n", array_map(static fn(string $line): string => substr($line, $margin), $lines));
    }

    /**
     * @return array{string, string}
     */
    private static function leadingType(string $text): array
    {
        $depth = 0;

        for ($index = 0; $index < strlen($text); $index++) {
            $depth += match ($text[$index]) {
                '<', '(', '{', '[' => 1,
                '>', ')', '}', ']' => -1,
                default => 0,
            };

            if ($depth === 0 && $text[$index] === ' ') {
                return [substr($text, 0, $index), ltrim(substr($text, $index + 1))];
            }
        }

        return [$text, ''];
    }

    /**
     * @return array{name: string, variable: string, text: string}
     */
    private static function tag(string $line): array
    {
        [$name, $text] = [...explode(' ', substr($line, 1), 2), ''];
        $text = trim($text);
        $parts = [];

        if ($name === 'param' && preg_match('#^(.*?)\s*((?:\.\.\.)?\$\w+)\s*(.*)$#', $text, $parts) === 1) {
            return ['name' => $name, 'variable' => $parts[2], 'text' => trim($parts[1] . ' ' . $parts[3])];
        }

        if (
            in_array($name, ['type', 'phpstan-type', 'psalm-type'], true)
            && preg_match('#^(\w+)\s*=?\s*(.*)$#', $text, $parts) === 1
        ) {
            return ['name' => $name, 'variable' => $parts[1], 'text' => $parts[2]];
        }

        if (
            in_array($name, ['template', 'template-covariant'], true)
            && preg_match('#^(\w+)(?:\s+of\s+(.*))?$#', $text, $parts) === 1
        ) {
            return ['name' => $name, 'variable' => $parts[1], 'text' => $parts[2] ?? ''];
        }

        if ($name === 'import-type' && preg_match('#^(\w+)\s+from\s+(\S+)#', $text, $parts) === 1) {
            return ['name' => $name, 'variable' => $parts[1], 'text' => $parts[2]];
        }

        return ['name' => $name, 'variable' => '', 'text' => $text];
    }
}
