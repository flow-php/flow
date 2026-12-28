<?php

declare(strict_types=1);

namespace Flow\Website\Command;

use Flow\Website\Service\Documentation\ApiReference;
use Flow\Website\Service\FlowConfigFactory;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;
use Symfony\Component\Console\Style\SymfonyStyle;

use function array_filter;
use function array_key_exists;
use function array_map;
use function array_values;
use function base64_decode;
use function count;
use function explode;
use function Flow\Filesystem\DSL\path;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_mixed;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function html_entity_decode;
use function implode;
use function in_array;
use function json_decode;
use function json_encode;
use function ksort;
use function ltrim;
use function preg_match;
use function preg_replace;
use function sprintf;
use function str_replace;
use function str_starts_with;
use function strip_tags;
use function strnatcasecmp;
use function strrpos;
use function strtolower;
use function substr;
use function trim;
use function usort;

/**
 * @type TypeShape = array{name: string, namespace: ?string, is_nullable: bool, is_variadic: bool}
 * @type ParameterShape = array{name: string, type: string, default?: string, variadic?: true}
 * @type CallableShape = array{name: string, parameters: list<ParameterShape>, returns: list<string>, doc?: string, url?: string}
 * @type PhpCallableShape = array{name: string, parameters: list<ParameterShape>, returns: list<string>, doc?: string, url?: string}
 * @type ConstantShape = array{name: string, url?: string}
 * @type SymbolShape = array{kind: 'fn'|'class'|'method', name: string, owner?: string, namespace: string, parameters?: list<ParameterShape>, returns?: list<string>, url: string}
 */
#[AsCommand(
    name: 'app:generate:code-completion',
    description: 'Generate the playground code completion data from the dumped DSL functions, API classes and PHP built-ins',
)]
final class GenerateCodeCompletionCommand extends Command
{
    public function __construct(
        private readonly string $projectDir,
        private readonly string $dslPath,
        private readonly string $apiPath,
        private readonly string $phpPath,
        private readonly FlowConfigFactory $configFactory,
        private readonly ApiReference $apiReference,
    ) {
        parent::__construct();
    }

    protected function configure(): void
    {
        $this->addOption(
            'output-dir',
            null,
            InputOption::VALUE_REQUIRED,
            'Directory the completion data is written to',
            $this->projectDir . '/assets/codemirror/completions',
        );
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $io = new SymfonyStyle($input, $output);

        $functions = array_map(fn(array $function): array => [
            'namespace' => type_string()->assert($function['namespace']),
            ...$this->callable($function),
        ], $this->readJson($this->dslPath));
        $php = type_structure([
            'functions' => type_list(type_map(type_string(), type_mixed())),
            'classes' => type_list(type_map(type_string(), type_mixed())),
        ])->assert(json_decode(
            type_string()->assert($this->configFactory->filesystem()->readFrom(path($this->phpPath))->content()),
            true,
            512,
            JSON_THROW_ON_ERROR,
        ));

        foreach ($php['functions'] as $function) {
            $functions[] = ['namespace' => '', ...$this->phpCallable($function)];
        }

        usort($functions, static fn(array $a, array $b): int => strnatcasecmp($a['name'], $b['name']));

        $classes = [];
        $phpClassNames = $this->classNames($php['classes']);

        foreach ($php['classes'] as $class) {
            $name = type_string()->assert($class['name']);
            $classes[$name] = [
                'url' => 'https://www.php.net/manual/en/class.' . strtolower(str_replace('\\', '-', $name)) . '.php',
                ...$this->phpDocumentation(type_optional(type_string())->assert($class['doc_comment'])),
                'supertypes' => $this->supertypes($class, $phpClassNames),
                'methods' => array_map($this->phpCallable(...), $this->completableMethods($class['methods'])),
                'staticMethods' => array_map(
                    $this->phpCallable(...),
                    $this->completableMethods($class['static_methods']),
                ),
                'constants' => $this->constants($class),
            ];
        }

        $apiClasses = $this->readJson($this->apiPath);
        $apiClassNames = $this->classNames($apiClasses);

        foreach ($apiClasses as $class) {
            $name = type_string()->assert($class['name']);
            $classes[$name] = [
                ...$this->url($class),
                'supertypes' => $this->supertypes($class, $apiClassNames),
                'methods' => array_map($this->callable(...), $this->completableMethods($class['methods'])),
                'staticMethods' => array_map($this->callable(...), $this->completableMethods($class['static_methods'])),
                'constants' => $this->constants($class),
            ];
        }

        ksort($classes);

        $outputDir = type_string()->assert($input->getOption('output-dir'));
        $outputFile = $outputDir . '/flow-api.js';

        $this->configFactory
            ->filesystem()
            ->writeTo(path($outputFile))
            ->append(sprintf(
                "// Generated by bin/console app:generate:code-completion, do not edit.\nexport const functions = %s\n\nexport const classes = %s\n",
                json_encode($functions, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE),
                json_encode($classes, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE),
            ))
            ->close();

        $symbols = $this->symbols($functions, $classes);
        $symbolsFile = $outputDir . '/flow-symbols.js';

        $this->configFactory
            ->filesystem()
            ->writeTo(path($symbolsFile))
            ->append(sprintf("// Generated by bin/console app:generate:code-completion, do not edit.\nexport const symbols = %s\n", json_encode(
                $symbols,
                JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE,
            )))
            ->close();

        $io->success(sprintf(
            'Generated code completion with %d functions and %d classes: %s, and %d search symbols: %s',
            count($functions),
            count($classes),
            $outputFile,
            count($symbols),
            $symbolsFile,
        ));

        return Command::SUCCESS;
    }

    /**
     * @return list<array<array-key, mixed>>
     */
    private function completableMethods(mixed $methods): array
    {
        // Constructors and __invoke have API reference cards but are never typed after "->" or "::".
        return array_values(array_filter(
            type_list(type_map(type_string(), type_mixed()))->assert($methods),
            static fn(array $method): bool => !in_array($method['name'], ['__construct', '__invoke'], true),
        ));
    }

    /**
     * @param list<array{namespace: string, name: string, parameters: list<ParameterShape>, returns: list<string>, url?: string, ...}> $functions
     * @param array<string, array{url?: string, methods: list<PhpCallableShape>, staticMethods: list<PhpCallableShape>, ...}> $classes
     *
     * @return list<SymbolShape>
     */
    private function symbols(array $functions, array $classes): array
    {
        $symbols = [];

        foreach ($functions as $function) {
            if (!str_starts_with($function['namespace'], 'Flow\\') || !array_key_exists('url', $function)) {
                continue;
            }

            $symbols[] = [
                'kind' => 'fn',
                'name' => $function['name'],
                'namespace' => $function['namespace'],
                'parameters' => $function['parameters'],
                'returns' => $function['returns'],
                'url' => $function['url'],
            ];
        }

        foreach ($classes as $fqn => $class) {
            if (!str_starts_with($fqn, 'Flow\\') || !array_key_exists('url', $class)) {
                continue;
            }

            $separator = strrpos($fqn, '\\');
            $owner = $separator === false ? $fqn : substr($fqn, $separator + 1);
            $namespace = $separator === false ? '' : substr($fqn, 0, $separator);

            $symbols[] = ['kind' => 'class', 'name' => $owner, 'namespace' => $namespace, 'url' => $class['url']];

            foreach ([...$class['methods'], ...$class['staticMethods']] as $method) {
                if (!array_key_exists('url', $method)) {
                    continue;
                }

                $symbols[] = [
                    'kind' => 'method',
                    'name' => $method['name'],
                    'owner' => $owner,
                    'namespace' => $namespace,
                    'parameters' => $method['parameters'],
                    'returns' => $method['returns'],
                    'url' => $method['url'],
                ];
            }
        }

        return $symbols;
    }

    /**
     * @param array<array-key, mixed> $callable
     *
     * @return CallableShape
     */
    private function callable(array $callable): array
    {
        $parameters = [];

        foreach (type_list(type_map(type_string(), type_mixed()))->assert($callable['parameters']) as $parameter) {
            $parameters[] = [
                'name' => type_string()->assert($parameter['name']),
                'type' => implode('|', array_map(
                    static fn(array $type): string => $type['name'],
                    $this->types($parameter['type']),
                )),
                ...(
                    type_boolean()->assert($parameter['has_default_value'])
                        ? ['default' => type_string()->assert($parameter['default_value'])]
                        : []
                ),
                ...(type_boolean()->assert($parameter['is_variadic']) ? ['variadic' => true] : []),
            ];
        }

        $doc = $this->doc(type_optional(type_string())->assert($callable['doc_comment']));

        return [
            'name' => type_string()->assert($callable['name']),
            'parameters' => $parameters,
            'returns' => array_map(static fn(array $type): string => $type['namespace'] !== null
                && $type['namespace'] !== ''
                    ? $type['namespace'] . '\\' . $type['name']
                    : $type['name'], $this->types($callable['return_type'])),
            ...($doc !== '' ? ['doc' => $doc] : []),
            ...$this->url($callable),
        ];
    }

    /**
     * @param array<array-key, mixed> $symbol
     *
     * @return array{url?: string}
     */
    private function url(array $symbol): array
    {
        $address = array_key_exists('id', $symbol)
            ? $this->apiReference->address(type_string()->assert($symbol['id']))
            : null;

        return $address === null ? [] : ['url' => $address];
    }

    /**
     * @param array<array-key, mixed> $callable
     *
     * @return PhpCallableShape
     */
    private function phpCallable(array $callable): array
    {
        $docComment = type_optional(type_string())->assert($callable['doc_comment']);
        $phpCallable = $this->callable([...$callable, 'doc_comment' => null]);

        return [
            ...$phpCallable,
            // Stubs drop tentative return types that differ per PHP version; their docblock still names them.
            ...($phpCallable['returns'] === [] ? ['returns' => $this->phpDocReturns($docComment)] : []),
            ...$this->phpDocumentation($docComment),
        ];
    }

    /**
     * @return array{doc?: string, url?: string}
     */
    private function phpDocumentation(?string $docComment): array
    {
        $description = [];
        $documentation = null;
        $inDescription = true;

        foreach ($this->phpDocLines($docComment) as $line) {
            $matches = [];

            if (preg_match('/^@link\s+https?:\/\/(?:[a-z]+\.)?php\.net(\S*)/', $line, $matches) === 1) {
                $documentation ??= 'https://www.php.net' . $matches[1];
            }

            $inDescription = $inDescription && !str_starts_with($line, '@');

            if ($inDescription && preg_match('/^\(PHP [^)]*\)$/', $line) !== 1) {
                $description[] = $line;
            }
        }

        $doc = implode("\n", $description);

        return [
            ...($doc !== '' ? ['doc' => $doc] : []),
            ...($documentation !== null ? ['url' => $documentation] : []),
        ];
    }

    /**
     * @return list<string>
     */
    private function phpDocReturns(?string $docComment): array
    {
        $matches = [];

        foreach ($this->phpDocLines($docComment) as $line) {
            if (preg_match('/^@return\s+(\S+)/', $line, $matches) === 1) {
                return array_map(static fn(string $type): string => ltrim($type, '\\'), explode('|', $matches[1]));
            }
        }

        return [];
    }

    /**
     * @return list<string>
     */
    private function phpDocLines(?string $docComment): array
    {
        return array_values(array_filter(
            array_map(
                // The PHP manual uses typographic characters the website keeps out of its files.
                static fn(string $line): string => trim((string) preg_replace(
                    [
                        '/[\x{2010}-\x{2015}]/u',
                        '/[\x{2018}-\x{201B}]/u',
                        '/[\x{201C}-\x{201F}]/u',
                        '/\x{2026}/u',
                        '/\x{00A0}/u',
                        '/[\x{200B}-\x{200D}\x{FEFF}]/u',
                    ],
                    ['-', "'", '"', '...', ' ', ''],
                    html_entity_decode(strip_tags((string) preg_replace('/\{@link\s+\S+\s+([^}]*)\}/', '$1', $line))),
                )),
                explode("\n", $this->doc($docComment)),
            ),
            static fn(string $line): bool => $line !== '',
        ));
    }

    /**
     * @return list<TypeShape>
     */
    private function types(mixed $types): array
    {
        return type_list(type_structure([
            'name' => type_string(),
            'namespace' => type_optional(type_string()),
            'is_nullable' => type_boolean(),
            'is_variadic' => type_boolean(),
        ]))
            ->assert($types);
    }

    private function doc(?string $docComment): string
    {
        if ($docComment === null) {
            return '';
        }

        return trim(implode(
            "\n",
            array_values(array_filter(
                array_map(
                    static fn(string $line): string => (string) preg_replace('/^\s*\*\s?/', '', $line),
                    explode(
                        "\n",
                        (string) preg_replace(
                            '/^\/\*\*|\*\/$/',
                            '',
                            type_string()->assert(base64_decode($docComment, true)),
                        ),
                    ),
                ),
                static fn(string $line): bool => trim($line) !== '',
            )),
        ));
    }

    /**
     * @param list<array<array-key, mixed>> $classes
     *
     * @return array<string, true>
     */
    private function classNames(array $classes): array
    {
        $names = [];

        foreach ($classes as $class) {
            $names[type_string()->assert($class['name'])] = true;
        }

        return $names;
    }

    /**
     * @param array<array-key, mixed> $class
     * @param array<string, true> $dumpedClassNames
     *
     * @return list<string>
     */
    private function supertypes(array $class, array $dumpedClassNames): array
    {
        $parent = type_optional(type_string())->assert($class['parent']);

        // The dump lists every declared supertype; completion follows only the ones it has members for.
        return array_values(array_filter(
            [
                ...($parent !== null ? [$parent] : []),
                ...type_list(type_string())->assert($class['interfaces']),
                ...type_list(type_string())->assert($class['traits']),
            ],
            static fn(string $supertype): bool => array_key_exists($supertype, $dumpedClassNames),
        ));
    }

    /**
     * @param array<array-key, mixed> $class
     *
     * @return list<ConstantShape>
     */
    private function constants(array $class): array
    {
        return array_map(fn(array $constant): array => [
            'name' => type_string()->assert($constant['name']),
            ...$this->url($constant),
        ], [
            ...type_list(type_map(type_string(), type_mixed()))->assert($class['cases']),
            ...type_list(type_map(type_string(), type_mixed()))->assert($class['constants']),
        ]);
    }

    /**
     * @return list<array<array-key, mixed>>
     */
    private function readJson(string $path): array
    {
        return type_list(type_map(type_string(), type_mixed()))
            ->assert(json_decode(
                type_string()->assert($this->configFactory->filesystem()->readFrom(path($path))->content()),
                true,
                512,
                JSON_THROW_ON_ERROR,
            ));
    }
}
