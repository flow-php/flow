<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Integration\Command;

use Symfony\Component\Console\Command\Command;

use function array_column;
use function array_filter;
use function array_unique;
use function array_values;
use function Flow\Types\DSL\type_string;
use function sort;
use function str_starts_with;

final class GenerateCodeCompletionCommandTest extends CompleterCommandTestCase
{
    public function test_command_executes_successfully(): void
    {
        $commandTester = $this->executeCommand('app:generate:code-completion');

        static::assertSame(Command::SUCCESS, $commandTester->getStatusCode());
        static::assertStringContainsString('Generated code completion', $commandTester->getDisplay());
    }

    public function test_functions_carry_namespace_and_resolved_return_classes(): void
    {
        $this->executeCommand('app:generate:code-completion');

        $df = array_values(array_filter(
            $this->exportedFunctions(),
            static fn(array $function): bool => $function['name'] === 'df' && $function['namespace'] === 'Flow\ETL\DSL',
        ));

        static::assertCount(1, $df);
        static::assertSame(['Flow\ETL\Flow'], $df[0]['returns']);
    }

    public function test_functions_link_to_their_documentation_page(): void
    {
        $this->executeCommand('app:generate:code-completion');

        $toOutput = array_values(array_filter(
            $this->exportedFunctions(),
            static fn(array $function): bool => $function['name'] === 'to_output',
        ));

        static::assertSame('/documentation/api/namespace/flow.etl.dsl/#function_to_output', $toOutput[0]['url']);
    }

    public function test_classes_carry_supertypes_and_own_methods(): void
    {
        $this->executeCommand('app:generate:code-completion');

        $classes = $this->exportedClasses();

        static::assertContains(
            'Flow\ETL\Functions\ScalarFunctionChain',
            $classes['Flow\ETL\Functions\Reference\UnresolvedReference']['supertypes'],
        );
        static::assertContains('isNull', array_column(
            $classes['Flow\ETL\Functions\ScalarFunctionChain']['methods'],
            'name',
        ));
    }

    public function test_classes_link_to_their_api_documentation_page(): void
    {
        $this->executeCommand('app:generate:code-completion');

        static::assertSame(
            '/documentation/api/type/flow.etl.api.dataframe/',
            $this->exportedClasses()['Flow\ETL\API\DataFrame']['url'] ?? null,
        );
    }

    public function test_classes_carry_static_methods_and_constants(): void
    {
        $this->executeCommand('app:generate:code-completion');

        $classes = $this->exportedClasses();

        static::assertContains(
            ['name' => 'Overwrite', 'url' => '/documentation/api/type/flow.etl.io.filesystem.savemode/#case_overwrite'],
            $classes['Flow\ETL\IO\Filesystem\SaveMode']['constants'],
        );
        static::assertContains('tree', array_column($classes['Flow\ETL\Planning\Logical\Format']['constants'], 'name'));
        static::assertContains('fromArray', array_column($classes['Flow\ETL\Values\Schema']['staticMethods'], 'name'));
    }

    public function test_doc_comments_are_decoded_plain_text(): void
    {
        $this->executeCommand('app:generate:code-completion');

        $batchSize = array_values(array_filter(
            $this->exportedClasses()['Flow\ETL\API\DataFrame']['methods'],
            static fn(array $method): bool => $method['name'] === 'batchSize',
        ));

        static::assertStringStartsWith(
            'Merge/Split Rows yielded by Extractor',
            type_string()->assert($batchSize[0]['doc']),
        );
        static::assertStringNotContainsString('/**', type_string()->assert($batchSize[0]['doc']));
    }

    public function test_php_functions_are_global_and_link_to_the_php_manual(): void
    {
        $this->executeCommand('app:generate:code-completion');

        $arrayMap = array_values(array_filter(
            $this->exportedFunctions(),
            static fn(array $function): bool => $function['name'] === 'array_map',
        ));

        static::assertCount(1, $arrayMap);
        static::assertSame('', $arrayMap[0]['namespace']);
        static::assertSame('https://www.php.net/manual/en/function.array-map.php', $arrayMap[0]['url']);
    }

    public function test_php_classes_link_to_the_php_manual(): void
    {
        $this->executeCommand('app:generate:code-completion');

        static::assertSame(
            'https://www.php.net/manual/en/class.datetimeimmutable.php',
            $this->exportedClasses()['DateTimeImmutable']['url'] ?? null,
        );
    }

    public function test_php_methods_fall_back_to_the_docblock_return_type(): void
    {
        $this->executeCommand('app:generate:code-completion');

        $modify = array_values(array_filter(
            $this->exportedClasses()['DateTimeImmutable']['methods'],
            static fn(array $method): bool => $method['name'] === 'modify',
        ));

        static::assertSame(['static', 'false'], $modify[0]['returns']);
        static::assertSame('https://www.php.net/manual/en/datetimeimmutable.modify.php', $modify[0]['url']);
    }

    public function test_symbol_index_holds_flow_functions_classes_and_methods_only(): void
    {
        $commandTester = $this->executeCommand('app:generate:code-completion');

        $symbols = $this->exportedSymbols();
        $kinds = array_unique(array_column($symbols, 'kind'));
        sort($kinds);

        static::assertSame(['class', 'fn', 'method'], $kinds);
        static::assertStringContainsString('search symbols', $commandTester->getDisplay());
        static::assertContains(
            [
                'kind' => 'fn',
                'name' => 'get_as_array',
                'namespace' => 'Flow\ETL\DSL',
                'parameters' => [],
                'returns' => ['Flow\ETL\API\Pipe\GetAsArray'],
                'url' => '/documentation/api/namespace/flow.etl.dsl/#function_get_as_array',
            ],
            $symbols,
        );
        static::assertContains(
            [
                'kind' => 'class',
                'name' => 'Loader',
                'namespace' => 'Flow\ETL\IO',
                'url' => '/documentation/api/type/flow.etl.io.loader/',
            ],
            $symbols,
        );
    }

    public function test_method_urls_point_to_the_api_reference_anchor(): void
    {
        $this->executeCommand('app:generate:code-completion');

        $load = array_values(array_filter(
            $this->exportedSymbols(),
            static fn(array $symbol): bool => (
                $symbol['kind'] === 'method'
                && $symbol['owner'] === 'Loader'
                && $symbol['namespace'] === 'Flow\ETL\IO'
            ),
        ));

        static::assertCount(1, $load);
        static::assertSame('load', $load[0]['name']);
        static::assertSame('/documentation/api/type/flow.etl.io.loader/#method_load', $load[0]['url']);
    }

    public function test_symbol_index_has_no_php_builtins(): void
    {
        $this->executeCommand('app:generate:code-completion');

        $symbols = $this->exportedSymbols();

        static::assertSame(
            [],
            array_values(array_filter(
                $symbols,
                static fn(array $symbol): bool => !str_starts_with(
                    type_string()->assert($symbol['url']),
                    '/documentation/',
                ),
            )),
        );
        static::assertNotContains('array_map', array_column($symbols, 'name'));
        static::assertNotContains('DateTimeImmutable', array_column($symbols, 'name'));
    }

    public function test_completion_and_symbols_have_no_constructor_or_invoke(): void
    {
        $this->executeCommand('app:generate:code-completion');

        $names = [];

        foreach ($this->exportedClasses() as $class) {
            foreach ([...$class['methods'], ...$class['staticMethods']] as $method) {
                $names[] = $method['name'];
            }
        }

        foreach ($this->exportedSymbols() as $symbol) {
            $names[] = $symbol['name'];
        }

        static::assertContains('isNull', $names);
        static::assertNotContains('__construct', $names);
        static::assertNotContains('__invoke', $names);
    }
}
