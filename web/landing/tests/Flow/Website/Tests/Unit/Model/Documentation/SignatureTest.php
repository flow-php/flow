<?php

declare(strict_types=1);

namespace Flow\Website\Tests\Unit\Model\Documentation;

use Flow\Website\Model\Documentation\Signature;
use PHPUnit\Framework\TestCase;

final class SignatureTest extends TestCase
{
    private const array STRING = [
        'name' => 'string',
        'namespace' => null,
        'is_nullable' => false,
        'is_variadic' => false,
    ];

    private const array REFERENCE = [
        'name' => 'Reference',
        'namespace' => 'Flow\ETL\Functions\Reference',
        'is_nullable' => false,
        'is_variadic' => false,
    ];

    private const array SELF = ['name' => 'self', 'namespace' => null, 'is_nullable' => false, 'is_variadic' => false];

    public function test_variadic_parameter_prints_dots_before_its_name(): void
    {
        static::assertSame(
            'select(string|Reference ...$columns) : self',
            new Signature([
                'name' => 'select',
                'parameters' => [[
                    'name' => 'columns',
                    'type' => [self::STRING, self::REFERENCE],
                    'has_default_value' => false,
                    'is_nullable' => false,
                    'is_variadic' => true,
                    'default_value' => null,
                ]],
                'return_type' => [self::SELF],
            ])->toString(),
        );
    }

    public function test_parameter_with_default_prints_its_default(): void
    {
        static::assertSame(
            'limit(?int $limit = null, string $mode = \'fast\') : self',
            new Signature([
                'name' => 'limit',
                'parameters' => [
                    [
                        'name' => 'limit',
                        'type' => [[
                            'name' => 'int',
                            'namespace' => null,
                            'is_nullable' => true,
                            'is_variadic' => false,
                        ]],
                        'has_default_value' => true,
                        'is_nullable' => true,
                        'is_variadic' => false,
                        'default_value' => 'null',
                    ],
                    [
                        'name' => 'mode',
                        'type' => [self::STRING],
                        'has_default_value' => true,
                        'is_nullable' => false,
                        'is_variadic' => false,
                        'default_value' => "'fast'",
                    ],
                ],
                'return_type' => [self::SELF],
            ])->toString(),
        );
    }

    public function test_signature_longer_than_60_characters_prints_one_parameter_per_line(): void
    {
        static::assertSame(
            "to_csv(\n    string \$uri,\n    bool \$with_header = true,\n    string \$separator = ',',\n    string \$enclosure = '\"',\n) : self",
            new Signature([
                'name' => 'to_csv',
                'parameters' => [
                    self::parameter('uri', self::STRING),
                    self::parameter(
                        'with_header',
                        ['name' => 'bool', 'namespace' => null, 'is_nullable' => false, 'is_variadic' => false],
                        'true',
                    ),
                    self::parameter('separator', self::STRING, "','"),
                    self::parameter('enclosure', self::STRING, "'\"'"),
                ],
                'return_type' => [self::SELF],
            ])->toString(),
        );
    }

    public function test_default_value_prints_short_class_names(): void
    {
        $filesystem = [
            'name' => 'Filesystem',
            'namespace' => 'Flow\\Filesystem',
            'is_nullable' => false,
            'is_variadic' => false,
        ];

        static::assertSame(
            "save(\n    Filesystem \$filesystem = new NativeLocalFilesystem(),\n) : self",
            new Signature([
                'name' => 'save',
                'parameters' => [self::parameter(
                    'filesystem',
                    $filesystem,
                    'new \\Flow\\Filesystem\\Local\\NativeLocalFilesystem()',
                )],
                'return_type' => [self::SELF],
            ])->toString(),
        );
        static::assertSame(
            'format(string $format = DateTimeInterface::ATOM) : self',
            new Signature([
                'name' => 'format',
                'parameters' => [self::parameter('format', self::STRING, '\\DateTimeInterface::ATOM')],
                'return_type' => [self::SELF],
            ])->toString(),
        );
    }

    public function test_signature_without_return_type_has_no_colon(): void
    {
        static::assertSame(
            '__construct(string $uri)',
            new Signature([
                'name' => '__construct',
                'parameters' => [self::parameter('uri', self::STRING)],
                'return_type' => [],
            ])->toString(),
        );
    }

    /**
     * @param array<string, mixed> $type
     *
     * @return array<string, mixed>
     */
    public static function parameter(string $name, array $type, ?string $default = null): array
    {
        return [
            'name' => $name,
            'type' => [$type],
            'has_default_value' => $default !== null,
            'is_nullable' => false,
            'is_variadic' => false,
            'default_value' => $default,
        ];
    }

    public function test_referenced_types_map_short_names_to_fqn(): void
    {
        static::assertSame(
            ['Reference' => 'Flow\ETL\Functions\Reference\Reference'],
            new Signature([
                'name' => 'select',
                'parameters' => [[
                    'name' => 'columns',
                    'type' => [self::STRING, self::REFERENCE],
                    'has_default_value' => false,
                    'is_nullable' => false,
                    'is_variadic' => true,
                    'default_value' => null,
                ]],
                'return_type' => [self::SELF],
            ])->referencedTypes(),
        );
    }

    public function test_prefix_counts_toward_the_line_limit(): void
    {
        $rows = ['name' => 'Rows', 'namespace' => 'Flow\ETL\Values', 'is_nullable' => false, 'is_variadic' => false];
        $backend = ['name' => 'Backend', 'namespace' => 'Flow\ETL\IO', 'is_nullable' => false, 'is_variadic' => false];
        $void = ['name' => 'void', 'namespace' => null, 'is_nullable' => false, 'is_variadic' => false];
        $parameter = static fn(string $name, array $type): array => [
            'name' => $name,
            'type' => [$type],
            'has_default_value' => false,
            'is_nullable' => false,
            'is_variadic' => false,
            'default_value' => null,
        ];

        static::assertSame(
            'load(Rows $rows, Backend $backend) : void',
            new Signature([
                'name' => 'load',
                'parameters' => [$parameter('rows', $rows), $parameter('backend', $backend)],
                'return_type' => [$void],
            ])->toString(),
        );
        static::assertSame(
            "public abstract function load(\n    Rows \$rows,\n    Backend \$backend,\n) : void",
            new Signature([
                'name' => 'load',
                'parameters' => [$parameter('rows', $rows), $parameter('backend', $backend)],
                'return_type' => [$void],
            ])->toString('public abstract function '),
        );
    }
}
