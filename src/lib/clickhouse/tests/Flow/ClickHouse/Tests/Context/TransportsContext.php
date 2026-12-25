<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Context;

use Generator;

use function extension_loaded;

final readonly class TransportsContext
{
    /**
     * @return Generator<string, array{string}>
     */
    public static function transports(): Generator
    {
        yield 'curl' => ['curl'];

        if (extension_loaded('clickhouse')) {
            yield 'extension' => ['extension'];
        }
    }

    /**
     * @param array<list<mixed>> $cases
     * @param array<list<mixed>> $curlOnly cases with a type that the extension refuses
     *
     * @return Generator<string, list<mixed>>
     */
    public static function withCases(array $cases, array $curlOnly = []): Generator
    {
        foreach (self::transports() as [$transport]) {
            foreach ($cases as $name => $case) {
                yield "{$transport} {$name}" => [$transport, ...$case];
            }
        }

        foreach ($curlOnly as $name => $case) {
            yield "curl only {$name}" => ['curl', ...$case];
        }
    }
}
