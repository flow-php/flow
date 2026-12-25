<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Unit\Command;

use Flow\Bridge\Symfony\ClickHouseBundle\Command\ConnectionOption;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Console\Exception\InvalidOptionException;
use Symfony\Component\Console\Input\ArrayInput;
use Symfony\Component\Console\Input\InputDefinition;
use Symfony\Component\Console\Input\InputOption;

final class ConnectionOptionTest extends TestCase
{
    public function test_first_connection_is_the_default(): void
    {
        static::assertSame('default', new ConnectionOption(['default', 'reports'])->name(new ArrayInput(
            [],
            new InputDefinition([
                new InputOption('connection', 'c', InputOption::VALUE_REQUIRED),
            ]),
        )));
    }

    public function test_option_names_a_connection(): void
    {
        static::assertSame('reports', new ConnectionOption(['default', 'reports'])->name(new ArrayInput(
            ['--connection' => 'reports'],
            new InputDefinition([new InputOption('connection', 'c', InputOption::VALUE_REQUIRED)]),
        )));
    }

    public function test_unknown_connection_is_refused_with_the_known_names(): void
    {
        $this->expectException(InvalidOptionException::class);
        $this->expectExceptionMessageIsOrContains(
            'ClickHouse connection "other" does not exist. The connections of flow_clickhouse are: default, reports.',
        );

        new ConnectionOption(['default', 'reports'])->name(new ArrayInput(
            ['--connection' => 'other'],
            new InputDefinition([new InputOption('connection', 'c', InputOption::VALUE_REQUIRED)]),
        ));
    }
}
