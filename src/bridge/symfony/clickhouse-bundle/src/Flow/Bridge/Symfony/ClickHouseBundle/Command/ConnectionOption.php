<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Symfony\Component\Console\Exception\InvalidOptionException;
use Symfony\Component\Console\Input\InputInterface;

use function Flow\Types\DSL\type_string;
use function implode;
use function in_array;
use function sprintf;

final readonly class ConnectionOption
{
    /**
     * @param non-empty-list<string> $connections
     */
    public function __construct(
        private array $connections,
    ) {}

    /**
     * @throws InvalidOptionException
     */
    public function name(InputInterface $input): string
    {
        $name = type_string()->assert($input->getOption('connection') ?? $this->connections[0]);

        if (!in_array($name, $this->connections, true)) {
            throw new InvalidOptionException(sprintf(
                'ClickHouse connection "%s" does not exist. The connections of flow_clickhouse are: %s.',
                $name,
                implode(', ', $this->connections),
            ));
        }

        return $name;
    }
}
