<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\Result;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use Psr\Container\ContainerInterface;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Formatter\OutputFormatter;
use Symfony\Component\Console\Input\InputArgument;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;

use function array_column;
use function array_map;
use function array_walk_recursive;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_string;
use function implode;
use function in_array;
use function is_array;
use function is_bool;
use function is_finite;
use function is_float;
use function is_scalar;
use function json_encode;
use function sprintf;
use function str_repeat;
use function var_export;

use const JSON_INVALID_UTF8_SUBSTITUTE;
use const JSON_PRESERVE_ZERO_FRACTION;
use const JSON_THROW_ON_ERROR;
use const JSON_UNESCAPED_SLASHES;
use const JSON_UNESCAPED_UNICODE;

#[AsCommand(name: 'flow:clickhouse:sql:run', description: 'Execute SQL directly on the ClickHouse server')]
final class RunSqlCommand extends Command
{
    private const int READONLY = 164;

    private const array ROW_KEYWORDS = [
        'CHECK',
        'DESC',
        'DESCRIBE',
        'EXISTS',
        'EXPLAIN',
        'FROM',
        'SELECT',
        'SHOW',
        'WITH',
    ];

    /**
     * @param non-empty-list<string> $connections
     */
    public function __construct(
        private readonly ContainerInterface $container,
        private readonly array $connections,
    ) {
        parent::__construct();
    }

    protected function configure(): void
    {
        $this->addOption('connection', 'c', InputOption::VALUE_REQUIRED, 'The connection to use')->addArgument(
            'sql',
            InputArgument::REQUIRED,
            'The SQL statement to execute',
        );
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $client = type_instance_of(Client::class)->assert($this->container->get(
            'flow.clickhouse.' . new ConnectionOption($this->connections)->name($input) . '.client',
        ));
        $sql = type_string()->assert($input->getArgument('sql'));
        $splitter = new OuterLevelSplitter();
        $returnsRows = in_array($splitter->firstKeyword($sql), self::ROW_KEYWORDS, true);

        if ($returnsRows && $splitter->formatClause($sql) !== null) {
            $output->writeln(
                '<error>flow:clickhouse:sql:run chooses the output format itself. Remove the FORMAT clause from the statement.</error>',
            );

            return Command::FAILURE;
        }

        try {
            $result = $returnsRows ? $this->rows($client, $sql) : null;

            if ($result !== null) {
                $this->printRows($result, $output);

                return Command::SUCCESS;
            }

            $written = $client->execute($sql)->writtenRows;
            $output->writeln(
                $written !== null && $written > 0
                    ? sprintf('<info>%d row(s) written.</info>', $written)
                    : '<info>Done.</info>',
            );
        } catch (QueryException $exception) {
            $output->writeln(sprintf('<error>%s</error>', OutputFormatter::escape($exception->getMessage())));

            return Command::FAILURE;
        }

        return Command::SUCCESS;
    }

    private function printRows(Result $result, OutputInterface $output): void
    {
        $output->writeln(implode("\t", array_column($result->columns, 'name')), OutputInterface::OUTPUT_RAW);
        $output->writeln(str_repeat('-', 80));

        $count = 0;

        foreach ($result->rows as $row) {
            $output->writeln(implode("\t", array_map($this->text(...), $row)), OutputInterface::OUTPUT_RAW);
            $count++;
        }

        $output->writeln('');
        $output->writeln(sprintf('<info>%d row(s) returned.</info>', $count));
    }

    /**
     * @throws QueryException
     *
     * @return null|Result null: the statement writes, so the read-only request refused it before it ran
     */
    private function rows(Client $client, string $sql): ?Result
    {
        try {
            return $client->transport()->stream($sql);
        } catch (QueryException $exception) {
            if ($exception->getCode() === self::READONLY) {
                return null;
            }

            throw $exception;
        }
    }

    private function text(mixed $value): string
    {
        if ($value === null) {
            return 'NULL';
        }

        if (is_float($value) && !is_finite($value)) {
            return var_export($value, true);
        }

        if (is_scalar($value) && !is_bool($value)) {
            return (string) $value;
        }

        if (is_array($value)) {
            // JSON has no NAN and no INF
            array_walk_recursive($value, static function (mixed &$element): void {
                if (is_float($element) && !is_finite($element)) {
                    $element = var_export($element, true);
                }
            });
        }

        return json_encode(
            $value,
            JSON_THROW_ON_ERROR
            | JSON_UNESCAPED_UNICODE
            | JSON_UNESCAPED_SLASHES
            | JSON_PRESERVE_ZERO_FRACTION
            | JSON_INVALID_UTF8_SUBSTITUTE,
        );
    }
}
