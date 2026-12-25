<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Command;

use Flow\Bridge\Symfony\ClickHouseBundle\Sql\SqlFileFinder;
use Flow\ClickHouse\Client\Client;
use Flow\ClickHouse\Client\CurlTransport;
use Flow\ClickHouse\Exception\QueryException;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use Psr\Container\ContainerInterface;
use RuntimeException;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Formatter\OutputFormatter;
use Symfony\Component\Console\Input\InputArgument;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;

use function array_map;
use function count;
use function Flow\Filesystem\DSL\native_local_filesystem;
use function Flow\Filesystem\DSL\path_real;
use function Flow\Types\DSL\type_instance_of;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function implode;
use function rawurlencode;
use function rtrim;
use function sprintf;
use function str_ends_with;
use function strcasecmp;
use function strlen;
use function substr_count;
use function trim;

#[AsCommand(
    name: 'flow:clickhouse:sql:format',
    description: 'Format SQL with the ClickHouse server. Accepts a SQL string or a --path with glob support.',
)]
final class FormatSqlCommand extends Command
{
    private const int SERVER_MESSAGE_LENGTH = 300;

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
        $this
            ->addArgument('sql', InputArgument::OPTIONAL, 'SQL string to format. Ignored when --path is used.')
            ->addOption('connection', 'c', InputOption::VALUE_REQUIRED, 'The connection to use')
            ->addOption(
                'path',
                'p',
                InputOption::VALUE_REQUIRED,
                'Path, directory or glob pattern (only files with the .sql extension are processed)',
            )
            ->addOption('write', 'w', InputOption::VALUE_NONE, 'Write the formatted SQL back to the files')
            ->addOption(
                'check',
                null,
                InputOption::VALUE_NONE,
                'Fail if an input is not formatted. Files are not changed.',
            )
            ->addOption('no-pretty-print', null, InputOption::VALUE_NONE, 'Format the SQL into a single line')
            ->addOption('trailing-newline', null, InputOption::VALUE_NONE, 'Add a newline to the formatted SQL');
    }

    protected function execute(InputInterface $input, OutputInterface $output): int
    {
        $connection = new ConnectionOption($this->connections)->name($input);
        $path = type_optional(type_string())->assert($input->getOption('path'));
        $sql = type_optional(type_string())->assert($input->getArgument('sql'));

        if ($path === null && $sql === null) {
            $output->writeln('<error>Either a SQL string argument or --path option must be provided.</error>');

            return Command::FAILURE;
        }

        $client = type_instance_of(Client::class)->assert($this->container->get(
            "flow.clickhouse.{$connection}.system_client",
        ));

        return $path === null
            ? $this->formatArgument($sql, $client, $input, $output)
            : $this->formatFiles($path, $client, $input, $output);
    }

    private function formatArgument(string $sql, Client $client, InputInterface $input, OutputInterface $output): int
    {
        try {
            $formatted = $this->formatStatements($sql, null, $client, $input);
        } catch (RuntimeException $exception) {
            $output->writeln(sprintf('<error>%s</error>', OutputFormatter::escape($exception->getMessage())));

            return Command::FAILURE;
        }

        if (!$input->getOption('check')) {
            $output->writeln($formatted, OutputInterface::OUTPUT_RAW);

            return Command::SUCCESS;
        }

        if (trim($formatted) !== trim($sql)) {
            $output->writeln('<error>SQL is not formatted.</error>');

            return Command::FAILURE;
        }

        $output->writeln('<info>SQL is already formatted.</info>');

        return Command::SUCCESS;
    }

    private function formatFiles(string $path, Client $client, InputInterface $input, OutputInterface $output): int
    {
        $filesystem = native_local_filesystem();
        $resolved = path_real($path);
        $files = new SqlFileFinder($filesystem)->find($resolved);

        if ($files === []) {
            $output->writeln(sprintf(
                '<error>No .sql files found at: %s (resolved: %s)</error>',
                OutputFormatter::escape($path),
                OutputFormatter::escape($resolved->path()),
            ));

            return Command::FAILURE;
        }

        $different = 0;
        $failed = 0;

        foreach ($files as $file) {
            $sql = $filesystem->readFrom($file)->content();

            try {
                $formatted = $this->formatStatements($sql, $file->path(), $client, $input);
            } catch (RuntimeException $exception) {
                $output->writeln(sprintf('<error>%s</error>', OutputFormatter::escape($exception->getMessage())));
                $failed++;

                continue;
            }

            $isDifferent = trim($formatted) !== trim($sql);
            $different += (int) $isDifferent;

            if ($input->getOption('check')) {
                if ($isDifferent) {
                    $output->writeln(sprintf('<error>Not formatted: %s</error>', $file->path()));
                }
            } elseif (!$input->getOption('write')) {
                $output->writeln(sprintf('<comment>-- %s</comment>', $file->path()));
                $output->writeln([$formatted, ''], OutputInterface::OUTPUT_RAW);
            } elseif ($isDifferent) {
                $filesystem->writeTo($file)->append($formatted)->close();
                $output->writeln(sprintf('<info>Formatted: %s</info>', $file->path()));
            }
        }

        if ($input->getOption('check')) {
            if ($different === 0 && $failed === 0) {
                $output->writeln(sprintf('<info>All %d file(s) are properly formatted.</info>', count($files)));

                return Command::SUCCESS;
            }

            $output->writeln(sprintf('<error>%d file(s) not formatted.</error>', $different + $failed));

            return Command::FAILURE;
        }

        if ($input->getOption('write')) {
            $output->writeln(sprintf(
                $failed === 0
                    ? '<info>%d file(s) reformatted, %d unchanged.</info>'
                    : '<error>%d file(s) reformatted, %d unchanged, %d failed.</error>',
                $different,
                count($files) - $different - $failed,
                $failed,
            ));
        }

        return $failed === 0 ? Command::SUCCESS : Command::FAILURE;
    }

    /**
     * @param null|string $file null: the SQL is the argument of the command
     *
     * @throws RuntimeException
     */
    private function format(string $sql, ?string $file, Client $client, InputInterface $input): string
    {
        $subject = $file ?? 'The SQL argument';

        if ($client->parameters()->isHttp() && strlen(rawurlencode($sql)) > CurlTransport::PARAMETER_LIMIT) {
            throw new RuntimeException(sprintf(
                '%s is too large: the statement needs %d bytes in the URL, and ClickHouse formats a statement of %d bytes there at most.',
                $subject,
                strlen(rawurlencode($sql)),
                CurlTransport::PARAMETER_LIMIT,
            ));
        }

        $query = $input->getOption('no-pretty-print')
            ? 'SELECT formatQuerySingleLine({q:String})'
            : 'SELECT formatQuery({q:String})';

        try {
            $formatted = $client->fetchScalarString($query, ['q' => $sql]);
        } catch (QueryException $exception) {
            throw new RuntimeException(
                $exception->serverMessage === null
                    ? $subject . ': ' . $exception->getMessage()
                    : sprintf(
                        '%s: Code %d: %s',
                        $subject,
                        $exception->getCode(),
                        QueryException::shorten($exception->serverMessage, self::SERVER_MESSAGE_LENGTH),
                    ),
                previous: $exception,
            );
        }

        if ($this->losesData(rtrim($sql, "; \t\n\r"), $formatted)) {
            throw new RuntimeException(sprintf(
                '%s has an INSERT with data, and the ClickHouse server drops the data of an INSERT when it formats. The statement stays as written: %s',
                $subject,
                QueryException::queryPreview(trim($sql)),
            ));
        }

        return $formatted;
    }

    /**
     * @param null|string $file null: the SQL is the argument of the command
     *
     * @throws RuntimeException
     */
    private function formatStatements(string $sql, ?string $file, Client $client, InputInterface $input): string
    {
        $statements = new OuterLevelSplitter()->atSemicolons($sql);
        $formatted = count($statements) < 2
            ? $this->format($sql, $file, $client, $input)
            : implode(";\n\n", array_map(fn(string $statement): string => $this->format(
                $statement,
                $file,
                $client,
                $input,
            ), $statements)) . (str_ends_with(rtrim($sql), ';') ? ';' : '');

        foreach (['--', '/*', '#'] as $marker) {
            if (substr_count($formatted, $marker) < substr_count($sql, $marker)) {
                throw new RuntimeException(sprintf(
                    '%s has comments, and the ClickHouse server removes comments when it formats. %s',
                    $file ?? 'The SQL argument',
                    $file === null
                        ? 'Remove the comments.'
                        : 'The file is not changed. Remove the comments, or leave the file out.',
                ));
            }
        }

        return $input->getOption('trailing-newline') ? $formatted . "\n" : $formatted;
    }

    private function losesData(string $statement, string $formatted): bool
    {
        $splitter = new OuterLevelSplitter();
        $result = $splitter->formatClause($formatted);

        if ($result === null) {
            return false;
        }

        $written = $splitter->formatClause($statement);

        return (
            $written === null
            || strcasecmp($written, $result) !== 0
            || substr_count($formatted, ';') < substr_count($statement, ';')
        );
    }
}
