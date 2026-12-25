<?php

declare(strict_types=1);

namespace Flow\Bridge\Symfony\ClickHouseBundle\Tests\Integration\Command;

use Flow\Bridge\Symfony\ClickHouseBundle\Tests\Context\FilesystemContext;
use PHPUnit\Framework\Attributes\TestWith;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

use function str_repeat;

final class FormatSqlCommandTest extends CommandTestCase
{
    protected FilesystemContext $fs;

    protected CommandTester $tester;

    protected function setUp(): void
    {
        parent::setUp();

        $this->fs = new FilesystemContext();
        $this->tester = new CommandTester($this->context->service(
            'flow.clickhouse.command.sql_format',
            Command::class,
        ));
    }

    protected function tearDown(): void
    {
        $this->fs->cleanup();

        parent::tearDown();
    }

    #[TestWith(["INSERT INTO a (id, n) VALUES (1, 'x'), (2, 'y')", "INSERT INTO a (id, n) VALUES (1, 'x'), (2, 'y')"])]
    #[TestWith(["INSERT INTO a VALUES (1, '#--/*');\n", "INSERT INTO a VALUES (1, '#--/*');"])]
    #[TestWith(['INSERT INTO a VALUES (1); DROP TABLE a', 'INSERT INTO a VALUES (1)'])]
    #[TestWith(['INSERT INTO a FORMAT JSONEachRow {"id":1}', 'INSERT INTO a FORMAT JSONEachRow {"id":1}'])]
    #[TestWith(['INSERT INTO a FORMAT CSV 1; INSERT INTO a FORMAT CSV', 'INSERT INTO a FORMAT CSV 1'])]
    public function test_statement_with_data_is_refused_and_the_file_stays(string $sql, string $statement): void
    {
        $file = $this->fs->writeFile('seed.sql', $sql);

        static::assertSame(Command::FAILURE, $this->tester->execute(['--path' => $file->path(), '--write' => true]));
        static::assertStringContainsString(
            $file->path()
            . ' has an INSERT with data, and the ClickHouse server drops the data of an INSERT when it formats. The statement stays as written: '
            . $statement
            . "\n",
            $this->tester->getDisplay(true),
        );
        static::assertSame($sql, $this->fs->readFile('seed.sql'));
    }

    #[TestWith(["select 1; select 2;\n", "SELECT 1;\n\nSELECT 2;"])]
    #[TestWith(["select 1 ;\nselect ';' as a", "SELECT 1;\n\nSELECT ';' AS a"])]
    #[TestWith([
        "create table a (id UInt64) engine = Memory;;\ndrop table a ;",
        "CREATE TABLE a\n(\n    `id` UInt64\n)\nENGINE = Memory;\n\nDROP TABLE a;",
    ])]
    public function test_file_with_several_statements_is_formatted(string $sql, string $formatted): void
    {
        static::assertSame(Command::SUCCESS, $this->tester->execute([
            '--path' => $this->fs->writeFile('several.sql', $sql)->path(),
            '--write' => true,
        ]));
        static::assertSame($formatted, $this->fs->readFile('several.sql'));
    }

    public function test_comment_between_statements_is_refused_and_the_file_stays(): void
    {
        static::assertSame(Command::FAILURE, $this->tester->execute([
            '--path' => $this->fs->writeFile('several.sql', "select 1; -- the first\nselect 2")->path(),
            '--write' => true,
        ]));
        static::assertStringContainsString(
            ' has comments, and the ClickHouse server removes comments',
            $this->tester->getDisplay(true),
        );
        static::assertSame("select 1; -- the first\nselect 2", $this->fs->readFile('several.sql'));
    }

    #[TestWith(['insert into a select 1 as x', 'INSERT INTO a SELECT 1 AS x'])]
    #[TestWith(["insert into a format csv ;\n", 'INSERT INTO a FORMAT csv'])]
    public function test_insert_without_data_is_formatted(string $sql, string $formatted): void
    {
        static::assertSame(Command::SUCCESS, $this->tester->execute([
            '--path' => $this->fs->writeFile('insert.sql', $sql)->path(),
            '--write' => true,
        ]));
        static::assertSame($formatted, $this->fs->readFile('insert.sql'));
    }

    #[TestWith(["select a, -- the a column; and more\n b from t"])]
    #[TestWith(['select /* all */ a from t'])]
    #[TestWith(["select a from t # end\n"])]
    public function test_file_with_a_comment_is_refused_and_stays(string $sql): void
    {
        $file = $this->fs->writeFile('orders.sql', $sql);

        static::assertSame(Command::FAILURE, $this->tester->execute(['--path' => $file->path(), '--write' => true]));
        static::assertStringContainsString(
            $file->path()
                . ' has comments, and the ClickHouse server removes comments when it formats. The file is not changed. Remove the comments, or leave the file out.',
            $this->tester->getDisplay(true),
        );
        static::assertSame($sql, $this->fs->readFile('orders.sql'));
    }

    public function test_argument_with_a_comment_is_refused(): void
    {
        static::assertSame(Command::FAILURE, $this->tester->execute(['sql' => 'select 1 -- one']));
        static::assertSame(
            "The SQL argument has comments, and the ClickHouse server removes comments when it formats. Remove the comments.\n",
            $this->tester->getDisplay(true),
        );
    }

    public function test_check_option_for_a_directory(): void
    {
        $this->fs->writeFile('clean.sql', "SELECT id\nFROM users");
        static::assertSame(Command::SUCCESS, $this->tester->execute([
            '--path' => $this->fs->path()->path(),
            '--check' => true,
        ]));
        static::assertSame("All 1 file(s) are properly formatted.\n", $this->tester->getDisplay(true));

        $dirty = $this->fs->writeFile('dirty.sql', 'select  id   from users');
        static::assertSame(Command::FAILURE, $this->tester->execute([
            '--path' => $this->fs->path()->path(),
            '--check' => true,
        ]));
        static::assertSame(
            "Not formatted: {$dirty->path()}\n1 file(s) not formatted.\n",
            $this->tester->getDisplay(true),
        );
        static::assertSame('select  id   from users', $this->fs->readFile('dirty.sql'));
    }

    public function test_check_option_for_an_argument(): void
    {
        static::assertSame(Command::SUCCESS, $this->tester->execute([
            'sql' => "SELECT id\nFROM users",
            '--check' => true,
        ]));
        static::assertSame("SQL is already formatted.\n", $this->tester->getDisplay(true));

        static::assertSame(Command::FAILURE, $this->tester->execute([
            'sql' => 'select id   from users',
            '--check' => true,
        ]));
        static::assertSame("SQL is not formatted.\n", $this->tester->getDisplay(true));
    }

    public function test_fails_when_no_input_provided(): void
    {
        static::assertSame(Command::FAILURE, $this->tester->execute([]));
        static::assertSame(
            "Either a SQL string argument or --path option must be provided.\n",
            $this->tester->getDisplay(true),
        );
    }

    public function test_formats_an_argument(): void
    {
        static::assertSame(Command::SUCCESS, $this->tester->execute([
            'sql' => "select '<info>a--b</info>', '/*', '#f' from users",
        ]));
        static::assertSame(
            "SELECT\n    '<info>a--b</info>',\n    '/*',\n    '#f'\nFROM users\n",
            $this->tester->getDisplay(true),
        );
    }

    public function test_formats_files_to_the_output(): void
    {
        $file = $this->fs->writeFile('query.sql', 'select 1');
        $this->fs->writeFile('skip.txt', 'select 3');

        static::assertSame(Command::SUCCESS, $this->tester->execute([
            '--path' => $this->fs->path()->path() . '/*',
        ]));
        static::assertSame("-- {$file->path()}\nSELECT 1\n\n", $this->tester->getDisplay(true));
        static::assertSame('select 1', $this->fs->readFile('query.sql'));
    }

    public function test_no_pretty_print_and_trailing_newline(): void
    {
        static::assertSame(Command::SUCCESS, $this->tester->execute([
            '--path' => $this->fs->writeFile('query.sql', "select id,\nname from users")->path(),
            '--write' => true,
            '--no-pretty-print' => true,
            '--trailing-newline' => true,
            '--connection' => 'system',
        ]));
        static::assertSame("SELECT id, name FROM users\n", $this->fs->readFile('query.sql'));
    }

    public function test_reports_when_no_sql_files_found(): void
    {
        $directory = $this->fs->path()->path();

        static::assertSame(Command::FAILURE, $this->tester->execute(['--path' => $directory, '--check' => true]));
        static::assertSame(
            "No .sql files found at: {$directory} (resolved: {$directory})\n",
            $this->tester->getDisplay(true),
        );

        static::assertSame(Command::FAILURE, $this->tester->execute(['--path' => 'no_such_directory/*.sql']));
        static::assertSame(
            "No .sql files found at: no_such_directory/*.sql (resolved: {$this->fs->currentDirectory()}/no_such_directory/*.sql)\n",
            $this->tester->getDisplay(true),
        );
    }

    #[TestWith([''])]
    #[TestWith(['/*.sql'])]
    #[TestWith(['/**/*.sql'])]
    public function test_relative_path_is_read_from_the_current_directory(string $suffix): void
    {
        $file = $this->fs->writeFile('orders.sql', 'select 1');

        static::assertSame(Command::FAILURE, $this->tester->execute([
            '--path' => $this->fs->relativePath() . $suffix,
            '--check' => true,
        ]));
        static::assertSame(
            "Not formatted: {$file->path()}\n1 file(s) not formatted.\n",
            $this->tester->getDisplay(true),
        );
    }

    public function test_statement_that_is_too_large_is_refused(): void
    {
        $file = $this->fs->writeFile('large.sql', "select '" . str_repeat('a', 131_072) . "'");

        static::assertSame(Command::FAILURE, $this->tester->execute(['--path' => $file->path()]));
        static::assertStringContainsString(
            $file->path()
                . ' is too large: the statement needs 131087 bytes in the URL, and ClickHouse formats a statement of 131072 bytes there at most.',
            $this->tester->getDisplay(true),
        );
    }

    public function test_statement_that_is_too_large_only_in_the_url_is_refused(): void
    {
        $file = $this->fs->writeFile('spaces.sql', "select '" . str_repeat(' ', 60_000) . "'");

        static::assertSame(Command::FAILURE, $this->tester->execute(['--path' => $file->path()]));
        static::assertStringContainsString(
            $file->path()
                . ' is too large: the statement needs 180015 bytes in the URL, and ClickHouse formats a statement of 131072 bytes there at most.',
            $this->tester->getDisplay(true),
        );
    }

    public function test_write_formats_the_other_files_when_one_is_wrong(): void
    {
        $wrong = $this->fs->writeFile('a_wrong.sql', 'selec 1');
        $this->fs->writeFile('b_right.sql', 'select 1');
        $this->fs->writeFile('nested/c_formatted.sql', 'SELECT 2');

        static::assertSame(Command::FAILURE, $this->tester->execute([
            '--path' => $this->fs->path()->path(),
            '--write' => true,
        ]));

        $display = $this->tester->getDisplay(true);

        static::assertStringContainsString("{$wrong->path()}: Code 62: Syntax error", $display);
        static::assertMatchesRegularExpression('~a_wrong\.sql: Code 62: .{1,300} \.\.\.\n~', $display);
        static::assertStringNotContainsString('ClickHouse refused the query', $display);
        static::assertStringNotContainsString('Query: SELECT formatQuery', $display);
        static::assertStringContainsString("1 file(s) reformatted, 1 unchanged, 1 failed.\n", $display);
        static::assertSame('selec 1', $this->fs->readFile('a_wrong.sql'));
        static::assertSame('SELECT 1', $this->fs->readFile('b_right.sql'));
    }
}
