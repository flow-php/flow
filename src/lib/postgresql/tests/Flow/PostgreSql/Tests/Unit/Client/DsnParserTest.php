<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client;

use Flow\PostgreSql\Client\DsnParser;
use Flow\PostgreSql\Client\DsnParserException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class DsnParserTest extends TestCase
{
    private DsnParser $parser;

    protected function setUp(): void
    {
        $this->parser = new DsnParser();
    }

    public function test_exception_masks_password(): void
    {
        try {
            $this->parser->parse('mysql://user:secretpassword@localhost/db');
            static::fail('Expected DsnParserException');
        } catch (DsnParserException $e) {
            static::assertStringContainsString('***', $e->getMessage());
            static::assertStringNotContainsString('secretpassword', $e->getMessage());
        }
    }

    public function test_parse_basic_dsn(): void
    {
        $params = $this->parser->parse('postgres://localhost/testdb');

        static::assertStringContainsString('host=localhost', $params->toString());
        static::assertStringContainsString('port=5432', $params->toString());
        static::assertStringContainsString('dbname=testdb', $params->toString());
    }

    public function test_parse_dsn_with_credentials(): void
    {
        $params = $this->parser->parse('postgres://admin:secret123@db.example.com:5433/testdb');

        static::assertStringContainsString('host=db.example.com', $params->toString());
        static::assertStringContainsString('port=5433', $params->toString());
        static::assertStringContainsString('dbname=testdb', $params->toString());
        static::assertStringContainsString('user=admin', $params->toString());
        static::assertStringContainsString('password=secret123', $params->toString());
    }

    public function test_parse_dsn_with_custom_port(): void
    {
        $params = $this->parser->parse('postgres://localhost:5433/testdb');

        static::assertStringContainsString('port=5433', $params->toString());
    }

    public function test_parse_dsn_with_default_port(): void
    {
        $params = $this->parser->parse('postgres://localhost/testdb');

        static::assertStringContainsString('port=5432', $params->toString());
    }

    public function test_parse_dsn_with_encoded_credentials(): void
    {
        $params = $this->parser->parse('postgres://user:p%40ss%2Fword@localhost/testdb');

        static::assertStringContainsString('user=user', $params->toString());
        static::assertStringContainsString('password=p@ss/word', $params->toString());
    }

    public function test_parse_dsn_with_encoded_username(): void
    {
        $params = $this->parser->parse('postgres://user%40domain:pass@localhost/testdb');

        static::assertStringContainsString('user=user@domain', $params->toString());
    }

    public function test_parse_dsn_with_multiple_options(): void
    {
        $params = $this->parser->parse(
            'postgres://user:pass@localhost/db?sslmode=verify-full&application_name=myapp&connect_timeout=30',
        );

        static::assertStringContainsString('sslmode=verify-full', $params->toString());
        static::assertStringContainsString('application_name=myapp', $params->toString());
        static::assertStringContainsString('connect_timeout=30', $params->toString());
    }

    public function test_parse_dsn_with_query_options(): void
    {
        $params = $this->parser->parse('postgres://localhost/testdb?sslmode=require&connect_timeout=10');

        static::assertStringContainsString('dbname=testdb', $params->toString());
        static::assertStringContainsString('sslmode=require', $params->toString());
        static::assertStringContainsString('connect_timeout=10', $params->toString());
    }

    public function test_parse_drops_unknown_option_key(): void
    {
        static::assertSame(
            ['connect_timeout' => '5'],
            $this->parser->parse('postgresql://u:p@h/app?connect_timeout=5&typo_key=1')->options(),
        );
    }

    public function test_parse_dsn_with_user_only(): void
    {
        $params = $this->parser->parse('postgres://admin@localhost/testdb');

        static::assertStringContainsString('user=admin', $params->toString());
        static::assertStringNotContainsString('password=', $params->toString());
    }

    public function test_parse_dsn_without_user(): void
    {
        $params = $this->parser->parse('postgres://localhost/testdb');

        static::assertStringNotContainsString('user=', $params->toString());
        static::assertStringNotContainsString('password=', $params->toString());
    }

    public function test_parse_keeps_a_raw_password_that_is_not_ascii(): void
    {
        static::assertStringContainsString('password=łódź', $this->parser->parse('pgsql://u:łódź@h/db')->toString());
    }

    #[TestWith(["pgsql://u:p@h/db\n", 'database'])]
    #[TestWith(['pgsql://u:p@h/db%0A', 'database'])]
    #[TestWith(["pgsql://u:p@h\t/db", 'host'])]
    #[TestWith(["pgsql://u:p\n@h/db", 'password'])]
    #[TestWith(["pgsql://u\n:p@h/db", 'user'])]
    #[TestWith(["pgsql://u\x7F:p@h/db", 'user'])]
    #[TestWith(["pgsql://u:p@h/db?sslmode=require\n", 'option sslmode'])]
    #[TestWith(["pgsql://u:p@h/db?application_name=a\tb&sslmode=require", 'option application_name'])]
    public function test_parse_refuses_a_control_character(string $dsn, string $part): void
    {
        $this->expectExceptionObject(
            new DsnParserException("The {$part} of the PostgreSQL DSN has a control character. Remove the character."),
        );

        $this->parser->parse($dsn);
    }

    public function test_parse_keeps_raw_and_encoded_characters_of_the_host_and_the_database(): void
    {
        static::assertSame(
            $this->parser->parse('pgsql://u:p@h%C3%B3st/my%20d%C3%B3m+1')->toString(),
            $this->parser->parse('pgsql://u:p@hóst/my dóm+1')->toString(),
        );
        static::assertStringContainsString('host=hóst', $this->parser->parse('pgsql://u:p@hóst/db')->toString());
        static::assertStringContainsString('my dóm+1', $this->parser->parse('pgsql://u:p@h/my dóm+1')->toString());
    }

    public function test_parse_keeps_option_keys_added_in_postgresql_16_to_18(): void
    {
        static::assertSame(
            ['load_balance_hosts' => 'random', 'sslnegotiation' => 'direct', 'min_protocol_version' => '3.0'],
            $this->parser
                ->parse(
                    'postgresql://u:p@h/app?load_balance_hosts=random&sslnegotiation=direct&min_protocol_version=3.0',
                )
                ->options(),
        );
    }

    public function test_parse_pgsql_scheme(): void
    {
        $params = $this->parser->parse('pgsql://user:pass@localhost:5433/mydb');

        static::assertStringContainsString('host=localhost', $params->toString());
        static::assertStringContainsString('port=5433', $params->toString());
        static::assertStringContainsString('dbname=mydb', $params->toString());
        static::assertStringContainsString('user=user', $params->toString());
    }

    public function test_parse_postgresql_scheme(): void
    {
        $params = $this->parser->parse('postgresql://user:pass@localhost/mydb');

        static::assertStringContainsString('host=localhost', $params->toString());
        static::assertStringContainsString('dbname=mydb', $params->toString());
        static::assertStringContainsString('user=user', $params->toString());
        static::assertStringContainsString('password=pass', $params->toString());
    }

    public function test_throws_on_missing_database(): void
    {
        $this->expectException(DsnParserException::class);
        $this->expectExceptionMessageIsOrContains('must specify a database name');

        $this->parser->parse('postgres://localhost/');
    }

    public function test_throws_on_missing_database_without_slash(): void
    {
        $this->expectException(DsnParserException::class);
        $this->expectExceptionMessageIsOrContains('must specify a database name');

        $this->parser->parse('postgres://localhost');
    }

    public function test_throws_on_unsupported_scheme(): void
    {
        $this->expectException(DsnParserException::class);
        $this->expectExceptionMessageIsOrContains('Unsupported DSN scheme');

        $this->parser->parse('mysql://localhost/testdb');
    }
}
