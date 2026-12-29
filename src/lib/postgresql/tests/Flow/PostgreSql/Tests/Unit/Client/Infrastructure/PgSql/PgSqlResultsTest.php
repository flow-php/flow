<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\Client\Infrastructure\PgSql;

use Flow\PostgreSql\Client\Infrastructure\PgSql\PgSqlResults;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class PgSqlResultsTest extends TestCase
{
    #[TestWith(["unnamed portal parameter \$2 = '...'", 2])]
    #[TestWith(['unnamed portal parameter $12', 12])]
    #[TestWith(["portal \"p\" parameter \$3 = '...'", 3])]
    #[TestWith(['portal "p" parameter $3', 3])]
    #[TestWith(["portal \"p\$9\" parameter \$3 = '...'", 3])]
    #[TestWith(['portal "p$9" parameter $3', 3])]
    #[TestWith(["portal \"p: \$9 = \" parameter \$3 = '...'", 3])]
    #[TestWith(["unnamed portal parameter \$2 = '\$7'", 2])]
    #[TestWith(["unnamed portal parameter \$2 = 'a \$7 = ''b'''", 2])]
    #[TestWith(["unnamed portal parameter \$2 = 'a''\n\$7 = ''b'", 2])]
    #[TestWith(["portal \"p\$9\" parameter \$3 = '\$7'", 3])]
    #[TestWith(["paramètre de portail non nommé \$2 = '...'", 2])]
    #[TestWith(["無名ポータルパラメータ \$2 = '...'", 2])]
    #[TestWith(["PL/pgSQL function ok(text) line 1 at RETURN\nunnamed portal parameter \$1 = '...'", 1])]
    #[TestWith(["SQL statement \"SELECT \$7::int\"\nunnamed portal parameter \$1 = '...'", 1])]
    #[TestWith(["JSON data, line 1: {x \$7\nunnamed portal parameter \$1 = '...'", 1])]
    public function test_the_context_of_a_refused_parameter_gives_its_number(string $context, int $number): void
    {
        static::assertSame($number, PgSqlResults::parameterNumber($context));
    }

    #[TestWith([''])]
    #[TestWith(['PL/pgSQL function g(text) line 1 at RETURN'])]
    #[TestWith(["SQL statement \"SELECT \$1::int\"\nPL/pgSQL function f(text) line 1 at EXECUTE"])]
    #[TestWith(['PL/pgSQL expression "$1"'])]
    #[TestWith(["unnamed portal with parameters: \$1 = '0'"])]
    #[TestWith(["unnamed portal with parameters: \$1 = '1', \$2 = '0'"])]
    #[TestWith(["portal \"p\" with parameters: \$1 = '0'"])]
    #[TestWith(["SQL function \"s\" during inlining\nunnamed portal with parameters: \$1 = 'x'"])]
    #[TestWith(['JSON data, line 1: [1 $7'])]
    #[TestWith(["JSON data, line 1: [1 \$7 = 'x'"])]
    #[TestWith(['COPY items, line 1, column price$1'])]
    #[TestWith(["portail non nommé avec les paramètres : « \$1 = '0' »"])]
    #[TestWith(["パラメータを持つ無名ポータル: \$1 = '0'"])]
    #[TestWith(["이름없는 포탈 \$2 매개 변수 = '...'"])]
    #[TestWith(["portal sin nombre, parámetro 2 = '...'"])]
    public function test_another_context_gives_no_parameter_number(string $context): void
    {
        static::assertNull(PgSqlResults::parameterNumber($context));
    }
}
