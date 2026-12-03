<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Unit\AST\Transformers;

use Flow\PostgreSql\AST\Nodes\Exception\InvalidStatementException;
use Flow\PostgreSql\AST\Transformers\KeysetPaginationConfig;
use Flow\PostgreSql\AST\Transformers\KeysetPaginationModifier;
use Flow\PostgreSql\AST\Transformers\SortOrder;
use Flow\PostgreSql\Exception\PaginationException;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

use function extension_loaded;
use function Flow\PostgreSql\DSL\param;
use function Flow\PostgreSql\DSL\sql_keyset_column;
use function Flow\PostgreSql\DSL\sql_parse;
use function Flow\PostgreSql\DSL\sql_to_keyset_query;

final class KeysetPaginationModifierTest extends TestCase
{
    public static function keysetPaginationProvider(): Generator
    {
        yield 'first page single column asc - no cursor' => [
            'SELECT * FROM users ORDER BY id',
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::ASC)]),
            'SELECT * FROM users ORDER BY id LIMIT 10',
        ];

        yield 'first page single column desc - no cursor' => [
            'SELECT * FROM users ORDER BY id DESC',
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::DESC)]),
            'SELECT * FROM users ORDER BY id DESC LIMIT 10',
        ];

        yield 'first page multiple columns - no cursor' => [
            'SELECT * FROM users ORDER BY created_at, id',
            new KeysetPaginationConfig(10, [
                sql_keyset_column('created_at', SortOrder::ASC),
                sql_keyset_column('id', SortOrder::ASC),
            ]),
            'SELECT * FROM users ORDER BY created_at, id LIMIT 10',
        ];

        yield 'subsequent page single column asc - with cursor' => [
            'SELECT * FROM users ORDER BY id',
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::ASC)], [42]),
            'SELECT * FROM users WHERE id > $1 ORDER BY id LIMIT 10',
        ];

        yield 'subsequent page single column desc - with cursor' => [
            'SELECT * FROM users ORDER BY id DESC',
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::DESC)], [42]),
            'SELECT * FROM users WHERE id < $1 ORDER BY id DESC LIMIT 10',
        ];

        yield 'subsequent page multiple columns all asc' => [
            'SELECT * FROM users ORDER BY created_at, id',
            new KeysetPaginationConfig(
                10,
                [
                    sql_keyset_column('created_at', SortOrder::ASC),
                    sql_keyset_column('id', SortOrder::ASC),
                ],
                ['2025-01-15 12:30:00', 42],
            ),
            'SELECT * FROM users WHERE (created_at, id) > ($1, $2) ORDER BY created_at, id LIMIT 10',
        ];

        yield 'subsequent page multiple columns mixed order' => [
            'SELECT * FROM users ORDER BY created_at ASC, id DESC',
            new KeysetPaginationConfig(
                10,
                [
                    sql_keyset_column('created_at', SortOrder::ASC),
                    sql_keyset_column('id', SortOrder::DESC),
                ],
                ['2025-01-15 12:30:00', 42],
            ),
            'SELECT * FROM users WHERE created_at > $1 OR (created_at = $1 AND id < $2) ORDER BY created_at ASC, id DESC LIMIT 10',
        ];

        yield 'subsequent page three columns' => [
            'SELECT * FROM users ORDER BY status, created_at DESC, id',
            new KeysetPaginationConfig(
                10,
                [
                    sql_keyset_column('status', SortOrder::ASC),
                    sql_keyset_column('created_at', SortOrder::DESC),
                    sql_keyset_column('id', SortOrder::ASC),
                ],
                ['active', '2025-01-15', 100],
            ),
            'SELECT * FROM users WHERE status > $1 OR (status = $1 AND created_at < $2) OR (status = $1 AND created_at = $2 AND id > $3) ORDER BY status, created_at DESC, id LIMIT 10',
        ];

        yield 'with existing where clause' => [
            'SELECT * FROM users WHERE active = true ORDER BY id',
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::ASC)], [42]),
            'SELECT * FROM users WHERE active = true AND id > $1 ORDER BY id LIMIT 10',
        ];

        yield 'qualified column names' => [
            'SELECT u.* FROM users u ORDER BY u.id',
            new KeysetPaginationConfig(10, [sql_keyset_column('u.id', SortOrder::ASC)], [42]),
            'SELECT u.* FROM users u WHERE u.id > $1 ORDER BY u.id LIMIT 10',
        ];

        yield 'subquery not modified' => [
            'SELECT * FROM (SELECT id FROM users ORDER BY id) AS sub ORDER BY id',
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::ASC)], [42]),
            'SELECT * FROM (SELECT id FROM users ORDER BY id) sub WHERE id > $1 ORDER BY id LIMIT 10',
        ];

        yield 'auto generates order by when missing' => [
            'SELECT * FROM users',
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::ASC)]),
            'SELECT * FROM users ORDER BY id ASC LIMIT 10',
        ];

        yield 'auto generates order by with cursor' => [
            'SELECT * FROM users',
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::ASC)], [42]),
            'SELECT * FROM users WHERE id > $1 ORDER BY id ASC LIMIT 10',
        ];

        yield 'auto generates order by with multiple columns' => [
            'SELECT * FROM users',
            new KeysetPaginationConfig(10, [
                sql_keyset_column('created_at', SortOrder::DESC),
                sql_keyset_column('id', SortOrder::ASC),
            ]),
            'SELECT * FROM users ORDER BY created_at DESC, id ASC LIMIT 10',
        ];

        yield 'with existing parameters - offset auto-calculated' => [
            'SELECT * FROM users WHERE status = $1 ORDER BY id',
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::ASC)], [42]),
            'SELECT * FROM users WHERE status = $1 AND id > $2 ORDER BY id LIMIT 10',
        ];

        yield 'with multiple existing parameters - offset auto-calculated' => [
            'SELECT * FROM users WHERE status = $1 AND category = $2 ORDER BY created_at, id',
            new KeysetPaginationConfig(
                10,
                [
                    sql_keyset_column('created_at', SortOrder::ASC),
                    sql_keyset_column('id', SortOrder::ASC),
                ],
                ['2025-01-15', 42],
            ),
            'SELECT * FROM users WHERE (status = $1 AND category = $2) AND (created_at, id) > ($3, $4) ORDER BY created_at, id LIMIT 10',
        ];

        yield 'with existing parameters - first page no cursor' => [
            'SELECT * FROM users WHERE status = $1 ORDER BY id',
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::ASC)], null),
            'SELECT * FROM users WHERE status = $1 ORDER BY id LIMIT 10',
        ];

        yield 'base query with BETWEEN params - keyset offset past list bounds' => [
            'SELECT * FROM t WHERE t.d BETWEEN $1 AND $2',
            new KeysetPaginationConfig(10, [sql_keyset_column('t.id', SortOrder::ASC)], [100]),
            'SELECT * FROM t WHERE t.d BETWEEN $1 AND $2 AND t.id > $3 ORDER BY t.id ASC LIMIT 10',
        ];

        yield 'base query with IN list params - keyset offset past list items' => [
            'SELECT * FROM t WHERE t.s IN ($1, $2, $3)',
            new KeysetPaginationConfig(10, [sql_keyset_column('t.id', SortOrder::ASC)], [100]),
            'SELECT * FROM t WHERE t.s IN ($1, $2, $3) AND t.id > $4 ORDER BY t.id ASC LIMIT 10',
        ];

        yield 'with out-of-order parameters - max detected correctly' => [
            'SELECT * FROM users WHERE id > $10 OR status = $1 ORDER BY id',
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::ASC)], [42]),
            'SELECT * FROM users WHERE (id > $10 OR status = $1) AND id > $11 ORDER BY id LIMIT 10',
        ];

        yield 'limit as a parameter - first page no cursor' => [
            'SELECT * FROM users WHERE status = $1 ORDER BY id',
            new KeysetPaginationConfig(param(2), [sql_keyset_column('id', SortOrder::ASC)]),
            'SELECT * FROM users WHERE status = $1 ORDER BY id LIMIT $2',
        ];

        yield 'limit and cursor as parameters' => [
            'SELECT * FROM users WHERE status = $1 ORDER BY created_at, id',
            new KeysetPaginationConfig(
                param(2),
                [sql_keyset_column('created_at', SortOrder::ASC), sql_keyset_column('id', SortOrder::ASC)],
                param(3),
            ),
            'SELECT * FROM users WHERE status = $1 AND (created_at, id) > ($3, $4) ORDER BY created_at, id LIMIT $2',
        ];

        yield 'limit as a parameter with cursor values - keyset numbered after the limit' => [
            'SELECT * FROM users WHERE status = $1 ORDER BY id',
            new KeysetPaginationConfig(param(2), [sql_keyset_column('id', SortOrder::ASC)], [42]),
            'SELECT * FROM users WHERE status = $1 AND id > $3 ORDER BY id LIMIT $2',
        ];
    }

    /**
     * @return Generator<string, array{string}>
     */
    public static function notOneReadOnlySelectProvider(): Generator
    {
        yield 'update returning' => ['UPDATE users SET active = true RETURNING id'];
        yield 'two statements' => ['SELECT id FROM users ORDER BY id; SELECT id FROM admins ORDER BY id'];
        yield 'data-modifying with' => ['WITH x AS (DELETE FROM users RETURNING id) SELECT id FROM x ORDER BY id'];
        yield 'select into' => ['SELECT id INTO copy FROM users ORDER BY id'];
    }

    protected function setUp(): void
    {
        if (!extension_loaded('pg_query')) {
            self::markTestSkipped(
                'pg_query extension is not loaded. For local development use `nix-shell --arg with-pg-query-ext true` to enable it in the shell.',
            );
        }
    }

    #[DataProvider('notOneReadOnlySelectProvider')]
    public function test_a_query_that_is_not_one_read_only_select_is_refused(string $sql): void
    {
        $this->expectException(InvalidStatementException::class);
        $this->expectExceptionMessageMatches('/^Expected (exactly one SELECT or VALUES statement|a read-only SELECT)/');

        sql_parse($sql)->traverse(new KeysetPaginationModifier(new KeysetPaginationConfig(10, [sql_keyset_column(
            'id',
            SortOrder::ASC,
        )])));
    }

    #[DataProvider('keysetPaginationProvider')]
    public function test_keyset_pagination(string $inputSql, KeysetPaginationConfig $config, string $expectedSql): void
    {
        $parsed = sql_parse($inputSql);
        $parsed->traverse(new KeysetPaginationModifier($config));

        static::assertSame($expectedSql, $parsed->deparse());
    }

    public function test_cursor_parameter_skips_user_parameters_in_hidden_positions(): void
    {
        $parsed = sql_parse('SELECT id FROM t WHERE $1 IN (SELECT x FROM u) ORDER BY id');
        $parsed->traverse(new KeysetPaginationModifier(
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::ASC)], [5]),
        ));

        static::assertSame(
            'SELECT id FROM t WHERE $1 IN (SELECT x FROM u) AND id > $2 ORDER BY id LIMIT 10',
            $parsed->deparse(),
        );
    }

    public function test_keyset_pagination_config_default_cursor(): void
    {
        $columns = [sql_keyset_column('id', SortOrder::ASC)];

        $config = new KeysetPaginationConfig(20, $columns);

        static::assertSame(20, $config->limit);
        static::assertSame($columns, $config->columns);
        static::assertNull($config->cursor);
    }

    public function test_keyset_pagination_config_returns_config_object(): void
    {
        $columns = [
            sql_keyset_column('created_at', SortOrder::ASC),
            sql_keyset_column('id', SortOrder::ASC),
        ];
        $cursor = ['2025-01-15', 42];

        $config = new KeysetPaginationConfig(10, $columns, $cursor);

        static::assertSame(10, $config->limit);
        static::assertSame($columns, $config->columns);
        static::assertSame($cursor, $config->cursor);
    }

    public function test_set_operation_cursor_skips_limit_parameter(): void
    {
        $parsed = sql_parse('SELECT id FROM t WHERE a = $1 UNION SELECT id FROM u');
        $parsed->traverse(new KeysetPaginationModifier(
            new KeysetPaginationConfig(param(2), [sql_keyset_column('id', SortOrder::ASC)], [5]),
        ));

        static::assertSame(
            'SELECT * FROM (SELECT id FROM t WHERE a = $1 UNION SELECT id FROM u) _keyset_subq WHERE id > $3 ORDER BY id ASC LIMIT $2',
            $parsed->deparse(),
        );
    }

    public function test_set_operation_first_page_is_wrapped(): void
    {
        $parsed = sql_parse('SELECT id FROM t UNION SELECT id FROM u ORDER BY id');
        $parsed->traverse(new KeysetPaginationModifier(new KeysetPaginationConfig(10, [sql_keyset_column(
            'id',
            SortOrder::ASC,
        )])));

        static::assertSame(
            'SELECT * FROM (SELECT id FROM t UNION SELECT id FROM u ORDER BY id) _keyset_subq ORDER BY id LIMIT 10',
            $parsed->deparse(),
        );
    }

    public function test_set_operation_is_wrapped_with_cursor(): void
    {
        $parsed = sql_parse('SELECT id FROM t UNION SELECT id FROM u ORDER BY id');
        $parsed->traverse(new KeysetPaginationModifier(
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::ASC)], [5]),
        ));

        static::assertSame(
            'SELECT * FROM (SELECT id FROM t UNION SELECT id FROM u ORDER BY id) _keyset_subq WHERE id > $1 ORDER BY id LIMIT 10',
            $parsed->deparse(),
        );
    }

    public function test_set_operation_rejects_qualified_keyset_column(): void
    {
        $this->expectException(PaginationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Keyset column "t.id" is qualified; a UNION/INTERSECT/EXCEPT result exposes only unqualified column names',
        );

        sql_parse('SELECT id FROM t UNION SELECT id FROM u')->traverse(new KeysetPaginationModifier(
            new KeysetPaginationConfig(10, [sql_keyset_column('t.id', SortOrder::ASC)], [5]),
        ));
    }

    public function test_set_operation_without_order_by_orders_by_keyset(): void
    {
        $parsed = sql_parse('SELECT id FROM t UNION SELECT id FROM u');
        $parsed->traverse(new KeysetPaginationModifier(
            new KeysetPaginationConfig(10, [sql_keyset_column('id', SortOrder::DESC)], [5]),
        ));

        static::assertSame(
            'SELECT * FROM (SELECT id FROM t UNION SELECT id FROM u) _keyset_subq WHERE id < $1 ORDER BY id DESC LIMIT 10',
            $parsed->deparse(),
        );
    }

    public function test_throws_when_cursor_count_mismatch(): void
    {
        $this->expectException(PaginationException::class);
        $this->expectExceptionMessageIsOrContains('Cursor values count (1) must match columns count (2)');

        $parsed = sql_parse('SELECT * FROM users ORDER BY created_at, id');

        $modifier = new KeysetPaginationModifier(
            new KeysetPaginationConfig(
                10,
                [
                    sql_keyset_column('created_at', SortOrder::ASC),
                    sql_keyset_column('id', SortOrder::ASC),
                ],
                [42],
            ),
        );
        $parsed->traverse($modifier);
    }

    public function test_throws_when_no_columns(): void
    {
        $this->expectException(PaginationException::class);
        $this->expectExceptionMessageIsOrContains('Keyset pagination requires at least one column');

        $parsed = sql_parse('SELECT * FROM users ORDER BY id');

        $modifier = new KeysetPaginationModifier(new KeysetPaginationConfig(10, []));
        $parsed->traverse($modifier);
    }

    public function test_all_desc_composite_key_uses_row_comparison(): void
    {
        static::assertSame('SELECT * FROM users WHERE (created_at, id) < ($1, $2) ORDER BY created_at DESC, id DESC LIMIT 10', sql_to_keyset_query(
            'SELECT * FROM users',
            10,
            [sql_keyset_column('created_at', SortOrder::DESC), sql_keyset_column('id', SortOrder::DESC)],
            ['2025-01-01', 7],
        ));
    }

    public function test_order_by_not_matching_keys_is_rejected(): void
    {
        $this->expectException(PaginationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Keyset pagination requires ORDER BY item #1 to be the key "id ASC" with no NULLS clause, ordinal, expression or USING',
        );

        sql_to_keyset_query('SELECT * FROM users ORDER BY name', 10, [sql_keyset_column('id')]);
    }

    public function test_query_limit_is_rejected(): void
    {
        $this->expectException(PaginationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Keyset pagination sets its own LIMIT; remove LIMIT and OFFSET from the query and pass the page size as the limit',
        );

        sql_to_keyset_query('SELECT * FROM users ORDER BY id LIMIT 5', 10, [sql_keyset_column('id')]);
    }

    public function test_query_offset_is_rejected(): void
    {
        $this->expectException(PaginationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Keyset pagination sets its own LIMIT; remove LIMIT and OFFSET from the query and pass the page size as the limit',
        );

        sql_to_keyset_query('SELECT * FROM users ORDER BY id OFFSET 5', 10, [sql_keyset_column('id')]);
    }

    public function test_set_operation_limit_is_rejected(): void
    {
        $this->expectException(PaginationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Keyset pagination sets its own LIMIT; remove LIMIT and OFFSET from the query and pass the page size as the limit',
        );

        sql_to_keyset_query('SELECT id FROM t UNION SELECT id FROM u ORDER BY id LIMIT 5', 10, [sql_keyset_column(
            'id',
        )]);
    }

    public function test_set_operation_offset_is_rejected(): void
    {
        $this->expectException(PaginationException::class);
        $this->expectExceptionMessageIsOrContains(
            'Keyset pagination sets its own LIMIT; remove LIMIT and OFFSET from the query and pass the page size as the limit',
        );

        sql_to_keyset_query('SELECT id FROM t UNION SELECT id FROM u OFFSET 5', 10, [sql_keyset_column('id')]);
    }

    public function test_set_operation_branch_limit_is_kept(): void
    {
        static::assertSame('SELECT * FROM ((SELECT id FROM t LIMIT 5) UNION SELECT id FROM u) _keyset_subq ORDER BY id ASC LIMIT 10', sql_to_keyset_query(
            '(SELECT id FROM t LIMIT 5) UNION (SELECT id FROM u)',
            10,
            [sql_keyset_column('id')],
        ));
    }
}
