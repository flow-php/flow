<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\IO\Extractor\Pagination;

use Flow\ETL\Adapter\ClickHouse\IO\Extractor\Pagination\KeySetPage;
use Flow\ETL\Foundation\Exception\RuntimeException;
use Flow\ETL\Tests\FlowTestCase;
use PHPUnit\Framework\Attributes\TestWith;

use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_asc;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_desc;
use function Flow\ETL\Adapter\ClickHouse\clickhouse_pagination_key_set;
use function str_repeat;

final class KeySetPageTest extends FlowTestCase
{
    private const string MOVED = ', but it did not. Rows changed between the pages. Read again, or read in one query with from_clickhouse_stream()';

    private const string TIE = '; add a unique column (for example the primary key) to the keys as the least significant key';

    public function test_a_composite_key_differing_only_in_the_last_key(): void
    {
        $page = KeySetPage::of(
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('a'), clickhouse_pagination_key_asc('b')),
            [['a' => 1, 'b' => 1], ['a' => 1, 'b' => 2], ['a' => 1, 'b' => 3]],
            2,
            ['a' => 1, 'b' => 1],
        );

        static::assertSame([['a' => 1, 'b' => 1], ['a' => 1, 'b' => 2]], $page->rows);
        static::assertSame(['a' => 1, 'b' => 2], $page->cursor);
        static::assertSame(['a' => 1, 'b' => 3], $page->lookahead);
    }

    public function test_a_composite_tie_with_mixed_directions(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIs('Pagination requires unique keys, but two rows share the key (a = 2, b = \'x\')'
        . self::TIE);

        KeySetPage::of(
            clickhouse_pagination_key_set(clickhouse_pagination_key_desc('a'), clickhouse_pagination_key_asc('b')),
            [['a' => 2, 'b' => 'x'], ['a' => 2, 'b' => 'x'], ['a' => 1, 'b' => 'y']],
            2,
            null,
        );
    }

    public function test_a_full_page_points_at_the_next_row(): void
    {
        $page = KeySetPage::of(
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
            [['id' => 1, 'v' => 'a'], ['id' => 2, 'v' => 'b'], ['id' => 3, 'v' => 'c']],
            2,
            null,
        );

        static::assertSame([['id' => 1, 'v' => 'a'], ['id' => 2, 'v' => 'b']], $page->rows);
        static::assertSame(['id' => 2], $page->cursor);
        static::assertSame(['id' => 3], $page->lookahead);
    }

    /**
     * @param list<array<string, mixed>> $rows
     */
    #[TestWith([[]])]
    #[TestWith([[['id' => 1], ['id' => 2]]])]
    public function test_a_last_page(array $rows): void
    {
        $page = KeySetPage::of(clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')), $rows, 2, null);

        static::assertSame($rows, $page->rows);
        static::assertNull($page->cursor);
        static::assertNull($page->lookahead);
    }

    public function test_a_long_key_is_cut_in_the_message(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIs(
            "Pagination requires unique keys, but two rows share the key (id = '"
            . str_repeat('ż', 63)
            . '…)'
            . self::TIE,
        );

        KeySetPage::of(
            clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')),
            [['id' => str_repeat('ż', 70)], ['id' => str_repeat('ż', 70)]],
            2,
            null,
        );
    }

    /**
     * @param list<array<string, mixed>> $rows
     */
    #[TestWith([[]])]
    #[TestWith([[['id' => 4]]])]
    #[TestWith([[['id' => '3']]])]
    public function test_a_moved_border(array $rows): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIs('Pagination expected the next page to start at the key (id = 3)' . self::MOVED);

        KeySetPage::of(clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')), $rows, 2, ['id' => 3]);
    }

    /**
     * @param list<array<string, mixed>> $rows
     */
    #[TestWith([[['id' => 1], ['id' => 1], ['id' => 2]], 'id = 1'])]
    #[TestWith([[['id' => 1], ['id' => 2], ['id' => 2]], 'id = 2'])]
    public function test_a_tie(array $rows, string $key): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIs(
            'Pagination requires unique keys, but two rows share the key (' . $key . ')' . self::TIE,
        );

        KeySetPage::of(clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')), $rows, 2, null);
    }

    /**
     * @param list<array<string, mixed>> $rows
     */
    #[TestWith([[['id' => 1], ['v' => 2]], 'Column "id" not found in result row for pagination'])]
    #[TestWith([
        [['id' => 1], ['id' => 1], ['id' => null]],
        'Pagination requires non-null keys, but a row has NULL in the key column(s) "id"; filter them out with IS NOT NULL or choose non-null keys',
    ])]
    #[TestWith([[['id' => 1], ['id' => [2]]], 'Unsupported value type "array" in column "id" for pagination'])]
    public function test_a_wrong_key_value(array $rows, string $message): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessageIs($message);

        KeySetPage::of(clickhouse_pagination_key_set(clickhouse_pagination_key_asc('id')), $rows, 2, null);
    }
}
