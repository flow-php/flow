<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Tests\Unit\IO\Loader;

use Flow\ETL\Adapter\ClickHouse\IO\Loader\KeyBatches;
use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use InvalidArgumentException as NativeInvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function array_fill_keys;
use function Flow\ClickHouse\DSL\clickhouse_connection_params;
use function Flow\ClickHouse\DSL\clickhouse_native_connection_params;
use function str_repeat;

final class KeyBatchesTest extends TestCase
{
    /**
     * Each bracket and each comma has 3 bytes in the URL.
     *
     * @param array{int<1, max>, int<1, max>} $limits
     * @param array<string, list<mixed>> $values
     * @param list<array<string, list<mixed>>> $batches
     */
    #[TestWith([[19, 100], [], [['id' => [4, 3, 2, 1]]]], 'one batch that fits exactly')]
    #[TestWith([[20, 100], [], [['id' => [4, 3, 2, 1]]]], 'one batch')]
    #[TestWith([[18, 100], [], [['id' => [3, 2, 1]], ['id' => [4]]]], 'cut by a key')]
    #[TestWith([
        [23, 100],
        ['v' => ['a', 'b', 'c', 'd']],
        [['id' => [2, 1], 'v' => ['b', 'a']], ['id' => [4, 3], 'v' => ['d', 'c']]],
    ], 'cut by a value that fits exactly')]
    #[TestWith([
        [100, 29],
        ['n' => [1, 2, 3, 4]],
        [['id' => [2, 1], 'n' => [2, 1]], ['id' => [4, 3], 'n' => [4, 3]]],
    ], 'cut by the URL')]
    #[TestWith([
        [100, 30],
        ['n' => [1, 2, 3, 4]],
        [['id' => [3, 2, 1], 'n' => [3, 2, 1]], ['id' => [4], 'n' => [4]]],
    ], 'cut by the URL that fits exactly')]
    public function test_batches(array $limits, array $values, array $batches): void
    {
        static::assertSame($batches, new KeyBatches(...$limits)->of(
            ['id' => 'UInt8', 'n' => 'UInt8', 'v' => 'String'],
            ['id' => [1, 2, 3, 4]],
            $values,
        ));
    }

    public function test_the_last_row_is_the_first_and_batches_keep_the_order_of_the_rows(): void
    {
        static::assertSame(
            [
                ['id' => [3, 2, 1], 'country' => ['c', 'b', 'a'], 'v' => [30, 20, 10]],
                ['id' => [5, 4], 'country' => ['e', 'd'], 'v' => [50, 40]],
            ],
            new KeyBatches(33, 100)->of(
                ['id' => 'UInt8', 'country' => 'String', 'v' => 'UInt8'],
                ['id' => [1, 2, 3, 4, 5], 'country' => ['a', 'b', 'c', 'd', 'e']],
                ['v' => [10, 20, 30, 40, 50]],
            ),
        );
    }

    public function test_no_rows(): void
    {
        static::assertSame([], new KeyBatches()->of(['id' => 'UInt8'], ['id' => []], []));
    }

    public function test_the_default_limit_of_a_parameter(): void
    {
        $text = str_repeat('a', 131_072 - 12);

        static::assertCount(1, new KeyBatches()->of(['id' => 'String'], ['id' => [$text]], []));

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('needs 131073 bytes in the URL');

        new KeyBatches()->of(['id' => 'String'], ['id' => [$text . 'a']], []);
    }

    public function test_the_default_limit_of_the_url(): void
    {
        $columns = ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'];
        $types = array_fill_keys($columns, 'String');
        $fits = str_repeat('a', 130_000 - 12);

        static::assertCount(2, new KeyBatches()->of($types, array_fill_keys($columns, [$fits, '']), []));

        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Row 1 needs 1040008 bytes in the URL for its 8 columns.');

        new KeyBatches()->of($types, array_fill_keys($columns, [$fits . 'a']), []);
    }

    public function test_the_encoded_text_of_a_container_is_counted(): void
    {
        // %5B%5B%27it%5C%27s%27%2CNULL%5D%5D
        $types = ['id' => 'UInt8', 'v' => 'Array(Nullable(String))'];

        static::assertCount(1, new KeyBatches(34, 100)->of($types, ['id' => [1]], ['v' => [["it's", null]]]));

        $this->expectExceptionObject(
            new InvalidArgumentException(
                'A value of column "v" needs 34 bytes in the URL. An update sends values as query parameters, and ClickHouse limits one parameter there to 33 bytes. Delete the rows by key and insert them again, or use the native transport: clickhouse_extension_transport().',
            ),
        );

        new KeyBatches(33, 100)->of($types, ['id' => [1]], ['v' => [["it's", null]]]);
    }

    public function test_a_key_with_one_byte_too_much(): void
    {
        $this->expectExceptionObject(
            new InvalidArgumentException(
                'A value of key column "id" needs 9 bytes in the URL. Keys go to the server as query parameters, and ClickHouse limits one parameter there to 8 bytes. Use a shorter key, or the native transport: clickhouse_extension_transport().',
            ),
        );

        new KeyBatches(8, 100)->of(['id' => 'UInt8'], ['id' => [1, 100]], []);
    }

    public function test_a_row_with_one_byte_too_much_for_the_url(): void
    {
        $this->expectExceptionObject(
            new InvalidArgumentException(
                'Row 2 needs 15 bytes in the URL for its 2 columns. Keys and values go to the server as query parameters, and ClickHouse limits all parameters of one query there to about 14 bytes. Load fewer columns at once, or use the native transport: clickhouse_extension_transport().',
            ),
        );

        new KeyBatches(100, 14)->of(['id' => 'UInt8', 'v' => 'UInt8'], ['id' => [1, 2]], ['v' => [1, 20]]);
    }

    public function test_a_connection_over_http_has_the_default_limits(): void
    {
        static::assertEquals(new KeyBatches(), KeyBatches::for(clickhouse_connection_params()));
    }

    public function test_a_connection_that_is_not_http_gets_one_batch_and_no_size_is_refused(): void
    {
        $large = str_repeat('a', 2_000_000);

        static::assertSame(
            [['id' => [3, 2, 1], 'v' => ['c', $large, 'a']]],
            KeyBatches::for(clickhouse_native_connection_params())->of(
                ['id' => 'UInt8', 'v' => 'String'],
                ['id' => [1, 2, 3]],
                ['v' => ['a', $large, 'c']],
            ),
        );
        static::assertSame(
            [],
            KeyBatches::for(clickhouse_native_connection_params())->of(['id' => 'UInt8'], ['id' => []], []),
        );
    }

    public function test_a_null_key_is_refused_without_limits_too(): void
    {
        $this->expectExceptionObject(
            new InvalidArgumentException(
                'Key column "id" has a null in row 2. ClickHouse finds no row by a null key. Remove the row before the load.',
            ),
        );

        KeyBatches::for(clickhouse_native_connection_params())->of(['id' => 'UInt8'], ['id' => [1, null]], []);
    }

    public function test_a_null_key(): void
    {
        $this->expectExceptionObject(
            new InvalidArgumentException(
                'Key column "country" has a null in row 3. ClickHouse finds no row by a null key. Remove the row before the load.',
            ),
        );

        new KeyBatches()->of(
            ['id' => 'UInt8', 'country' => 'Nullable(String)'],
            ['id' => [1, 2, 3], 'country' => ['NULL', '', null]],
            [],
        );
    }

    public function test_a_value_that_the_column_cannot_hold(): void
    {
        $this->expectException(NativeInvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Parameter "price" is 1.239, and Decimal(18, 2) holds 2 digits');

        new KeyBatches()->of(
            ['id' => 'UInt8', 'price' => 'Decimal(18, 2)'],
            ['id' => [1, 2]],
            ['price' => ['1.23', '1.239']],
        );
    }
}
