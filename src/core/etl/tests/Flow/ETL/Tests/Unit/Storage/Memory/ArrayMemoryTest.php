<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Storage\Memory;

use Flow\ETL\Foundation\Exception\InvalidArgumentException;
use Flow\ETL\Storage\Memory\ArrayMemory;
use Flow\ETL\Tests\FlowTestCase;

use function Flow\Types\DSL\type_integer;

final class ArrayMemoryTest extends FlowTestCase
{
    public function test_chunk_size_must_be_greater_than_0(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Chunk size must be greater than 0');

        new ArrayMemory()->chunks(0);
    }

    public function test_chunks(): void
    {
        $memory = new ArrayMemory([['id' => 1], ['id' => 2], ['id' => 3], ['id' => 4]]);

        static::assertCount(4, $memory->chunks(1));
        static::assertCount(1, $memory->chunks(4));
        static::assertCount(1, $memory->chunks(5));
        static::assertCount(2, $memory->chunks(2));
    }

    public function test_create_memory_from_invalid_data_structure(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Memory expects nested array data structure: array<array<mixed>>');

        // @mago-ignore analysis:invalid-argument
        new ArrayMemory([1, 2, 3]);
    }

    public function test_flat_values(): void
    {
        static::assertSame(
            [1, 2, 3, 4],
            new ArrayMemory([['id' => 1], ['id' => 2], ['id' => 3], ['id' => 4]])->flatValues(),
        );
    }

    public function test_map(): void
    {
        static::assertSame(
            [1, 2],
            new ArrayMemory([['id' => 1], ['id' => 2]])->map(static fn(?array $data): int => type_integer()->assert(
                $data['id'] ?? null,
            )),
        );
    }

    public function test_save_memory_from_invalid_data_structure(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('Memory expects nested array data structure: array<array<mixed>>');

        // @mago-ignore analysis:invalid-argument
        new ArrayMemory()->save([1, 2, 3]);
    }

    public function test_saving_multiple_entries_into_memory(): void
    {
        $memory = new ArrayMemory();
        $memory->save([['id' => 1], ['id' => 2]]);
        $memory->save([['id' => 3], ['id' => 4]]);
        $memory->save([['id' => 5]]);

        static::assertSame([['id' => 1], ['id' => 2], ['id' => 3], ['id' => 4], ['id' => 5]], $memory->dump());
        static::assertcount(5, $memory);
    }
}
