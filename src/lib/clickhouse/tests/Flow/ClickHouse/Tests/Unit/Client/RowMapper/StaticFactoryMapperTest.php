<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client\RowMapper;

use Flow\ClickHouse\Exception\MappingException;
use Flow\ClickHouse\Tests\Mother\ContextMother;
use LogicException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_static_factory_mapper;

final class StaticFactoryMapperTest extends TestCase
{
    public function test_class_does_not_exist(): void
    {
        $this->expectExceptionObject(new MappingException('Failed to map row to "Missing\User": Class does not exist'));

        clickhouse_static_factory_mapper('Missing\User', 'fromRow');
    }

    public function test_factory_that_throws(): void
    {
        try {
            clickhouse_static_factory_mapper(BuiltUser::class, 'failing')->map(['id' => 1], ContextMother::any());
        } catch (MappingException $e) {
            static::assertSame('Failed to map row to "' . BuiltUser::class . '": boom', $e->getMessage());
            static::assertInstanceOf(LogicException::class, $e->getPrevious());

            return;
        }

        static::fail('The error of the factory is lost.');
    }

    public function test_map(): void
    {
        $row = ['id' => 1, 'extra' => null];

        static::assertSame(
            $row,
            clickhouse_static_factory_mapper(BuiltUser::class, 'fromRow')->map($row, ContextMother::any())->row,
        );
    }

    /**
     * @param non-empty-string $method
     */
    #[TestWith(['missing', 'Static factory method "' . BuiltUser::class . '::missing()" does not exist'])]
    #[TestWith(['notStatic', 'Factory method "' . BuiltUser::class . '::notStatic()" must be declared static'])]
    #[TestWith(['_notPublic', 'Factory method "' . BuiltUser::class . '::_notPublic()" must be declared public'])]
    public function test_refused_method(string $method, string $message): void
    {
        $this->expectExceptionObject(new MappingException($message));

        clickhouse_static_factory_mapper(BuiltUser::class, $method);
    }
}

final readonly class BuiltUser
{
    /**
     * @param array<string, mixed> $row
     */
    public function __construct(
        public array $row,
    ) {}

    /**
     * @param array<string, mixed> $row
     */
    public static function failing(array $row): self
    {
        throw new LogicException('boom');
    }

    /**
     * @param array<string, mixed> $row
     */
    public static function fromRow(array $row): self
    {
        return new self($row);
    }

    /**
     * @param array<string, mixed> $row
     */
    private static function _notPublic(array $row): self
    {
        return new self($row);
    }

    /**
     * @param array<string, mixed> $row
     */
    public function notStatic(array $row): self
    {
        return new self($row);
    }
}
