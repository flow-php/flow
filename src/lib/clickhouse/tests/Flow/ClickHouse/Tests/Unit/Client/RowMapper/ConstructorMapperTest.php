<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Client\RowMapper;

use Flow\ClickHouse\Exception\MappingException;
use Flow\ClickHouse\Tests\Mother\ContextMother;
use LogicException;
use PHPUnit\Framework\TestCase;

use function Flow\ClickHouse\DSL\clickhouse_constructor_mapper;

final class ConstructorMapperTest extends TestCase
{
    public function test_class_does_not_exist(): void
    {
        $this->expectExceptionObject(new MappingException('Failed to map row to "Missing\User": Class does not exist'));

        clickhouse_constructor_mapper('Missing\User');
    }

    public function test_class_has_no_constructor(): void
    {
        $this->expectExceptionObject(
            new MappingException('Failed to map row to "' . NoConstructor::class . '": Class has no constructor'),
        );

        clickhouse_constructor_mapper(NoConstructor::class);
    }

    public function test_constructor_that_throws(): void
    {
        try {
            clickhouse_constructor_mapper(ThrowingConstructor::class)->map(['id' => 1], ContextMother::any());
        } catch (MappingException $e) {
            static::assertSame(
                'Failed to map row to "' . ThrowingConstructor::class . '": id 1 is taken',
                $e->getMessage(),
            );
            static::assertInstanceOf(LogicException::class, $e->getPrevious());

            return;
        }

        static::fail('The error of the constructor is lost.');
    }

    public function test_map(): void
    {
        $user = clickhouse_constructor_mapper(ConstructedUser::class)->map([
            'nickname' => 'jd',
            'extra' => true,
            'active' => false,
            'id' => 1,
        ], ContextMother::any());

        static::assertSame(1, $user->id);
        static::assertSame('jd', $user->nickname);
        static::assertFalse($user->active);
    }

    public function test_map_a_null(): void
    {
        static::assertNull(clickhouse_constructor_mapper(ConstructedUser::class)->map([
            'id' => 1,
            'nickname' => null,
        ], ContextMother::any())->nickname);
    }

    public function test_missing_column(): void
    {
        $this->expectExceptionObject(
            new MappingException('Property "id" not found on class "' . ConstructedUser::class . '"'),
        );

        clickhouse_constructor_mapper(ConstructedUser::class)->map(['nickname' => 'jd'], ContextMother::any());
    }

    public function test_missing_column_of_a_default_and_of_a_nullable_parameter(): void
    {
        $user = clickhouse_constructor_mapper(ConstructedUser::class)->map(['id' => 1], ContextMother::any());

        static::assertNull($user->nickname);
        static::assertTrue($user->active);
    }
}

final readonly class ConstructedUser
{
    public function __construct(
        public int $id,
        public ?string $nickname,
        public bool $active = true,
    ) {}
}

final class NoConstructor {}

final readonly class ThrowingConstructor
{
    public function __construct(int $id)
    {
        throw new LogicException('id ' . $id . ' is taken');
    }
}
