<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Tests\Integration\Client;

use Flow\PostgreSql\QueryBuilder\Schema\ColumnType;
use Flow\PostgreSql\Tests\Fixtures\Converter\Mood;
use Flow\PostgreSql\Tests\Fixtures\Converter\MoodConverter;
use Flow\PostgreSql\Tests\Integration\PostgreSqlTestCase;
use PHPUnit\Framework\Attributes\RequiresFunction;

use function Flow\PostgreSql\DSL\cast;
use function Flow\PostgreSql\DSL\create;
use function Flow\PostgreSql\DSL\literal;
use function Flow\PostgreSql\DSL\select;
use function iterator_to_array;

final class PgSqlClientExtensionTypesTest extends PostgreSqlTestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        $client = $this->pgsqlContext()->client();
        $client->beginTransaction();
        $client->execute(create()->extension('hstore')->ifNotExists());
        $client->execute(create()->extension('citext')->ifNotExists());
        $client->execute(create()->extension('ltree')->ifNotExists());

        foreach (['flow_mood_a', 'flow_mood_b'] as $schema) {
            $client->execute(create()->schema($schema));
            $client->execute(create()->enumType($schema . '.mood')->labels('happy', 'sad'));
        }

        $client->converters()->register(new MoodConverter());
    }

    protected function tearDown(): void
    {
        $this->pgsqlContext()->client()->rollBack();

        parent::tearDown();
    }

    #[RequiresFunction('pg_set_chunked_rows_size')]
    public function test_every_read_route_gives_the_values_of_the_default_and_the_registered_converters(): void
    {
        $client = $this->pgsqlContext()->client();
        $query = select(
            cast(literal('"a"=>"1", "n"=>NULL, "1"=>"x"'), ColumnType::custom('hstore'))->as('tags'),
            cast(literal('{"\"b\"=>\"2\"",NULL}'), ColumnType::array(ColumnType::custom('hstore')))->as('tag_list'),
            cast(literal('Flow'), ColumnType::custom('citext'))->as('label'),
            cast(literal('{Foo,"b,c",NULL}'), ColumnType::array(ColumnType::custom('citext')))->as('labels'),
            cast(literal('a.b.c'), ColumnType::custom('ltree'))->as('path'),
            cast(literal('happy'), ColumnType::custom('mood', 'flow_mood_a'))->as('mood_a'),
            cast(literal('sad'), ColumnType::custom('mood', 'flow_mood_b'))->as('mood_b'),
        );
        $rows = [[
            'tags' => [1 => 'x', 'a' => '1', 'n' => null],
            'tag_list' => [['b' => '2'], null],
            'label' => 'Flow',
            'labels' => ['Foo', 'b,c', null],
            'path' => 'a.b.c',
            'mood_a' => Mood::HAPPY,
            'mood_b' => Mood::SAD,
        ]];

        static::assertSame($rows, $client->fetchAll($query));
        static::assertSame($rows, iterator_to_array($client->stream($query)));
        static::assertSame($rows, iterator_to_array($client->cursor($query)->iterate()));
        static::assertSame([1 => 'x', 'a' => '1', 'n' => null], $client->fetchScalar($query));
    }
}
