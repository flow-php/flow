<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Tests\Unit\Sql;

use Flow\ClickHouse\Sql\OuterLevelSplitter;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class OuterLevelSplitterTest extends TestCase
{
    #[TestWith(['SELECT 1', "(SELECT 1\n)"])]
    #[TestWith(["SELECT 1;; \n", "(SELECT 1\n)"])]
    #[TestWith(['SELECT 1; -- end', "(SELECT 1\n)"])]
    #[TestWith(['SELECT 1; /* a /* b */ c */ ;', "(SELECT 1\n)"])]
    #[TestWith(['SELECT 1 -- end;', "(SELECT 1\n)"])]
    #[TestWith(['-- start;' . "\nSELECT 1", "(-- start;\nSELECT 1\n)"])]
    #[TestWith(["SELECT '; -- a';", "(SELECT '; -- a'\n)"])]
    #[TestWith(['SELECT 1; SELECT 2;', "(SELECT 1; SELECT 2\n)"])]
    #[TestWith(['', "(\n)"])]
    public function test_as_subquery(string $sql, string $subquery): void
    {
        static::assertSame($subquery, new OuterLevelSplitter()->asSubquery($sql));
    }

    /**
     * @param list<string> $parts
     */
    #[TestWith(['', []])]
    #[TestWith(['  ', []])]
    #[TestWith(['UInt8', ['UInt8']])]
    #[TestWith(['UInt8, String', ['UInt8', 'String']])]
    #[TestWith(["  UInt8 ,\n String ", ['UInt8', 'String']])]
    #[TestWith(['UInt8,', ['UInt8', '']])]
    #[TestWith(['a Array(UInt8), b Map(String, UInt8)', ['a Array(UInt8)', 'b Map(String, UInt8)']])]
    #[TestWith(['Map(String, Tuple(a UInt8, b String)), UInt8', ['Map(String, Tuple(a UInt8, b String))', 'UInt8']])]
    #[TestWith(['[1, 2], {a, b}, 3', ['[1, 2]', '{a, b}', '3']])]
    #[TestWith(["'b, c)' = 2, 'it\\'s' = 3", ["'b, c)' = 2", "'it\\'s' = 3"]])]
    #[TestWith(["'it''s, x', 1", ["'it''s, x'", '1']])]
    #[TestWith(["'a\\\\', 1", ["'a\\\\'", '1']])]
    #[TestWith(["'`', 1, '`'", ["'`'", '1', "'`'"]])]
    #[TestWith(['`a, (\\` b` UInt8, c String', ['`a, (\\` b` UInt8', 'c String']])]
    public function test_at_commas(string $text, array $parts): void
    {
        static::assertSame($parts, new OuterLevelSplitter()->atCommas($text));
    }

    #[TestWith(['Array(UInt8, String'])]
    #[TestWith(['UInt8), String'])]
    #[TestWith(["'a, b"])]
    #[TestWith(["'a, b\\'"])]
    #[TestWith(['`a, b'])]
    public function test_at_commas_refuses_an_open_bracket_or_quote(string $text): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessageIsOrContains('bracket or a quote without its pair: ' . $text);

        new OuterLevelSplitter()->atCommas($text);
    }

    /**
     * @param list<string> $keywords
     * @param array<string, string> $parts
     */
    #[TestWith([
        "MergeTree PARTITION BY toYYYYMM(`day`) PRIMARY KEY `id` ORDER BY (`id`, `a`) SAMPLE BY `id` TTL `day` + toIntervalDay(1) WHERE `note` = 'x TTL y SETTINGS z' SETTINGS index_granularity = 4096",
        ['PARTITION BY', 'PRIMARY KEY', 'ORDER BY', 'SAMPLE BY', 'TTL', 'SETTINGS'],
        [
            '' => 'MergeTree',
            'PARTITION BY' => 'toYYYYMM(`day`)',
            'PRIMARY KEY' => '`id`',
            'ORDER BY' => '(`id`, `a`)',
            'SAMPLE BY' => '`id`',
            'TTL' => "`day` + toIntervalDay(1) WHERE `note` = 'x TTL y SETTINGS z'",
            'SETTINGS' => 'index_granularity = 4096',
        ],
    ])]
    #[TestWith(['Memory', ['ORDER BY', 'SETTINGS'], ['' => 'Memory']])]
    #[TestWith(['Memory SETTINGS a = 1', ['ORDER BY', 'SETTINGS'], ['' => 'Memory', 'SETTINGS' => 'a = 1']])]
    #[TestWith([
        'E ORDER BY `TTL` TTL `SETTINGS`',
        ['ORDER BY', 'TTL', 'SETTINGS'],
        ['' => 'E', 'ORDER BY' => '`TTL`', 'TTL' => '`SETTINGS`'],
    ])]
    #[TestWith([
        'E ORDER BY f(1 TTL 2) TTL d',
        ['ORDER BY', 'TTL'],
        ['' => 'E', 'ORDER BY' => 'f(1 TTL 2)', 'TTL' => 'd'],
    ])]
    #[TestWith([
        'E ORDER BY TTL_days, xTTL, TTL2 TTL d',
        ['ORDER BY', 'TTL'],
        ['' => 'E', 'ORDER BY' => 'TTL_days, xTTL, TTL2', 'TTL' => 'd'],
    ])]
    #[TestWith(['E TTL a ORDER BY b', ['ORDER BY', 'TTL'], ['' => 'E', 'TTL' => 'a ORDER BY b']])]
    #[TestWith(['TTL d', ['TTL'], ['' => '', 'TTL' => 'd']])]
    public function test_at_keywords(string $text, array $keywords, array $parts): void
    {
        static::assertSame($parts, new OuterLevelSplitter()->atKeywords($text, $keywords));
    }

    #[TestWith(['CREATE TABLE a.b (`id` UInt8) ENGINE = E(1)', '`id` UInt8'])]
    #[TestWith([
        'CREATE TABLE `a (b` (`x)` Tuple(a UInt8), `y` String DEFAULT \')\')',
        "`x)` Tuple(a UInt8), `y` String DEFAULT ')'",
    ])]
    #[TestWith(['f([1, (2)])', '[1, (2)]'])]
    #[TestWith(['tuple()', ''])]
    #[TestWith(['[(1)] (2)', '2'])]
    public function test_inside_outer_brackets(string $text, string $inside): void
    {
        static::assertSame($inside, new OuterLevelSplitter()->insideOuterBrackets($text));
    }

    public function test_inside_outer_brackets_of_a_text_without_a_bracket(): void
    {
        $this->expectExceptionObject(new InvalidArgumentException('ClickHouse text has no brackets: `a (b)`'));

        new OuterLevelSplitter()->insideOuterBrackets('`a (b)`');
    }

    #[TestWith(['(a'])]
    #[TestWith(['a) (b)'])]
    public function test_inside_outer_brackets_refuses_a_bracket_without_its_pair(string $text): void
    {
        $this->expectExceptionObject(new InvalidArgumentException('ClickHouse text has a bracket or a quote without its pair: '
        . $text));

        new OuterLevelSplitter()->insideOuterBrackets($text);
    }

    #[TestWith(['SELECT 1', false])]
    #[TestWith(['', false])]
    #[TestWith(['SELECT 1;', false])]
    #[TestWith(['SELECT 1;;', false])]
    #[TestWith(["SELECT 1 ; ;\n\t; ", false])]
    #[TestWith(['SELECT 1; -- end', false])]
    #[TestWith(["SELECT 1; -- end; x\n; /* a /* b; */ c; */ # x; y\n#! z", false])]
    #[TestWith(["SELECT 'a; b'", false])]
    #[TestWith(["SELECT 'it\\'s; ok'", false])]
    #[TestWith(["SELECT 'it''s; ok'", false])]
    #[TestWith(["SELECT 'a\\\\'; x", true])]
    #[TestWith(['SELECT 1 AS "a; \\" b"', false])]
    #[TestWith(['SELECT 1 AS `a; \\` b`', false])]
    #[TestWith(['SELECT $$a; b$$, $x$a; $$ b$x$', false])]
    #[TestWith(['SELECT /* a; b */ 1', false])]
    #[TestWith(["SELECT 1 -- a; b\n", false])]
    #[TestWith(["SELECT 'a; b", false])]
    #[TestWith(["SELECT 'a; b\\", false])]
    #[TestWith(['SELECT `a; b', false])]
    #[TestWith(['SELECT /* a; b', false])]
    #[TestWith(['SELECT 1; SELECT 2', true])]
    #[TestWith(['SELECT 1;; x', true])]
    #[TestWith(["SELECT 1; -- end\nDROP TABLE a", true])]
    #[TestWith(['SELECT 1; /* a */ x', true])]
    #[TestWith(["SELECT 1; 'a", true])]
    #[TestWith(["SELECT (1; ')'", true])]
    #[TestWith(['SELECT 1 - 2 / 3; x', true])]
    #[TestWith(['SELECT a$x$; DROP TABLE b; SELECT c$x$', true])]
    #[TestWith(['SELECT $x$; DROP TABLE b', true])]
    public function test_has_text_after_semicolon(string $sql, bool $hasText): void
    {
        static::assertSame($hasText, new OuterLevelSplitter()->hasTextAfterSemicolon($sql));
    }

    #[TestWith(['a UInt8', 'a', 'UInt8'])]
    #[TestWith(["a \n\t Array(String)", 'a', 'Array(String)'])]
    #[TestWith(['`a b` Decimal(9, 2)', 'a b', 'Decimal(9, 2)'])]
    #[TestWith(['`a\\`b\\\\c` String', 'a`b\\c', 'String'])]
    #[TestWith(['`String` String', 'String', 'String'])]
    #[TestWith(['UInt8', null, 'UInt8'])]
    #[TestWith(['Decimal(9, 2)', null, 'Decimal(9, 2)'])]
    #[TestWith(["Enum8('a b' = 1)", null, "Enum8('a b' = 1)"])]
    #[TestWith(['`a`', null, '`a`'])]
    #[TestWith(['', null, ''])]
    #[TestWith(['DOUBLE PRECISION', null, 'DOUBLE PRECISION'])]
    #[TestWith(['double  precision', null, 'double  precision'])]
    #[TestWith(['TINYINT SIGNED', null, 'TINYINT SIGNED'])]
    #[TestWith(['INT1 UNSIGNED', null, 'INT1 UNSIGNED'])]
    #[TestWith(['BINARY LARGE OBJECT', null, 'BINARY LARGE OBJECT'])]
    #[TestWith(['BINARY VARYING(8)', null, 'BINARY VARYING(8)'])]
    #[TestWith(['CHAR VARYING', null, 'CHAR VARYING'])]
    #[TestWith(['NATIONAL CHAR', null, 'NATIONAL CHAR'])]
    #[TestWith(['NATIONAL CHARACTER LARGE OBJECT', null, 'NATIONAL CHARACTER LARGE OBJECT'])]
    #[TestWith(['NCHAR VARYING(3)', null, 'NCHAR VARYING(3)'])]
    #[TestWith(['a DOUBLE PRECISION', 'a', 'DOUBLE PRECISION'])]
    #[TestWith(['`double` PRECISION', 'double', 'PRECISION'])]
    #[TestWith(['doubles PRECISION', 'doubles', 'PRECISION'])]
    public function test_tuple_element(string $element, ?string $name, string $type): void
    {
        static::assertSame(['name' => $name, 'type' => $type], new OuterLevelSplitter()->tupleElement($element));
    }

    #[TestWith(['String', 'String', null])]
    #[TestWith(['Tuple()', 'Tuple', ''])]
    #[TestWith(['Array(Nullable(String))', 'Array', 'Nullable(String)'])]
    #[TestWith(["DateTime64(3, 'UTC')", 'DateTime64', "3, 'UTC'"])]
    #[TestWith(["Enum8('a)' = 1,\n 'b' = 2)", 'Enum8', "'a)' = 1,\n 'b' = 2"])]
    #[TestWith(['Map( String, UInt8 )', 'Map', ' String, UInt8 '])]
    public function test_name_and_arguments(string $type, string $name, ?string $arguments): void
    {
        static::assertSame(
            ['name' => $name, 'arguments' => $arguments],
            new OuterLevelSplitter()->nameAndArguments($type),
        );
    }

    #[TestWith([''])]
    #[TestWith(['Array(String'])]
    #[TestWith(['Array(String) x'])]
    #[TestWith(['DOUBLE PRECISION'])]
    #[TestWith(['(String)'])]
    #[TestWith(["String\n"])]
    public function test_name_and_arguments_of_a_text_that_is_no_type(string $type): void
    {
        static::assertNull(new OuterLevelSplitter()->nameAndArguments($type));
    }

    #[TestWith(['select 1', 'SELECT'])]
    #[TestWith(["\n\t ALTER TABLE a DELETE WHERE 1", 'ALTER'])]
    #[TestWith(["-- INSERT\nSELECT 1", 'SELECT'])]
    #[TestWith(["# INSERT\n#!DROP\nSELECT 1", 'SELECT'])]
    #[TestWith(['/* a /* INSERT */ c */ OPTIMIZE TABLE a', 'OPTIMIZE'])]
    #[TestWith(['((SELECT 1)) UNION ALL (SELECT 2)', 'SELECT'])]
    #[TestWith(['( /* a */ ( -- b' . "\n" . 'WITH 1 AS a SELECT a))', 'WITH'])]
    #[TestWith(['', null])]
    #[TestWith(['  ', null])]
    #[TestWith(['/* SELECT 1', null])]
    #[TestWith(['-- SELECT 1', null])]
    #[TestWith(["#\tINSERT\nSELECT 1", null])]
    #[TestWith(['1 + 1', null])]
    #[TestWith(["'SELECT'", null])]
    public function test_first_keyword(string $sql, ?string $keyword): void
    {
        static::assertSame($keyword, new OuterLevelSplitter()->firstKeyword($sql));
    }

    #[TestWith(['SELECT 1 FORMAT JSON', 'JSON'])]
    #[TestWith(['SELECT 1 format json ;', 'json'])]
    #[TestWith(['SELECT 1 FORMAT `JSON`', 'JSON'])]
    #[TestWith(['SELECT 1 FORMAT JSON SETTINGS max_threads=1', 'JSON'])]
    #[TestWith(['SELECT 1 FORMAT JSON -- note', 'JSON'])]
    #[TestWith(["SELECT 1 FORMAT JSON; /* a /* b */ c */ ;\n", 'JSON'])]
    #[TestWith(['SELECT 1 FORMAT CSV FORMAT JSON', 'JSON'])]
    #[TestWith(["SELECT 'FORMAT JSON'", null])]
    #[TestWith(['SELECT $$ FORMAT JSON $$', null])]
    #[TestWith(['SELECT 1 -- FORMAT JSON', null])]
    #[TestWith(['SELECT 1 /* FORMAT JSON */', null])]
    #[TestWith(['SELECT format FROM t', null])]
    #[TestWith(['SELECT t.FORMAT x FROM t', null])]
    #[TestWith(['SELECT (SELECT 1 FORMAT JSON)', null])]
    #[TestWith(['SELECT 1 AS format', null])]
    #[TestWith(['INSERT INTO a FORMAT CSV 1', null])]
    #[TestWith(['', null])]
    public function test_format_clause(string $sql, ?string $format): void
    {
        static::assertSame($format, new OuterLevelSplitter()->formatClause($sql));
    }

    /**
     * @param list<string> $statements
     */
    #[TestWith(['SELECT 1', ['SELECT 1']])]
    #[TestWith(['SELECT 1; SELECT 2;', ['SELECT 1', 'SELECT 2']])]
    #[TestWith(["SELECT ';'; SELECT 2", ["SELECT ';'", 'SELECT 2']])]
    #[TestWith(["SELECT 1 -- a; b\n; SELECT 2", ['SELECT 1 -- a; b', 'SELECT 2']])]
    #[TestWith(['SELECT 1 /* ; */; SELECT 2', ['SELECT 1 /* ; */', 'SELECT 2']])]
    #[TestWith(['SELECT `a;b`; SELECT 2', ['SELECT `a;b`', 'SELECT 2']])]
    #[TestWith(['SELECT $a$;$a$; SELECT 2', ['SELECT $a$;$a$', 'SELECT 2']])]
    #[TestWith(["  SELECT 1 ;\n\n SELECT 2 ; -- end\n", ['SELECT 1', 'SELECT 2']])]
    #[TestWith([';;', []])]
    #[TestWith(['', []])]
    #[TestWith(['-- only a comment', []])]
    public function test_at_semicolons(string $sql, array $statements): void
    {
        static::assertSame($statements, new OuterLevelSplitter()->atSemicolons($sql));
    }
}
