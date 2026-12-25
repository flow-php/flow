<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\ClickHouse\Values\Schema;

use Flow\ETL\Values\Schema\Metadata;

use const PHP_INT_MAX;

enum ClickHouseMetadata: string
{
    case ALIAS = 'clickhouse_column_alias';
    case CODEC = 'clickhouse_column_codec';
    case COMMENT = 'clickhouse_column_comment';
    case DEFAULT = 'clickhouse_column_default';
    case EPHEMERAL = 'clickhouse_column_ephemeral';
    case MATERIALIZED = 'clickhouse_column_materialized';
    case PRECISION = 'clickhouse_column_precision';
    case PRIMARY_KEY = 'clickhouse_column_primary_key';
    case SCALE = 'clickhouse_column_scale';
    case SORTING_KEY = 'clickhouse_column_sorting_key';
    case TTL = 'clickhouse_column_ttl';
    case TYPE = 'clickhouse_column_type';

    /**
     * @param string $expression SQL text, not quoted
     */
    public static function alias(string $expression): Metadata
    {
        return Metadata::with(self::ALIAS->value, $expression);
    }

    /**
     * @param string $codec without CODEC, for example "Delta, ZSTD"
     */
    public static function codec(string $codec): Metadata
    {
        return Metadata::with(self::CODEC->value, $codec);
    }

    public static function comment(string $comment): Metadata
    {
        return Metadata::with(self::COMMENT->value, $comment);
    }

    /**
     * @param string $expression SQL text, not quoted: "'new'", "now()"
     */
    public static function default(string $expression): Metadata
    {
        return Metadata::with(self::DEFAULT->value, $expression);
    }

    /**
     * @param null|string $expression SQL text, not quoted
     */
    public static function ephemeral(?string $expression = null): Metadata
    {
        // Metadata holds no null
        return Metadata::with(self::EPHEMERAL->value, $expression ?? true);
    }

    /**
     * @param string $expression SQL text, not quoted
     */
    public static function materialized(string $expression): Metadata
    {
        return Metadata::with(self::MATERIALIZED->value, $expression);
    }

    public static function precision(int $precision): Metadata
    {
        return Metadata::with(self::PRECISION->value, $precision);
    }

    /**
     * @param int $position columns with the same position keep the order of the schema
     */
    public static function primaryKey(int $position = PHP_INT_MAX): Metadata
    {
        return Metadata::with(self::PRIMARY_KEY->value, $position);
    }

    public static function scale(int $scale): Metadata
    {
        return Metadata::with(self::SCALE->value, $scale);
    }

    /**
     * @param int $position columns with the same position keep the order of the schema
     */
    public static function sortingKey(int $position = PHP_INT_MAX): Metadata
    {
        return Metadata::with(self::SORTING_KEY->value, $position);
    }

    /**
     * @param string $expression SQL text, not quoted
     */
    public static function ttl(string $expression): Metadata
    {
        return Metadata::with(self::TTL->value, $expression);
    }

    /**
     * @param string $type the full type with Nullable, for example "LowCardinality(Nullable(String))"
     */
    public static function type(string $type): Metadata
    {
        return Metadata::with(self::TYPE->value, $type);
    }
}
