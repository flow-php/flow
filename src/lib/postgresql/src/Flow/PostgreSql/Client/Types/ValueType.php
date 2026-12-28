<?php

declare(strict_types=1);

namespace Flow\PostgreSql\Client\Types;

enum ValueType: int
{
    case BIT = 1560;
    case BOOL = 16;

    case BOOL_ARRAY = 1000;
    case BPCHAR = 1042; // blank-padded char

    case BYTEA = 17;

    case CHAR = 18;
    case CIDR = 650;

    case DATE = 1082;
    case FLOAT4 = 700; // real
    case FLOAT4_ARRAY = 1021;
    case FLOAT8 = 701; // double precision
    case FLOAT8_ARRAY = 1022;

    case INET = 869;
    case INT2 = 21; // smallint
    case INT2_ARRAY = 1005;
    case INT4 = 23; // integer
    case INT4_ARRAY = 1007;

    case INT8 = 20; // bigint
    case INT8_ARRAY = 1016;
    case INTERVAL = 1186;

    case JSON = 114;
    case JSON_ARRAY = 199;
    case JSONB = 3802;
    case JSONB_ARRAY = 3807;
    case MACADDR = 829;
    case MACADDR8 = 774;
    case MONEY = 790;
    case NUMERIC = 1700;
    case OID = 26;
    case TEXT = 25;
    case TEXT_ARRAY = 1009;
    case TIME = 1083;
    case TIMESTAMP = 1114;
    case TIMESTAMPTZ = 1184;
    case TIMETZ = 1266;

    case UUID = 2950;
    case UUID_ARRAY = 2951;
    case VARBIT = 1562;
    case VARCHAR = 1043;
    case VARCHAR_ARRAY = 1015;

    case XML = 142;

    public function typeName(): string
    {
        return match ($this) {
            self::BIT => 'bit',
            self::BOOL => 'bool',
            self::BOOL_ARRAY => '_bool',
            self::BPCHAR => 'bpchar',
            self::BYTEA => 'bytea',
            self::CHAR => 'char',
            self::CIDR => 'cidr',
            self::DATE => 'date',
            self::FLOAT4 => 'float4',
            self::FLOAT4_ARRAY => '_float4',
            self::FLOAT8 => 'float8',
            self::FLOAT8_ARRAY => '_float8',
            self::INET => 'inet',
            self::INT2 => 'int2',
            self::INT2_ARRAY => '_int2',
            self::INT4 => 'int4',
            self::INT4_ARRAY => '_int4',
            self::INT8 => 'int8',
            self::INT8_ARRAY => '_int8',
            self::INTERVAL => 'interval',
            self::JSON => 'json',
            self::JSON_ARRAY => '_json',
            self::JSONB => 'jsonb',
            self::JSONB_ARRAY => '_jsonb',
            self::MACADDR => 'macaddr',
            self::MACADDR8 => 'macaddr8',
            self::MONEY => 'money',
            self::NUMERIC => 'numeric',
            self::OID => 'oid',
            self::TEXT => 'text',
            self::TEXT_ARRAY => '_text',
            self::TIME => 'time',
            self::TIMESTAMP => 'timestamp',
            self::TIMESTAMPTZ => 'timestamptz',
            self::TIMETZ => 'timetz',
            self::UUID => 'uuid',
            self::UUID_ARRAY => '_uuid',
            self::VARBIT => 'varbit',
            self::VARCHAR => 'varchar',
            self::VARCHAR_ARRAY => '_varchar',
            self::XML => 'xml',
        };
    }
}
