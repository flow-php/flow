<?php

declare(strict_types=1);

namespace Flow\ClickHouse\Schema;

use Flow\ClickHouse\Exception\TypeMappingException;
use Flow\ClickHouse\Sql\Identifier;
use Flow\ClickHouse\Sql\InputColumn;
use Flow\ClickHouse\Sql\OuterLevelSplitter;
use Flow\ClickHouse\Sql\StringLiteral;
use Flow\Types\Exception\InvalidArgumentException as FlowInvalidArgumentException;
use Flow\Types\Type;
use Flow\Types\Type\Logical\DateTimeType;
use Flow\Types\Type\Logical\DateType;
use Flow\Types\Type\Logical\HTMLElementType;
use Flow\Types\Type\Logical\HTMLType;
use Flow\Types\Type\Logical\JsonType;
use Flow\Types\Type\Logical\ListType;
use Flow\Types\Type\Logical\MapType;
use Flow\Types\Type\Logical\NumericStringType;
use Flow\Types\Type\Logical\OptionalType;
use Flow\Types\Type\Logical\StructureType;
use Flow\Types\Type\Logical\TimeType;
use Flow\Types\Type\Logical\TimeZoneType;
use Flow\Types\Type\Logical\UuidType;
use Flow\Types\Type\Logical\XMLElementType;
use Flow\Types\Type\Logical\XMLType;
use Flow\Types\Type\Native\BooleanType;
use Flow\Types\Type\Native\EnumType;
use Flow\Types\Type\Native\FloatType;
use Flow\Types\Type\Native\IntegerType;
use Flow\Types\Type\Native\StringType;
use InvalidArgumentException;

use function array_key_exists;
use function Flow\Types\DSL\type_boolean;
use function Flow\Types\DSL\type_date;
use function Flow\Types\DSL\type_datetime;
use function Flow\Types\DSL\type_float;
use function Flow\Types\DSL\type_integer;
use function Flow\Types\DSL\type_list;
use function Flow\Types\DSL\type_map;
use function Flow\Types\DSL\type_null;
use function Flow\Types\DSL\type_numeric_string;
use function Flow\Types\DSL\type_optional;
use function Flow\Types\DSL\type_string;
use function Flow\Types\DSL\type_structure;
use function Flow\Types\DSL\type_time;
use function Flow\Types\DSL\type_uuid;
use function implode;
use function preg_match;
use function trim;

final readonly class TypesMap
{
    /**
     * @param array<string, Type<mixed>> $flowTypes by full type, e.g. 'Decimal(18, 2)', or by name, e.g. 'JSON'. The full type wins
     * @param array<class-string<Type<mixed>>, string> $clickHouseTypes by Flow type class, e.g. [DateType::class => 'Date']
     */
    public function __construct(
        private array $flowTypes = [],
        private array $clickHouseTypes = [],
    ) {}

    /**
     * @param Type<mixed> $type
     *
     * @throws TypeMappingException
     */
    public function toClickHouseType(Type $type): string
    {
        if (array_key_exists($type::class, $this->clickHouseTypes)) {
            return $this->clickHouseTypes[$type::class];
        }

        return match (true) {
            $type instanceof IntegerType => 'Int64',
            $type instanceof FloatType => 'Float64',
            $type instanceof BooleanType => 'Bool',
            $type instanceof StringType,
            $type instanceof EnumType,
            $type instanceof TimeZoneType,
            $type instanceof XMLType,
            $type instanceof XMLElementType,
            $type instanceof HTMLType,
            $type instanceof HTMLElementType,
            $type instanceof JsonType,
                => 'String',
            $type instanceof UuidType => 'UUID',
            $type instanceof DateType => 'Date32',
            $type instanceof DateTimeType => self::clickHouseDateTime($type->zoneName()),
            $type instanceof TimeType => 'Time64(6)',
            $type instanceof ListType => 'Array(' . $this->toClickHouseType($type->element()) . ')',
            $type instanceof MapType => $this->clickHouseMap($type),
            $type instanceof StructureType => $this->clickHouseTuple($type),
            $type instanceof OptionalType => $this->clickHouseNullable($type),
            $type instanceof NumericStringType => throw TypeMappingException::noPrecision($type->toString()),
            default => throw TypeMappingException::noClickHouseType($type->toString()),
        };
    }

    /**
     * @throws TypeMappingException
     *
     * @return Type<mixed>
     */
    public function toFlowType(string $clickHouseType): Type
    {
        if (array_key_exists($clickHouseType, $this->flowTypes)) {
            return $this->flowTypes[$clickHouseType];
        }

        $type = new OuterLevelSplitter()->nameAndArguments($clickHouseType);

        if ($type === null) {
            throw TypeMappingException::brokenType($clickHouseType);
        }

        if (array_key_exists($type['name'], $this->flowTypes)) {
            return $this->flowTypes[$type['name']];
        }

        $arguments = $type['arguments'] ?? '';

        return match ($type['name']) {
            'Int8', 'Int16', 'Int32', 'Int64', 'UInt8', 'UInt16', 'UInt32' => type_integer(),
            'UInt64', 'Int128', 'Int256', 'UInt128', 'UInt256', 'Decimal' => type_numeric_string(),
            'Float32', 'Float64' => type_float(),
            'Bool' => type_boolean(),
            'String', 'FixedString', 'Enum8', 'Enum16', 'IPv4', 'IPv6' => type_string(),
            'UUID' => type_uuid(),
            'Date', 'Date32' => type_date(),
            'DateTime' => self::dateTime($arguments, $clickHouseType),
            'DateTime64' => self::dateTime64(self::arguments($arguments, $clickHouseType), $clickHouseType),
            'Time' => type_time(),
            'Time64' => (int) $arguments > 6
                ? throw TypeMappingException::fractionTooLong($clickHouseType)
                : type_time(),
            'Nothing' => type_null(),
            'Nullable' => type_optional($this->argument($arguments, $clickHouseType)),
            'LowCardinality' => $this->argument($arguments, $clickHouseType),
            'Array' => type_list($this->argument($arguments, $clickHouseType)),
            'Map' => $this->map(self::arguments($arguments, $clickHouseType), $clickHouseType),
            'Tuple' => $this->tuple(self::arguments($arguments, $clickHouseType), $clickHouseType),
            'Nested' => type_list($this->tuple(self::arguments($arguments, $clickHouseType), $clickHouseType)),
            'SimpleAggregateFunction' => $this->argument(
                self::arguments($arguments, $clickHouseType)[1] ?? '',
                $clickHouseType,
            ),
            default => throw TypeMappingException::noFlowType($clickHouseType),
        };
    }

    /**
     * @param string $argument a type inside $clickHouseType
     *
     * @throws TypeMappingException
     *
     * @return Type<mixed>
     */
    private function argument(string $argument, string $clickHouseType): Type
    {
        return $argument === ''
            ? throw TypeMappingException::brokenType($clickHouseType)
            : $this->toFlowType($argument);
    }

    /**
     * @throws TypeMappingException
     *
     * @return list<string>
     */
    private static function arguments(string $text, string $clickHouseType): array
    {
        try {
            return new OuterLevelSplitter()->atCommas($text);
        } catch (InvalidArgumentException $e) {
            throw TypeMappingException::brokenType($clickHouseType, $e);
        }
    }

    /**
     * @throws TypeMappingException
     */
    private static function clickHouseDateTime(string $zone): string
    {
        return preg_match('/^[+-]/', $zone) === 1
            ? throw TypeMappingException::offsetZone($zone)
            : 'DateTime64(6, ' . StringLiteral::of($zone) . ')';
    }

    /**
     * @param MapType<array-key, mixed> $type
     *
     * @throws TypeMappingException
     */
    private function clickHouseMap(MapType $type): string
    {
        return (
            'Map('
            . $this->toClickHouseType(self::mapKey($type->key()))
            . ', '
            . $this->toClickHouseType($type->value())
            . ')'
        );
    }

    /**
     * @param OptionalType<mixed> $type
     *
     * @throws TypeMappingException
     */
    private function clickHouseNullable(OptionalType $type): string
    {
        $base = $this->toClickHouseType($type->base());

        try {
            return InputColumn::nullableForm($base);
        } catch (InvalidArgumentException $e) {
            throw TypeMappingException::noNullableForm($type->toString(), $e);
        }
    }

    /**
     * @param StructureType<array<array-key, mixed>> $type
     *
     * @throws TypeMappingException
     */
    private function clickHouseTuple(StructureType $type): string
    {
        $fields = [];

        foreach ($type->elements() as $element) {
            if ($element->optional) {
                throw TypeMappingException::optionalField($type->toString(), $element->name);
            }

            $fields[] =
                Identifier::inExpression((string) $element->name) . ' ' . $this->toClickHouseType($element->type);
        }

        return 'Tuple(' . implode(', ', $fields) . ')';
    }

    /**
     * @throws TypeMappingException
     *
     * @return Type<mixed>
     */
    private static function dateTime(string $quotedZone, string $clickHouseType): Type
    {
        if ($quotedZone === '') {
            return type_datetime();
        }

        $zone = trim($quotedZone, "'");

        try {
            return type_datetime($zone);
        } catch (FlowInvalidArgumentException $e) {
            throw TypeMappingException::unknownTimeZone($clickHouseType, $zone, $e);
        }
    }

    /**
     * @param list<string> $arguments the precision and the zone
     *
     * @throws TypeMappingException
     *
     * @return Type<mixed>
     */
    private static function dateTime64(array $arguments, string $clickHouseType): Type
    {
        if ((int) ($arguments[0] ?? '') > 6) {
            throw TypeMappingException::fractionTooLong($clickHouseType);
        }

        return self::dateTime($arguments[1] ?? '', $clickHouseType);
    }

    /**
     * @param list<string> $arguments the key and the value
     *
     * @throws TypeMappingException
     *
     * @return Type<mixed>
     */
    private function map(array $arguments, string $clickHouseType): Type
    {
        return type_map(
            self::mapKey($this->argument($arguments[0] ?? '', $clickHouseType)),
            $this->argument($arguments[1] ?? '', $clickHouseType),
        );
    }

    /**
     * @param Type<mixed> $type
     *
     * @throws TypeMappingException
     */
    private static function mapKey(Type $type): IntegerType|StringType
    {
        return $type instanceof StringType || $type instanceof IntegerType
            ? $type
            : throw TypeMappingException::mapKey($type->toString());
    }

    /**
     * @param list<string> $elements "name type"
     *
     * @throws TypeMappingException
     *
     * @return Type<mixed>
     */
    private function tuple(array $elements, string $clickHouseType): Type
    {
        if ($elements === []) {
            throw TypeMappingException::noFlowType($clickHouseType);
        }

        $splitter = new OuterLevelSplitter();
        $types = [];

        foreach ($elements as $element) {
            ['name' => $name, 'type' => $type] = $splitter->tupleElement($element);

            if ($name === null) {
                throw TypeMappingException::unnamedTupleElement($clickHouseType, $element);
            }

            $types[$name] = $this->toFlowType($type);
        }

        return type_structure($types);
    }
}
