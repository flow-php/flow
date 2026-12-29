<?php

declare(strict_types=1);

namespace Flow\ETL\Adapter\PostgreSql\Values\Schema;

use Flow\ETL\Adapter\PostgreSql\Foundation\Exception\TypeMappingException;
use Flow\PostgreSql\QueryBuilder\Schema\ColumnType;
use Flow\Types\Type;
use Flow\Types\Type\Logical\DateTimeType;
use Flow\Types\Type\Logical\DateType;
use Flow\Types\Type\Logical\HTMLElementType;
use Flow\Types\Type\Logical\HTMLType;
use Flow\Types\Type\Logical\JsonType;
use Flow\Types\Type\Logical\ListType;
use Flow\Types\Type\Logical\MapType;
use Flow\Types\Type\Logical\NumericStringType;
use Flow\Types\Type\Logical\StructureType;
use Flow\Types\Type\Logical\TimeType;
use Flow\Types\Type\Logical\TimeZoneType;
use Flow\Types\Type\Logical\UuidType;
use Flow\Types\Type\Logical\XMLElementType as LogicalXMLElementType;
use Flow\Types\Type\Logical\XMLType;
use Flow\Types\Type\Native\BooleanType;
use Flow\Types\Type\Native\EnumType;
use Flow\Types\Type\Native\FloatType;
use Flow\Types\Type\Native\IntegerType;
use Flow\Types\Type\Native\StringType;

use function array_key_exists;
use function array_merge;

final readonly class TypesMap
{
    /**
     * @var array<class-string<Type<mixed>>, ColumnType>
     */
    private array $columnTypeMap;

    /**
     * @param array<class-string<Type<mixed>>, ColumnType> $columnTypeOverrides
     */
    public function __construct(array $columnTypeOverrides = [])
    {
        $this->columnTypeMap = array_merge(self::defaultColumnTypes(), $columnTypeOverrides);
    }

    /**
     * @param Type<mixed> $type
     *
     * @throws TypeMappingException when the Flow type cannot be mapped
     */
    public function toColumnType(Type $type): ColumnType
    {
        $typeClass = $type::class;

        if (!array_key_exists($typeClass, $this->columnTypeMap)) {
            throw TypeMappingException::unsupportedFlowType($typeClass);
        }

        return $this->columnTypeMap[$typeClass];
    }

    /**
     * @return array<class-string<Type<mixed>>, ColumnType>
     */
    private static function defaultColumnTypes(): array
    {
        return [
            IntegerType::class => ColumnType::bigint(),
            StringType::class => ColumnType::text(),
            FloatType::class => ColumnType::doublePrecision(),
            NumericStringType::class => ColumnType::numeric(),
            BooleanType::class => ColumnType::boolean(),
            DateType::class => ColumnType::date(),
            TimeType::class => ColumnType::time(),
            DateTimeType::class => ColumnType::timestamp(),
            UuidType::class => ColumnType::uuid(),
            TimeZoneType::class => ColumnType::text(),
            JsonType::class => ColumnType::jsonb(),
            ListType::class => ColumnType::jsonb(),
            MapType::class => ColumnType::jsonb(),
            StructureType::class => ColumnType::jsonb(),
            EnumType::class => ColumnType::text(),
            XMLType::class => ColumnType::xml(),
            LogicalXMLElementType::class => ColumnType::xml(),
            HTMLType::class => ColumnType::text(),
            HTMLElementType::class => ColumnType::text(),
        ];
    }
}
