<?php

declare(strict_types=1);

namespace Thrift\Protocol;

interface TProtocol
{
    public function incrementRecursionDepth(): void;

    public function decrementRecursionDepth(): void;

    /**
     * @param-out string $name
     */
    public function readStructBegin(&$name): int;

    public function readStructEnd(): int;

    /**
     * @param-out string|null $name
     * @param-out int $fieldType
     * @param-out int $fieldId
     */
    public function readFieldBegin(&$name, &$fieldType, &$fieldId): int;

    public function readFieldEnd(): int;

    /**
     * @param-out int $elemType
     * @param-out int $size
     */
    public function readListBegin(&$elemType, &$size): int;

    public function readListEnd(): int;

    /**
     * @param-out bool $bool
     */
    public function readBool(&$bool): int;

    /**
     * @param-out int $byte
     */
    public function readByte(&$byte): int;

    /**
     * @param-out int $i16
     */
    public function readI16(&$i16): int;

    /**
     * @param-out int $i32
     */
    public function readI32(&$i32): int;

    /**
     * @param-out int $i64
     */
    public function readI64(&$i64): int;

    /**
     * @param-out float $dub
     */
    public function readDouble(&$dub): int;

    /**
     * @param-out string $str
     */
    public function readString(&$str): int;

    public function skip(int $type): int;

    public function writeStructBegin(string $name): int;

    public function writeStructEnd(): int;

    public function writeFieldBegin(string $fieldName, int $fieldType, int $fieldId): int;

    public function writeFieldEnd(): int;

    public function writeFieldStop(): int;

    public function writeListBegin(int $elemType, int $size): int;

    public function writeListEnd(): int;

    public function writeBool($bool): int;

    public function writeByte(int $byte): int;

    public function writeI16(int $value): int;

    public function writeI32(int $value): int;

    public function writeI64(int $value): int;

    public function writeDouble(float $dub): int;

    public function writeString(string $value): int;
}
