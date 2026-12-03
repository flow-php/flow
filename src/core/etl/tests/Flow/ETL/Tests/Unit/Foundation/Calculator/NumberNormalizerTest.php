<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Unit\Foundation\Calculator;

use Flow\ETL\Foundation\Calculator\Exception\InvalidScaleException;
use Flow\ETL\Foundation\Calculator\Exception\NonNumericValueException;
use Flow\ETL\Foundation\Calculator\NumberNormalizer;
use Flow\ETL\Tests\FlowTestCase;
use PHPUnit\Framework\Attributes\TestWith;

final class NumberNormalizerTest extends FlowTestCase
{
    public function test_normalize_invalid_numbers_to_string(): void
    {
        $this->expectException(NonNumericValueException::class);
        $this->expectExceptionMessageIsOrContains('foo');
        // @mago-ignore analysis:possibly-invalid-argument
        NumberNormalizer::toString('foo', scale: 0);
    }

    #[TestWith(['1', 6, '1'])]
    #[TestWith([1, 1, '1'])]
    #[TestWith([1.0, 1, '1'])]
    #[TestWith([1.1, 1, '1.1'])]
    #[TestWith([1.123456, 5, '1.12346'])]
    #[TestWith([1.1234568, 6, '1.123457'])]
    #[TestWith([1.1234568, 7, '1.1234568'])]
    #[TestWith([1.1234568, 9, '1.1234568'])]
    #[TestWith([3.23E-5, 6, '0.000032'])]
    #[TestWith([3.23E-5, 7, '0.0000323'])]
    #[TestWith([3.23E-5, 8, '0.0000323'])]
    #[TestWith(['3.23E-5', 12, '0.0000323'])]
    #[TestWith(['3.23e-5', 12, '0.0000323'])]
    #[TestWith([3.23E-5, 12, '0.0000323'])]
    #[TestWith(['1', 16, '1'])]
    #[TestWith(['1.0', 6, '1'])]
    #[TestWith(['1.50', 6, '1.5'])]
    /**
     * @param float|int|numeric-string $input
     * @param int $scale
     * @param string $output
     */
    public function test_normalize_numbers_to_string(int|string|float $input, int $scale, string $output): void
    {
        if (is_string($input)) {
            assert(is_numeric($input), 'String parameter $input must be numeric');
        }
        static::assertSame($output, NumberNormalizer::toString($input, scale: $scale));
    }

    public function test_using_invalid_scale(): void
    {
        $this->expectException(InvalidScaleException::class);
        $this->expectExceptionMessageIsOrContains('Scale "17" is invalid. It must be between 0 and 16.');
        $this->expectExceptionCode(0);
        NumberNormalizer::toString(1, scale: 17);
    }

    public function test_numeric_strings_and_ints_keep_digits_a_float_cannot_hold(): void
    {
        static::assertSame('0.12345678901234567891', NumberNormalizer::toString('0.12345678901234567891', scale: 16));
        static::assertSame('9007199254740993', NumberNormalizer::toString(9_007_199_254_740_993, scale: 16));
    }
}
