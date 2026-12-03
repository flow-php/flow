<?php

declare(strict_types=1);

namespace Flow\ETL\Tests\Context;

use Brick\Math\BigDecimal;
use Brick\Math\RoundingMode;
use Flow\ETL\Foundation\Calculator\Calculator;
use Flow\ETL\Foundation\Calculator\Rounding;

use function pack;
use function sprintf;
use function unpack;
use function var_export;

final class DecimalDivisionContext
{
    public static function bigDecimalQuotientOfStringForms(
        float|int $a,
        float|int $b,
        int $scale,
        Rounding $rounding,
    ): float {
        // @mago-ignore analysis:possibly-invalid-argument
        return BigDecimal::of((string) $a)->dividedBy(BigDecimal::of((string) $b), $scale, match ($rounding) {
            Rounding::UP => RoundingMode::Up,
            Rounding::DOWN => RoundingMode::Down,
            Rounding::CEILING => RoundingMode::Ceiling,
            Rounding::FLOOR => RoundingMode::Floor,
            Rounding::HALF_UP => RoundingMode::HalfUp,
            Rounding::HALF_DOWN => RoundingMode::HalfDown,
            Rounding::HALF_CEILING => RoundingMode::HalfCeiling,
            Rounding::HALF_FLOOR => RoundingMode::HalfFloor,
            Rounding::HALF_EVEN => RoundingMode::HalfEven,
            Rounding::UNNECESSARY => RoundingMode::Unnecessary,
        })->toFloat();
    }

    /**
     * @param list<float|int> $dividends
     * @param list<float|int> $divisors
     * @param list<int> $scales
     *
     * @return list<string> each case where Calculator::divide() differs from the decimal division
     */
    public static function mismatches(array $dividends, array $divisors, array $scales): array
    {
        $calculator = new Calculator();
        $mismatches = [];

        foreach ($dividends as $a) {
            foreach ($divisors as $b) {
                foreach ($scales as $scale) {
                    foreach (Rounding::cases() as $rounding) {
                        if ($rounding === Rounding::UNNECESSARY) {
                            continue;
                        }

                        $mismatch = self::mismatch($calculator, $a, $b, $scale, $rounding);

                        if ($mismatch !== null) {
                            $mismatches[] = $mismatch;
                        }
                    }
                }
            }
        }

        return $mismatches;
    }

    public static function mismatch(
        Calculator $calculator,
        float|int $a,
        float|int $b,
        int $scale,
        Rounding $rounding,
    ): ?string {
        // var_export tells -0.0 from 0.0 and prints every digit of the double
        $expected = var_export(self::bigDecimalQuotientOfStringForms($a, $b, $scale, $rounding), true);
        $actual = var_export($calculator->divide($a, $b, $scale, $rounding), true);

        return $expected === $actual
            ? null
            : sprintf(
                '%s / %s at scale %d %s: decimal %s, divide %s',
                var_export($a, true),
                var_export($b, true),
                $scale,
                $rounding->name,
                $expected,
                $actual,
            );
    }

    public static function adjacent(float $value, int $direction): float
    {
        /** @var array{1: int} $bits */
        $bits = unpack('q', pack('d', $value));

        /** @var array{1: float} $float */
        $float = unpack('d', pack('q', $bits[1] + ($value >= 0 ? $direction : -$direction)));

        return $float[1];
    }
}
