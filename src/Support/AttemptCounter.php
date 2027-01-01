<?php

declare(strict_types=1);

namespace BabelQueue\Support;

/**
 * Reads an attempts counter that any producer may have written, as a body member or a broker header.
 *
 * A job adds one for the current delivery, so the result stays one below the integer limit and the sum stays an int.
 *
 * @internal
 */
final class AttemptCounter
{
    /** What a value at or beyond the limit reads as. */
    public const MAX_PRIOR = PHP_INT_MAX - 1;

    /**
     * The attempts made before a delivery, as an int in 0 .. PHP_INT_MAX - 1. Never raises.
     *
     * A value at or beyond the limit, infinity included, reads as the limit, so a worker with bounded tries fails the
     * message; a negative value and NaN read as 0; a fraction is truncated.
     */
    public static function prior(mixed $value): int
    {
        // `+ 0` makes a numeric string an int, or a float when it is beyond the int range.
        if (is_string($value) && is_numeric($value)) {
            $value += 0;
        }

        // A float beyond the int range must not reach a cast: PHP 8.5+ warns, older versions give another number.
        if (is_float($value)) {
            if (is_nan($value) || $value <= 0) {
                return 0;
            }

            return $value >= self::MAX_PRIOR ? self::MAX_PRIOR : (int) $value;
        }

        return is_object($value) ? 0 : max(0, min((int) $value, self::MAX_PRIOR));
    }
}
