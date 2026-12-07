"""
Forecast accuracy metrics

Errors are forecast minus actual, so a positive error is an over-forecast.
"""

from collections.abc import Sequence

def _check_inputs(actuals: Sequence[float], *others: Sequence[float]) -> None:
    if not actuals:
        raise ValueError("no values to score")
    for other in others:
        if len(other) != len(actuals):
            raise ValueError(f"length mismatch: {len(actuals)} actuals against {len(other)} values")

def _total_actual(actuals: Sequence[float]) -> float:
    total = sum(actuals)
    if total <= 0:
        raise ValueError("undefined when actuals sum to zero or less")
    return total

def wape(actuals: Sequence[float], forecasts: Sequence[float]) -> float:
    """Weighted absolute percentage error: total absolute error over total actual."""
    _check_inputs(actuals, forecasts)
    return sum(abs(f - a) for a, f in zip(actuals, forecasts)) / _total_actual(actuals)

def bias(actuals: Sequence[float], forecasts: Sequence[float]) -> float:
    """Signed error over total actual. Positive means forecasts ran high."""
    _check_inputs(actuals, forecasts)
    return sum(f - a for a, f in zip(actuals, forecasts)) / _total_actual(actuals)

def coverage(actuals: Sequence[float], lows: Sequence[float], highs: Sequence[float]) -> float:
    """Share of actuals inside their forecast range, bounds included."""
    _check_inputs(actuals, lows, highs)
    inside = sum(1 for a, low, high in zip(actuals, lows, highs) if low <= a <= high)
    return inside / len(actuals)

def longest_same_sign_run(actuals: Sequence[float], forecasts: Sequence[float]) -> int:
    """Most consecutive errors with the same sign. An exact forecast ends a run."""
    _check_inputs(actuals, forecasts)
    longest = current = previous_sign = 0
    for a, f in zip(actuals, forecasts):
        sign = (f > a) - (f < a)
        if sign == 0:
            current = 0
        elif sign == previous_sign:
            current += 1
        else:
            current = 1
        previous_sign = sign
        longest = max(longest, current)
    return longest