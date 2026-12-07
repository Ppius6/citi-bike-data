import pytest

from scripts.ml.metrics import bias, coverage, longest_same_sign_run, wape

class TestWape:
    def test_perfect_forecast_is_zero(self):
        assert wape([100, 200], [100, 200]) == 0

    def test_weights_errors_by_volume(self):
        # 10 off on 100 and 10 off on 900: 20 / 1000, not the mean of 10% and 1.1%
        assert wape([100, 900], [110, 890]) == pytest.approx(0.02)

    def test_over_and_under_forecasts_do_not_cancel(self):
        assert wape([100, 100], [150, 50]) == pytest.approx(0.5)

    def test_matches_the_recorded_baseline(self):
        # Same month last year, November 2025 to October 2026 (decision 0015)
        actuals = [76157, 48224, 39367, 25568, 62022, 81917, 95013, 109583, 108902, 110777, 106342, 111058]
        baseline = [85026, 54855, 50340, 45186, 73055, 81355, 93068, 96674, 107447, 108164, 115629, 104050]
        assert wape(actuals, baseline) == pytest.approx(0.095, abs=0.0005)

class TestBias:
    def test_over_forecast_is_positive(self):
        assert bias([100], [120]) == pytest.approx(0.2)

    def test_under_forecast_is_negative(self):
        assert bias([100], [80]) == pytest.approx(-0.2)

    def test_opposite_errors_cancel(self):
        assert bias([100, 100], [150, 50]) == 0


class TestCoverage:
    def test_counts_actuals_inside_the_range(self):
        assert coverage([10, 20, 30, 40], [5, 25, 25, 35], [15, 35, 35, 45]) == pytest.approx(0.75)

    def test_bounds_count_as_inside(self):
        assert coverage([10, 20], [10, 15], [15, 20]) == 1


class TestLongestSameSignRun:
    def test_counts_consecutive_over_forecasts(self):
        assert longest_same_sign_run([100] * 5, [110, 110, 90, 110, 110]) == 2

    def test_exact_forecast_breaks_a_run(self):
        assert longest_same_sign_run([100] * 3, [110, 100, 110]) == 1

    def test_all_exact_is_zero(self):
        assert longest_same_sign_run([100, 100], [100, 100]) == 0


class TestInvalidInputs:
    def test_empty_input_raises(self):
        with pytest.raises(ValueError, match="no values"):
            wape([], [])

    def test_length_mismatch_raises(self):
        with pytest.raises(ValueError, match="length mismatch"):
            bias([1, 2], [1])

    def test_zero_actuals_raise(self):
        with pytest.raises(ValueError, match="zero"):
            wape([0, 0], [1, 1])