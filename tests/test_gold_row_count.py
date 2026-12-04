from datetime import date, timedelta

from transit.gold.row_count import CountCheck, count_check
from transit.holidays import is_holiday

D = date(2026, 11, 25)  # a Wednesday


def weeks_back(n, d=D):
    return d - timedelta(days=7 * n)


def test_not_enough_history():
    assert count_check(100, D, []) == CountCheck("not_enough_history", None, 0)
    assert count_check(100, D, [(weeks_back(1), 100)]) == CountCheck(
        "not_enough_history", None, 1
    )


def test_normal_and_unusual():
    history = [(weeks_back(1), 100), (weeks_back(2), 100)]
    assert count_check(120, D, history) == CountCheck("normal", 100.0, 2)
    assert count_check(121, D, history).status == "unusual"
    assert count_check(79, D, history).status == "unusual"
    assert count_check(80, D, history).status == "normal"
    assert count_check(121, D, history).baseline_visits == 100.0


def test_even_count_median_is_a_mean():
    history = [(weeks_back(1), 100), (weeks_back(2), 101)]
    assert count_check(100, D, history).baseline_visits == 100.5


def test_uses_the_newest_four():
    history = [(weeks_back(n), 100) for n in range(1, 5)]
    history.append((weeks_back(5), 5000))
    result = count_check(100, D, history)
    assert result.baseline_days == 4
    assert result.baseline_visits == 100.0
    assert result.status == "normal"


def test_ignores_later_other_weekday_and_old():
    history = [
        (D + timedelta(days=7), 5000),
        (D, 5000),
        (D - timedelta(days=1), 5000),  # a Tuesday
        (D - timedelta(days=63), 5000),  # too old
        (D - timedelta(days=56), 100),  # exactly 56 days back counts
        (weeks_back(1), 100),
    ]
    assert count_check(100, D, history) == CountCheck("normal", 100.0, 2)


def test_holiday():
    d = date(2027, 4, 21)
    assert count_check(1, d, [(weeks_back(1, d), 100)]) == CountCheck("holiday", None, 0)

    d = date(2027, 5, 5)
    assert is_holiday(date(2027, 4, 28)) is True
    assert is_holiday(date(2027, 4, 21)) is True
    history = [(weeks_back(n, d), 100) for n in range(1, 5)]
    result = count_check(100, d, history)
    assert result.baseline_days == 2


def test_after_coverage_is_ordinary():
    d = date(2029, 1, 3)
    history = [(weeks_back(1, d), 100), (weeks_back(2, d), 100)]
    assert count_check(100, d, history) == CountCheck("normal", 100.0, 2)
