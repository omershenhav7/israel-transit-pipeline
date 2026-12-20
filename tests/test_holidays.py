from datetime import date, timedelta

from transit.holidays import COVERED_TO, holidays, is_holiday


def test_holidays_and_eves():
    assert is_holiday(date(2027, 4, 21)) is True
    assert is_holiday(date(2027, 4, 22)) is True
    assert holidays()[date(2027, 4, 21)] == "Passover eve"


def test_chol_hamoed_is_not_a_holiday():
    assert is_holiday(date(2027, 4, 25)) is False
    assert is_holiday(date(2027, 10, 19)) is False


def test_unknown_after_coverage():
    assert is_holiday(date(2028, 12, 31)) is False
    assert is_holiday(date(2029, 1, 1)) is None


def test_list_is_sane():
    h = holidays()
    assert len(h) == 34
    assert all(d <= COVERED_TO for d in h)
    for d, name in h.items():
        if not name.endswith(" eve"):
            eve = f"{name} eve"
            assert any(h.get(d - timedelta(days=n)) == eve for n in (1, 2)), (d, name)
