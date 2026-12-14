from datetime import date

from tests.spark.dataset import H0

from wikistream import daily_load

CLOSE_MS = (H0 + 2 * 86400 + 3600) * 1000


def test_a_day_closes_two_days_and_an_hour_after_its_start():
    assert daily_load.day_closed(date(2026, 12, 14), CLOSE_MS)
    assert not daily_load.day_closed(date(2026, 12, 14), CLOSE_MS - 1)
    assert not daily_load.day_closed(date(2026, 12, 15), CLOSE_MS)
