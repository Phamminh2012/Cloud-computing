"""Run: python -m ml.test_history"""
from datetime import datetime, timezone

from ml.history import month_range


def test_latest_is_last_completed_month():
    nov = datetime(2026, 11, 3, tzinfo=timezone.utc)
    assert month_range("2026-08:latest", today=nov) == [(2026, 8), (2026, 9), (2026, 10)]
    jan = datetime(2027, 1, 2, tzinfo=timezone.utc)
    assert month_range("2026-11:latest", today=jan)[-1] == (2026, 12)


def test_explicit_range_unchanged():
    assert month_range("2025-11:2026-01") == [(2025, 11), (2025, 12), (2026, 1)]


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
    print("ok")
