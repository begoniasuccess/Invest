from unittest.mock import patch

from dashboard.page_cache import snapshot


def test_cache_expiry_and_clear():
    with patch("dashboard.page_cache.monotonic") as clock:
        clock.return_value = 1
        load = snapshot(60)(object)
        first = load()
        assert load() is first
        clock.return_value = 61
        second = load()
        assert second is not first
        load.cache_clear()
        assert load() is not second
