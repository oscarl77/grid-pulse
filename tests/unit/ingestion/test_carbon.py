from datetime import UTC, datetime, timedelta

from grid_pulse.ingestion.carbon import build_lookback_window_path


def test_build_lookback_window_path() -> None:
    endpoint = "/intensity"
    now = datetime(2026, 12, 25, 14, 0, 0, tzinfo=UTC)
    lookback = timedelta(hours=48)
    output = build_lookback_window_path(endpoint, now, lookback)
    assert output == "/intensity/2026-12-23T14:00Z/2026-12-25T14:00Z"
