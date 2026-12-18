from datetime import UTC, datetime, timedelta

from grid_pulse.ingestion.elexon import build_window_params


def test_window_crosses_midnight() -> None:
    now = datetime(2026, 12, 18, 0, 30, tzinfo=UTC)

    params = build_window_params(now, timedelta(hours=2))

    assert params["publishDateTimeFrom"] == "2026-12-17T22:30Z"
    assert params["publishDateTimeTo"] == "2026-12-18T00:30Z"
