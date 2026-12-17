from datetime import datetime, timedelta

import pytest

from grid_pulse.ingestion.carbon import build_envelope


@pytest.mark.parametrize(
    ("endpoint", "payload"),
    [
        (
            "/intensity",
            {
                "data": [
                    {
                        "from": "2026-12-17T19:00Z",
                        "to": "2026-12-17T19:30Z",
                        "intensity": {"forecast": 120, "actual": 118, "index": "moderate"},
                    }
                ]
            },
        ),
        (
            "/regional",
            {"data": [{"from": "2026-12-17T19:00Z", "regions": []}]},
        ),
    ],
)
def test_build_envelope(endpoint: str, payload: dict) -> None:
    output = build_envelope(endpoint, payload)
    assert output["source"] == "carbonintensity"
    assert output["endpoint"] == endpoint
    assert output["payload"] == payload
    ts = datetime.fromisoformat(output["fetched_at"])
    assert ts.utcoffset() == timedelta(0)
