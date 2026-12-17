from datetime import datetime, timedelta

from grid_pulse.ingestion.carbon import build_envelope


def test_build_envelope() -> None:
    payload = {
        "data": [
            {
                "from": "2026-12-17T19:00Z",
                "to": "2026-12-17T19:30Z",
                "intensity": {"forecast": 120, "actual": 118, "index": "moderate"},
            }
        ]
    }
    output = build_envelope(payload)
    assert output["source"] == "carbonintensity"
    assert output["endpoint"] == "/intensity"
    assert output["payload"] == payload
    ts = datetime.fromisoformat(output["fetched_at"])
    assert ts.tzinfo is not None
    assert ts.utcoffset() == timedelta(0)
