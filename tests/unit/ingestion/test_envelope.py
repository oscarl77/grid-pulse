from datetime import datetime, timedelta

import pytest

from grid_pulse.ingestion.envelope import build_envelope


@pytest.mark.parametrize(
    ("source", "endpoint", "payload"),
    [
        ("carbonintensity", "/intensity", {"data": []}),
        ("carbonintensity", "/regional", {"data": []}),
        ("elexon", "/datasets/FUELHH", {"data": []}),
    ],
)
def test_build_envelope(source: str, endpoint: str, payload: dict) -> None:
    output = build_envelope(source, endpoint, payload)
    assert output["source"] == source
    assert output["endpoint"] == endpoint
    assert output["payload"] == payload
    ts = datetime.fromisoformat(output["fetched_at"])
    assert ts.utcoffset() == timedelta(0)
