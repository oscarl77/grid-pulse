from datetime import UTC, datetime


def build_envelope(source: str, endpoint: str, payload: dict) -> dict:
    current_time = datetime.now(UTC).isoformat()
    return {"source": source, "endpoint": endpoint, "fetched_at": current_time, "payload": payload}
