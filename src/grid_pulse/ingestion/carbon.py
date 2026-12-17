from datetime import UTC, datetime

import httpx

BASE_URL = "https://api.carbonintensity.org.uk"


def _get_json(path: str) -> dict:
    response = httpx.get(f"{BASE_URL}{path}", timeout=10)
    response.raise_for_status()
    return response.json()


def fetch_national_intensity() -> dict:
    """Call the /intensity endpoint and return the parsed JSON"""
    return _get_json("/intensity")


def fetch_regional_intensity() -> dict:
    return _get_json("/regional")


def build_envelope(endpoint: str, payload: dict) -> dict:
    source = "carbonintensity"
    current_time = datetime.now(UTC).isoformat()
    return {"source": source, "endpoint": endpoint, "fetched_at": current_time, "payload": payload}
