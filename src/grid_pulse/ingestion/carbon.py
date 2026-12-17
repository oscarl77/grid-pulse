from datetime import UTC, datetime

import httpx

BASE_URL = "https://api.carbonintensity.org.uk"


def fetch_national_intensity() -> dict:
    """Call the /intensity endpoint and return the parsed JSON"""
    response = httpx.get(f"{BASE_URL}/intensity", timeout=10)
    response.raise_for_status()
    return response.json()


def build_envelope(payload: dict) -> dict:
    source = "carbonintensity"
    endpoint = "/intensity"
    current_time = datetime.now(UTC).isoformat()
    return {"source": source, "endpoint": endpoint, "fetched_at": current_time, "payload": payload}


if __name__ == "__main__":
    print(build_envelope(fetch_national_intensity()))
