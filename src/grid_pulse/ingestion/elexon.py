from datetime import UTC, datetime, timedelta

import httpx

BASE_URL = "https://data.elexon.co.uk/bmrs/api/v1"


def build_window_params(now: datetime, window: timedelta) -> dict:
    """Return the three params, with both dates formatted."""
    fmt = "%Y-%m-%dT%H:%MZ"
    return {
        "publishDateTimeFrom": (now - window).strftime(fmt),
        "publishDateTimeTo": now.strftime(fmt),
        "format": "json",
    }


def fetch_fuelhh(window: timedelta = timedelta(hours=2)) -> dict:
    """Return FUELHH records published within the last window."""
    params = build_window_params(datetime.now(UTC), window)
    response = httpx.get(f"{BASE_URL}/datasets/FUELHH", params=params, timeout=10)
    response.raise_for_status()
    return response.json()
