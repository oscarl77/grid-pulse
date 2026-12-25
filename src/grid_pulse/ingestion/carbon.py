from datetime import UTC, datetime, timedelta

import httpx

BASE_URL = "https://api.carbonintensity.org.uk"


def _get_json(path: str) -> dict:
    response = httpx.get(f"{BASE_URL}{path}", timeout=10)
    response.raise_for_status()
    return response.json()


def fetch_national_intensity(window: timedelta = timedelta(hours=48)) -> dict:
    """Call the national /intensity/start/end endpoint and return the parsed JSON"""
    path = build_lookback_window_path("/intensity", datetime.now(UTC), window)
    return _get_json(path)


def fetch_regional_intensity() -> dict:
    """Call the regional /intensity endpoint and return the parsed JSON"""
    return _get_json("/regional")


def build_lookback_window_path(endpoint: str, now: datetime, lookback: timedelta) -> str:
    fmt = "%Y-%m-%dT%H:%MZ"
    start = (now - lookback).strftime(fmt)
    end = now.strftime(fmt)
    return f"{endpoint}/{start}/{end}"
