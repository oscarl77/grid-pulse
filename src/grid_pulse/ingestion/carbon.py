import httpx

BASE_URL = "https://api.carbonintensity.org.uk"


def _get_json(path: str) -> dict:
    response = httpx.get(f"{BASE_URL}{path}", timeout=10)
    response.raise_for_status()
    return response.json()


def fetch_national_intensity() -> dict:
    """Call the national /intensity endpoint and return the parsed JSON"""
    return _get_json("/intensity")


def fetch_regional_intensity() -> dict:
    """Call the regional /intensity endpoint and return the parsed JSON"""
    return _get_json("/regional")
