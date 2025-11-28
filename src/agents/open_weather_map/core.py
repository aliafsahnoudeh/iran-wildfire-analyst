# ---------------------------------------------------------------------------
# 3. OpenWeather One Call 3.0
#    Docs: https://openweathermap.org/api/one-call-3
#    Example:
#    https://api.openweathermap.org/data/3.0/onecall?lat={lat}&lon={lon}&appid={API key}
# ---------------------------------------------------------------------------

from __future__ import annotations

from typing import Any, Dict, Iterable, Optional

import requests

OPENWEATHER_ONECALL_URL = "https://api.openweathermap.org/data/3.0/onecall"


def get_openweather_onecall(
    latitude: float,
    longitude: float,
    api_key: str,
    exclude: Optional[Iterable[str]] = None,
    units: str = "metric",
    lang: str = "en",
    timeout: int = 30,
) -> Dict[str, Any]:
    """
    Call OpenWeather One Call 3.0 for current + forecast conditions.

    Parameters
    ----------
    latitude, longitude:
        Point of interest.
    api_key:
        OpenWeather API key, with One Call 3.0 enabled.
    exclude:
        Optional iterable of sections to exclude, e.g. ["minutely", "alerts"].
        Valid values: "current", "minutely", "hourly", "daily", "alerts".
    units:
        "standard", "metric", or "imperial".
    lang:
        Language code for textual weather descriptions.
    timeout:
        HTTP timeout in seconds.

    Returns
    -------
    dict
        Parsed JSON response.
    """
    params: Dict[str, Any] = {
        "lat": latitude,
        "lon": longitude,
        "appid": api_key,
        "units": units,
        "lang": lang,
    }

    if exclude:
        params["exclude"] = ",".join(exclude)

    resp = requests.get(OPENWEATHER_ONECALL_URL, params=params, timeout=timeout)
    resp.raise_for_status()
    return resp.json()
