# https://home.openweathermap.org/myservices

from __future__ import annotations

from typing import Any, Dict

import requests

from .types import AirPollutionResponse, ForecastResponse, ReverseGeocodingResponse

OPENWEATHER_ONECALL_URL = "https://api.openweathermap.org/data/2.5/forecast"
OPENWEATHER_AIR_POLLUTION_URL = "http://api.openweathermap.org/data/2.5/air_pollution"


# TODO: pass the full list of parameters to the function
def get_openweather_onecall(
    latitude: float,
    longitude: float,
    api_key: str,
    timeout: int = 30,
) -> ForecastResponse:
    """
    You can search weather forecast for 5 days with data every 3 hours by geographic coordinates.
    All weather data can be obtained in JSON and XML formats.

    Official documentation: https://openweathermap.org/forecast5

    Parameters
    ----------
    lat	required	Latitude. If you need the geocoder to automatic convert city names and zip-codes to geo coordinates and the other way around, please use our Geocoding API
    lon	required	Longitude. If you need the geocoder to automatic convert city names and zip-codes to geo coordinates and the other way around, please use our Geocoding API
    appid	required	Your unique API key (you can always find it on your account page under the "API key" tab)
    units	optional	Units of measurement. standard, metric and imperial units are available. If you do not use the units parameter, standard units will be applied by default. Learn more
    mode	optional	Response format. JSON format is used by default. To get data in XML format use mode=xml. Learn more
    cnt	optional	A number of timestamps, which will be returned in the API response. Learn more
    units	optional	Units of measurement. standard, metric and imperial units are available. If you do not use the units parameter, standard units will be applied by default. Learn more
    lang	optional	You can use the lang parameter to get the output in your language. Learn more

    Returns
    -------
    ForecastResponse
    """
    params: Dict[str, Any] = {
        "lat": latitude,
        "lon": longitude,
        "appid": api_key,
    }

    resp = requests.get(OPENWEATHER_ONECALL_URL, params=params, timeout=timeout)
    resp.raise_for_status()
    json_response = resp.json()
    return ForecastResponse.from_dict(json_response)


# TODO: pass the full list of parameters to the function
def get_current_air_pollution_data(
    latitude: float,
    longitude: float,
    api_key: str,
    timeout: int = 30,
) -> AirPollutionResponse:
    """
    Air Pollution API provides current and forecast air pollution data for any coordinates on the globe.

    Official documentation: https://openweathermap.org/api/air-pollution

    Parameters
    ----------
    lat	required	Latitude. If you need the geocoder to automatic convert city names and zip-codes to geo coordinates and the other way around, please use our Geocoding API
    lon	required	Longitude. If you need the geocoder to automatic convert city names and zip-codes to geo coordinates and the other way around, please use our Geocoding API
    appid	required	Your unique API key (you can always find it on your account page under the "API key" tab)

    Returns
    -------
    AirPollutionResponse
    """
    params: Dict[str, Any] = {
        "lat": latitude,
        "lon": longitude,
        "appid": api_key,
    }

    resp = requests.get(OPENWEATHER_AIR_POLLUTION_URL, params=params, timeout=timeout)
    resp.raise_for_status()
    json_response = resp.json()
    return AirPollutionResponse.from_dict(json_response)


# TODO: pass the full list of parameters to the function
def get_historical_air_pollution_data(
    latitude: float,
    longitude: float,
    start: int,
    end: int,
    api_key: str,
    timeout: int = 30,
) -> AirPollutionResponse:
    """
    Air Pollution API provides historical air pollution data for any coordinates on the globe.

    Official documentation: https://openweathermap.org/api/air-pollution

    Parameters
    ----------
    lat	required	Latitude. If you need the geocoder to automatic convert city names and zip-codes to geo coordinates and the other way around, please use our Geocoding API
    lon	required	Longitude. If you need the geocoder to automatic convert city names and zip-codes to geo coordinates and the other way around, please use our Geocoding API
    start	required	Start date (unix time, UTC time zone), e.g. start=1606488670
    end	required	End date (unix time, UTC time zone), e.g. end=1606747870
    appid	required	Your unique API key (you can always find it on your account page under the "API key" tab)

    Returns
    -------
    AirPollutionResponse
    """
    params: Dict[str, Any] = {
        "lat": latitude,
        "lon": longitude,
        "appid": api_key,
        "start": start,
        "end": end,
    }

    resp = requests.get(
        OPENWEATHER_AIR_POLLUTION_URL + "/history", params=params, timeout=timeout
    )
    resp.raise_for_status()
    json_response = resp.json()
    return AirPollutionResponse.from_dict(json_response)


def get_reverse_geocoding(
    latitude: float, longitude: float, api_key: str, limit: int = 1, timeout: int = 30
) -> ReverseGeocodingResponse:
    """
    Reverse geocoding allows to get name of the location (city name or area name) by using geografical coordinates (lat, lon).
    The limit parameter in the API call allows you to cap how many location names you will see in the API response.

    Official documentation: https://openweathermap.org/api/geocoding-api

    Example of API call:
    http://api.openweathermap.org/geo/1.0/reverse?lat=51.5098&lon=-0.1180&limit=5&appid={API key}


    Parameters:
    lat, lon	required	Geographical coordinates (latitude, longitude)
    appid	required	Your unique API key (you can always find it on your account page under the "API key" tab)
    limit	optional	Number of the location names in the API response (several results can be returned in the API response)

    """
    params: Dict[str, Any] = {
        "lat": latitude,
        "lon": longitude,
        "appid": api_key,
        "limit": limit,
    }
    resp = requests.get(
        "http://api.openweathermap.org/geo/1.0/reverse", params=params, timeout=timeout
    )
    resp.raise_for_status()
    json_response = resp.json()
    return ReverseGeocodingResponse.from_dict(json_response)
