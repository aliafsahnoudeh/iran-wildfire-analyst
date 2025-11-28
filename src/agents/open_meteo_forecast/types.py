from dataclasses import dataclass


@dataclass
class RawOpenMeteoCurrent:
    time: str  # ISO8601 timestamp of current data
    interval: int  # Interval in seconds
    temperature_2m: float  # Current temperature at 2m (°C)
    wind_speed_10m: float  # Current wind speed at 10m (km/h)


@dataclass
class RawOpenMeteoHourly:
    time: list[str]  # List of ISO8601 timestamps
    temperature_2m: list[float]  # Hourly temperature at 2m (°C)
    wind_speed_10m: list[float]  # Hourly wind speed at 10m (km/h)
    precipitation: list[float]  # Hourly precipitation (mm)
    relative_humidity_2m: list[float]  # Hourly relative humidity at 2m (%)


@dataclass
class RawOpenMeteoForecast:
    latitude: float  # Latitude of the forecast location
    longitude: float  # Longitude of the forecast location
    generationtime_ms: float  # Time to generate forecast (ms)
    utc_offset_seconds: int  # UTC offset in seconds
    timezone: str  # Timezone name (e.g., 'GMT')
    timezone_abbreviation: str  # Timezone abbreviation (e.g., 'GMT')
    elevation: float  # Elevation above sea level (m)
    current_units: dict[str, str]  # Units for current weather fields
    current: RawOpenMeteoCurrent  # Current weather data
    hourly_units: dict[str, str]  # Units for hourly weather fields
    hourly: RawOpenMeteoHourly  # Hourly weather data
