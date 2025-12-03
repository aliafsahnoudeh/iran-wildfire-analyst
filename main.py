import datetime as dt
import json
import logging
import os
from dataclasses import asdict
from datetime import datetime

from dotenv import load_dotenv
from google import genai

from src.agents.google_earth_engine import (
    get_gfwed_fwi_timeseries,
    get_modis_ndvi_timeseries,
    get_worldcover_class,
    init_earth_engine,
)
from src.agents.nasa_firms import get_fires_in_iran
from src.agents.open_meteo_forecast import get_open_meteo_forecast
from src.agents.open_weather_map import (
    get_current_air_pollution_data,
    get_historical_air_pollution_data,
    get_openweather_onecall,
    get_reverse_geocoding,
)

load_dotenv()

logger = logging.getLogger(__name__)
FIRE_DEV_MODE = os.getenv("FIRE_DEV_MODE")
if FIRE_DEV_MODE == "1":
    logger.setLevel(logging.DEBUG)
else:
    logger.setLevel(logging.WARNING)

# 1) configure (SDK reads env var GEMINI_API_KEY by default)
api_key = os.getenv("GEMINI_API_KEY")
client = genai.Client(api_key=api_key)


# 2) define function declaration(s) for the model (what the model may call)
function_declarations = [
    {
        "name": "get_open_meteo_forecast",
        "description": "Fetch weather forecast / recent history from Open-Meteo for a given location.",
        "parameters": {
            "type": "object",
            "properties": {
                "latitude": {"type": "string"},
                "longitude": {"type": "string"},
                "hourly": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": [
                            "temperature_2m",
                            "relative_humidity_2m",
                            "precipitation",
                            "wind_speed_10m",
                        ],
                    },
                },
                "current": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": [
                            "temperature_2m",
                            "wind_speed_10m",
                        ],
                    },
                },
                "start": {"type": "string"},
                "end": {"type": "string"},
            },
            "required": ["latitude", "longitude", "hourly", "current"],
        },
    },
    {
        "name": "get_current_air_pollution_data",
        "description": "Fetch air Pollution data for any coordinates on the globe.",
        "parameters": {
            "type": "object",
            "properties": {
                "latitude": {"type": "string"},
                "longitude": {"type": "string"},
            },
            "required": ["latitude", "longitude"],
        },
    },
    {
        "name": "get_historical_air_pollution_data",
        "description": "Fetch historical air Pollution data for any coordinates on the globe.",
        "parameters": {
            "type": "object",
            "properties": {
                "latitude": {"type": "string"},
                "longitude": {"type": "string"},
                "start": {"type": "string"},
                "end": {"type": "string"},
            },
            "required": ["latitude", "longitude", "start", "end"],
        },
    },
    {
        "name": "get_openweather_onecall",
        "description": "You can search weather forecast for 5 days with data every 3 hours by geographic coordinates.",
        "parameters": {
            "type": "object",
            "properties": {
                "latitude": {"type": "string"},
                "longitude": {"type": "string"},
            },
            "required": ["latitude", "longitude"],
        },
    },
    {
        "name": "get_reverse_geocoding",
        "description": "You can get the name of the location (city name or area name) by using geographical coordinates (lat, lon).",
        "parameters": {
            "type": "object",
            "properties": {
                "latitude": {"type": "string"},
                "longitude": {"type": "string"},
            },
            "required": ["latitude", "longitude"],
        },
    },
    {
        "name": "terminate",
        "description": "Terminate the agent's task and provide a final message.",
        "parameters": {
            "type": "object",
            "properties": {
                "message": {"type": "string"},
            },
            "required": ["message"],
        },
    },
]


# Initialize agent parameters
agent_rules = [
    {
        "role": "user",
        "parts": [
            {
                "text": """You are a wildfire analyst agent with access to various tools to detect fires in Iran.
                - Use the provided tools to gather information about wildfires in Iran.
                - NASA FIRMS data will be provided to you to start your analysis. Do not only relay on it.
                - Analyze the data to identify patterns, trends, and potential risks.
                - Provide clear and concise reports on your findings.
                - If you find any fires, report their locations and details.
                - Calling the tool called terminate will end the task. Call it only when you have completed your analysis.

                Goal: Identify and report recent wildfire activity in Iran.

                """
            }
        ],
    },
]


likely_fires = get_fires_in_iran()

logger.info(f"Detected {len(likely_fires)} likely fires in Iran.")

for nasa_firm_data in likely_fires:
    logger.info("****************************************************")
    logger.info(
        f"Latitude: {nasa_firm_data.latitude}, Longitude: {nasa_firm_data.longitude}"
    )

    # Convert acq_date string to datetime object
    acq_datetime = dt.datetime.strptime(nasa_firm_data.acq_date, "%Y-%m-%d").date()

    # Convert dates to Unix timestamps for API calls that require them
    start_date = acq_datetime - dt.timedelta(days=7)
    end_date = acq_datetime
    start_timestamp = int(dt.datetime.combine(start_date, dt.time.min).timestamp())
    end_timestamp = int(dt.datetime.combine(end_date, dt.time.max).timestamp())

    historical_air_pollution_data = get_historical_air_pollution_data(
        nasa_firm_data.latitude,
        nasa_firm_data.longitude,
        start=start_timestamp,
        end=end_timestamp,
    )
    logger.info(f"Historical air pollution data: {historical_air_pollution_data}")

    address = get_reverse_geocoding(
        latitude=nasa_firm_data.latitude, longitude=nasa_firm_data.longitude
    )
    logger.info(f"Address: {address}")

    current_air_pollution_data = get_current_air_pollution_data(
        nasa_firm_data.latitude, nasa_firm_data.longitude
    )
    logger.info(f"Current air pollution data: {current_air_pollution_data}")

    weather_forecast_data = get_openweather_onecall(
        nasa_firm_data.latitude, nasa_firm_data.longitude
    )
    logger.info(f"Weather forecast data: {weather_forecast_data}")

    open_meteo_forecast = get_open_meteo_forecast(
        latitude=str(nasa_firm_data.latitude),
        longitude=str(nasa_firm_data.longitude),
        hourly=[
            "temperature_2m",
            "relative_humidity_2m",
            "precipitation",
            "wind_speed_10m",
        ],
        current=[
            "temperature_2m",
            "wind_speed_10m",
        ],
        start=start_date,
        end=end_date,
    )
    logger.info(f"Open-Meteo forecast data: {open_meteo_forecast.__str__()}")

    init_earth_engine()
    ndvi_timeseries = get_modis_ndvi_timeseries(
        latitude=nasa_firm_data.latitude,
        longitude=nasa_firm_data.longitude,
        start=start_date,
        end=end_date,
    )
    logger.info(f"MODIS NDVI timeseries: {ndvi_timeseries.__str__()}")

    fwi_timeseries = get_gfwed_fwi_timeseries(
        latitude=nasa_firm_data.latitude,
        longitude=nasa_firm_data.longitude,
        start=start_date,
        end=end_date,
    )
    logger.info(f"GFWED FWI timeseries: {fwi_timeseries.__str__()}")

    worldcover_class_2021 = get_worldcover_class(
        latitude=nasa_firm_data.latitude, longitude=nasa_firm_data.longitude
    )
    logger.info(f"Worldcover class 2021: {worldcover_class_2021}")
    logger.info("****************************************************")

    # Save memory to file after exiting the loop
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    place_name = f"lat{nasa_firm_data.latitude}_lon{nasa_firm_data.longitude}".replace(
        ".", "_"
    )

    filename = f"{timestamp}_{place_name}.json"
    filepath = os.path.join("output", filename)

    os.makedirs("output", exist_ok=True)

    serializable_memory = {
        "latitude": nasa_firm_data.latitude,
        "longitude": nasa_firm_data.longitude,
        "acq_date": nasa_firm_data.acq_date,
        "historical_air_pollution_data": historical_air_pollution_data.to_human_readable(),
        "address": {
            "locations": [
                {
                    "name": loc.name,
                    "lat": loc.lat,
                    "lon": loc.lon,
                    "country": loc.country,
                    "state": loc.state,
                    "local_names": loc.local_names,
                }
                for loc in address.locations
            ]
        }
        if hasattr(address, "locations")
        else address,
        "current_air_pollution_data": current_air_pollution_data.to_human_readable(),
        "weather_forecast_data": asdict(weather_forecast_data)
        if hasattr(weather_forecast_data, "__dataclass_fields__")
        else weather_forecast_data,
        "open_meteo_forecast": open_meteo_forecast.__str__(),
        "ndvi_timeseries": ndvi_timeseries.to_dict(orient="records")
        if not ndvi_timeseries.empty
        else [],
        "fwi_timeseries": fwi_timeseries.to_dict(orient="records")
        if not fwi_timeseries.empty
        else [],
        "worldcover_class_2021": worldcover_class_2021,
    }

    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(serializable_memory, f, indent=2, ensure_ascii=False)

    print(f"\nMemory saved to: {filepath}")
    break
