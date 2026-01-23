"""Agent nodes for the wildfire detection pipeline."""

import asyncio
import hashlib
import os
from datetime import datetime
from math import atan2, cos, radians, sin, sqrt
from typing import Any

from dotenv import load_dotenv

from .dag import DAGContext
from .logger import get_logger
from .models import (
    EnrichedDetection,
    PollutionData,
    Severity,
    WeatherData,
)

load_dotenv()
logger = get_logger()


# ============================================================================
# Utility functions
# ============================================================================


def haversine_distance(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Calculate distance between two points in kilometers."""
    R = 6371.0  # Earth radius in km
    lat1, lon1, lat2, lon2 = map(radians, [lat1, lon1, lat2, lon2])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = sin(dlat / 2) ** 2 + cos(lat1) * cos(lat2) * sin(dlon / 2) ** 2
    c = 2 * atan2(sqrt(a), sqrt(1 - a))
    return R * c


def generate_detection_id(
    lat: float, lon: float, acq_datetime: datetime, satellite: str
) -> str:
    """Generate stable detection ID."""
    key = f"{lat:.6f}_{lon:.6f}_{acq_datetime.isoformat()}_{satellite}"
    return hashlib.sha256(key.encode()).hexdigest()[:16]


def generate_event_id(
    centroid_lat: float, centroid_lon: float, first_detected: datetime
) -> str:
    """Generate stable event ID."""
    key = f"{centroid_lat:.4f}_{centroid_lon:.4f}_{first_detected.isoformat()}"
    return hashlib.sha256(key.encode()).hexdigest()[:16]


# ============================================================================
# Agent: FIRMS Ingest
# ============================================================================


async def firms_ingest_agent(context: DAGContext) -> dict[str, Any]:
    """
    Poll FIRMS NRT for multiple products and return raw detections.

    Supports:
    - VIIRS NOAA-20 NRT
    - VIIRS S-NPP NRT
    - VIIRS NOAA-21 NRT
    """
    # Get config from context
    since_dt = context.shared_data.get("since")
    until_dt = context.shared_data.get("until")
    products = context.shared_data.get(
        "firms_products",
        ["VIIRS_NOAA20_NRT", "VIIRS_SNPP_NRT", "VIIRS_NOAA21_NRT"],
    )

    # Import domain function
    from ..domains.nasa_firms.core import get_fires

    # Determine date range
    start_date = None
    end_date = None
    if since_dt:
        start_date = since_dt.strftime("%Y-%m-%d")
        if until_dt:
            end_date = until_dt.strftime("%Y-%m-%d")
            logger.info(f"Fetching range: {since_dt.date()} to {until_dt.date()}")
        else:
            logger.info(f"Fetching from {since_dt.date()} to now")

    logger.info(f"Fetching FIRMS data for {len(products)} products")

    all_detections = []

    # Run in thread pool to avoid blocking
    loop = asyncio.get_event_loop()

    # Fetch from all products
    for product in products:
        try:
            fires = await loop.run_in_executor(
                None,
                get_fires,
                None,  # api_key (will use env var)
                start_date,
                end_date,
                0.0,  # frp - no filtering, let pipeline handle it
                0.0,  # bright_ti4 - no filtering
                False,  # in_iran - don't filter here, let pipeline handle it
                None,  # bounding_box - will use default IRAN_BBOX
                product,  # product name
            )

            # Convert RawFireData objects to dict format expected by pipeline
            for fire in fires:
                all_detections.append(
                    {
                        "latitude": fire.latitude,
                        "longitude": fire.longitude,
                        "bright_ti4": fire.bright_ti4,
                        "bright_ti5": fire.bright_ti5,
                        "scan": fire.scan,
                        "track": fire.track,
                        "acq_date": fire.acq_date,
                        "acq_time": fire.acq_time,
                        "satellite": fire.satellite,
                        "instrument": fire.instrument,
                        "confidence": fire.confidence,
                        "version": fire.version,
                        "frp": fire.frp,
                        "daynight": fire.daynight,
                    }
                )
            logger.info(f"Fetched {len(fires)} detections from {product}")
        except Exception as e:
            logger.warning(f"Failed to fetch {product}: {e}")
            continue
    return {"raw_detections": all_detections}


# ============================================================================
# Agent: Filter and Normalize
# ============================================================================


async def filter_and_normalize_agent(context: DAGContext) -> dict[str, Any]:
    """
    Validate and normalize detections, filter to Iran polygon.
    """
    ingest_result = context.results["firms_ingest"].output
    raw_detections = ingest_result["raw_detections"]

    # Lazy import to avoid dependency issues
    try:
        from is_in_iran import is_in_iran
    except ImportError:
        logger.warning("is_in_iran not available, using bbox only")
        is_in_iran = None

    valid_detections = []
    for raw in raw_detections:
        lat = raw["latitude"]
        lon = raw["longitude"]

        # Basic validation
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            continue

        # Filter to Iran
        if is_in_iran and not is_in_iran(lat, lon):
            continue

        # Normalize datetime
        acq_date = raw["acq_date"]
        acq_time = str(raw["acq_time"]).zfill(4)
        acq_datetime = datetime.strptime(
            f"{acq_date} {acq_time}", "%Y-%m-%d %H%M"
        ).replace(tzinfo=None)  # UTC

        detection_id = generate_detection_id(lat, lon, acq_datetime, raw["satellite"])

        detection = EnrichedDetection(
            detection_id=detection_id,
            latitude=lat,
            longitude=lon,
            acq_datetime=acq_datetime,
            frp=raw["frp"],
            confidence=raw["confidence"],
            bright_ti4=raw["bright_ti4"],
            bright_ti5=raw["bright_ti5"],
            satellite=raw["satellite"],
            instrument=raw["instrument"],
            scan=raw["scan"],
            track=raw["track"],
            raw_data=raw,
        )
        valid_detections.append(detection)

    logger.info(f"Normalized {len(valid_detections)} valid detections")
    return {"detections": valid_detections}


# ============================================================================
# Agent: Weather (Open-Meteo)
# ============================================================================


async def weather_agent(context: DAGContext) -> dict[str, Any]:
    """
    Fetch weather data for fuel-positive detections from Open-Meteo.
    Adds weather data directly to each detection.
    """
    fuel_result = context.results.get("fuel")
    if not fuel_result or not fuel_result.output:
        logger.info("Fuel agent failed or unavailable, skipping weather")
        return {"detections": []}

    detections: list[EnrichedDetection] = fuel_result.output.get("detections", [])

    if not detections:
        logger.info("No fuel-positive detections, skipping weather")
        return {"detections": []}

    logger.info(f"Fetching weather for {len(detections)} fuel-positive detections")

    # Import domain function
    from ..domains.open_meteo_forecast import get_open_meteo_forecast

    max_retries = 3
    success_count = 0
    failed_count = 0

    for det in detections:
        for attempt in range(max_retries):
            try:
                # Run in thread pool to avoid blocking
                loop = asyncio.get_event_loop()
                forecast = await loop.run_in_executor(
                    None,
                    get_open_meteo_forecast,
                    det.latitude,
                    det.longitude,
                    (
                        "temperature_2m",
                        "relative_humidity_2m",
                        "precipitation",
                        "wind_speed_10m",
                    ),
                    ("temperature_2m", "wind_speed_10m"),
                    None,
                    None,
                    "UTC",
                    15,
                )

                # Compute derived features from hourly data
                hourly = forecast.hourly
                wind_speeds = hourly.wind_speed_10m
                rh_values = hourly.relative_humidity_2m
                precip_values = hourly.precipitation

                max_wind = max(wind_speeds) if wind_speeds else 0
                min_rh = min(rh_values) if rh_values else 100
                precip_sum = sum(precip_values) if precip_values else 0

                # Spread risk heuristic: high wind + low RH + no precip = high risk
                spread_risk = 0.0
                if max_wind > 20 and min_rh < 30 and precip_sum < 1:
                    spread_risk = 0.8
                elif max_wind > 15 and min_rh < 40:
                    spread_risk = 0.5
                elif max_wind > 10:
                    spread_risk = 0.3

                # Add weather data directly to the detection
                det.weather = WeatherData(
                    current_temp=forecast.current.temperature_2m,
                    current_wind_speed=forecast.current.wind_speed_10m,
                    max_wind_24h=max_wind,
                    min_rh_24h=min_rh,
                    precip_sum_24h=precip_sum,
                    spread_risk=spread_risk,
                )
                success_count += 1
                break  # Success, exit retry loop

            except Exception as e:
                if attempt < max_retries - 1:
                    logger.debug(
                        f"Weather fetch attempt {attempt + 1}/{max_retries} failed for ({det.latitude}, {det.longitude}): {e}, retrying..."
                    )
                    await asyncio.sleep(0.5)
                else:
                    failed_count += 1
                    logger.error(
                        f"Weather fetch failed after {max_retries} attempts for ({det.latitude}, {det.longitude}): {e}"
                    )

    logger.info(
        f"Fetched weather for {success_count}/{len(detections)} detections, {failed_count} failed"
    )
    return {"detections": detections}


# ============================================================================
# Agent: Fuel (Planetary Computer)
# ============================================================================


async def fuel_agent(context: DAGContext) -> dict[str, Any]:
    """
    Check fuel potential for all detections.
    Process in chunks of 10 to respect API concurrency limits.
    Filter to only locations with is_wildfire_fuel_potential == True.
    Adds fuel data to each detection and filters to fuel-positive only.
    """
    filter_result = context.results["filter_and_normalize"].output
    detections: list[EnrichedDetection] = filter_result["detections"]

    if not detections:
        return {"detections": []}

    logger.info(
        f"Checking fuel potential for {len(detections)} detections (chunk size: 10)"
    )

    # Import domain function
    from ..domains.planetary_computer.core import is_wildfire_fuel_potential

    window_size = context.shared_data.get("fuel_window_size", 11)
    min_ratio = context.shared_data.get("fuel_min_ratio", 0.4)
    max_retries = 3

    fuel_positive_detections = []
    chunk_size = 10
    processed = 0
    failed = 0

    for i in range(0, len(detections), chunk_size):
        chunk = detections[i : i + chunk_size]
        logger.info(
            f"Processing fuel chunk {i // chunk_size + 1}/{(len(detections) + chunk_size - 1) // chunk_size}"
        )

        if i >= 1:
            break  # TEMP: process only first chunk for testing

        for det in chunk:
            for attempt in range(max_retries):
                try:
                    logger.debug(
                        f"Checking fuel for detection at ({det.latitude}, {det.longitude}), attempt {attempt + 1}/{max_retries}"
                    )
                    # Run in thread pool to avoid blocking
                    loop = asyncio.get_event_loop()
                    is_fuel, ratio = await loop.run_in_executor(
                        None,
                        is_wildfire_fuel_potential,
                        det.latitude,
                        det.longitude,
                        window_size,
                        min_ratio,
                    )

                    processed += 1
                    logger.debug(
                        f"Location ({det.latitude}, {det.longitude}) is_fuel: {is_fuel}, ratio: {ratio:.2f}"
                    )

                    if is_fuel:  # Only keep fuel-positive detections
                        # Add fuel data directly to the detection
                        det.burnable_ratio = ratio
                        det.is_fuel_possible = True
                        fuel_positive_detections.append(det)
                    break  # Success, exit retry loop

                except Exception as e:
                    if attempt < max_retries - 1:
                        logger.debug(
                            f"Fuel check attempt {attempt + 1}/{max_retries} failed for "
                            f"({det.latitude}, {det.longitude}): {e}, retrying..."
                        )
                        await asyncio.sleep(0.5)  # Brief delay before retry
                    else:
                        failed += 1
                        logger.error(
                            f"Fuel check failed after {max_retries} attempts for "
                            f"detection at ({det.latitude}, {det.longitude}): {e}"
                        )

    logger.info(
        f"Fuel filtering: {len(fuel_positive_detections)} fuel-positive detections (out of {len(detections)}), "
        f"processed: {processed}, failed/timeout: {failed}"
    )
    return {"detections": fuel_positive_detections}


# ============================================================================
# Agent: Geocode (OpenWeatherMap, optional)
# ============================================================================


# ============================================================================
# Agent: Pollution (Open-Meteo AQI)
# ============================================================================


async def pollution_agent(context: DAGContext) -> dict[str, Any]:
    """
    Fetch air quality data for fuel-positive detections from OpenWeatherMap.
    Adds pollution data directly to each detection.
    """
    fuel_result = context.results.get("fuel")
    if not fuel_result or not fuel_result.output:
        logger.info("Fuel agent failed or unavailable, skipping pollution")
        return {"detections": []}

    detections: list[EnrichedDetection] = fuel_result.output.get("detections", [])

    if not detections:
        logger.info("No fuel-positive detections, skipping pollution")
        return {"detections": []}

    logger.info(
        f"Fetching pollution data for {len(detections)} fuel-positive detections"
    )

    # Import domain function
    from ..domains.open_weather_map import get_current_air_pollution_data

    max_retries = 3
    success_count = 0
    failed_count = 0

    for det in detections:
        for attempt in range(max_retries):
            try:
                # Run in thread pool to avoid blocking
                loop = asyncio.get_event_loop()
                air_pollution = await loop.run_in_executor(
                    None,
                    get_current_air_pollution_data,
                    det.latitude,
                    det.longitude,
                    None,
                    15,
                )

                # Extract current air quality components
                if air_pollution.list and len(air_pollution.list) > 0:
                    components = air_pollution.list[0].components
                    # Add pollution data directly to the detection
                    det.pollution = PollutionData(
                        pm10=components.pm10,
                        pm2_5=components.pm2_5,
                        o3=components.o3,
                        no2=components.no2,
                    )
                    success_count += 1
                else:
                    logger.warning(
                        f"No pollution data returned for ({det.latitude}, {det.longitude})"
                    )
                    failed_count += 1
                break  # Success or no data, exit retry loop

            except Exception as e:
                if attempt < max_retries - 1:
                    logger.debug(
                        f"Pollution fetch attempt {attempt + 1}/{max_retries} failed for "
                        f"({det.latitude}, {det.longitude}): {e}, retrying..."
                    )
                    await asyncio.sleep(0.5)
                else:
                    failed_count += 1
                    logger.error(
                        f"Pollution fetch failed after {max_retries} attempts for ({det.latitude}, {det.longitude}): {e}"
                    )

    logger.info(
        f"Fetched pollution data for {success_count}/{len(detections)} detections, {failed_count} failed"
    )
    return {"detections": detections}


# ============================================================================
# Agent: Geocode (OpenWeatherMap)
# ============================================================================


async def geocode_agent(context: DAGContext) -> dict[str, Any]:
    """
    Reverse geocode fuel-positive detections to get place names.
    Adds geocode data directly to each detection.
    """
    fuel_result = context.results.get("fuel")
    if not fuel_result or not fuel_result.output:
        logger.info("Fuel agent failed or unavailable, skipping geocoding")
        return {"detections": []}

    detections: list[EnrichedDetection] = fuel_result.output.get("detections", [])

    api_key = os.getenv("OPEN_WEATHER_MAP_API_KEY")
    if not api_key:
        logger.info("OpenWeatherMap API key not set, skipping geocoding")
        return {"detections": detections}

    if not detections:
        logger.info("No fuel-positive detections, skipping geocoding")
        return {"detections": []}

    logger.info(f"Geocoding {len(detections)} fuel-positive detections")

    # Import domain function
    from ..domains.open_weather_map import get_reverse_geocoding

    max_retries = 3
    success_count = 0
    failed_count = 0

    for det in detections:
        for attempt in range(max_retries):
            try:
                # Run in thread pool to avoid blocking
                loop = asyncio.get_event_loop()
                geocode_response = await loop.run_in_executor(
                    None,
                    get_reverse_geocoding,
                    det.latitude,
                    det.longitude,
                    None,
                    1,
                    10,
                )

                # Extract location data from response
                if geocode_response.locations and len(geocode_response.locations) > 0:
                    loc = geocode_response.locations[0]
                    # Add geocode data directly to the detection
                    det.place_name = loc.name
                    det.admin_area = loc.state or ""
                    det.country = loc.country
                    success_count += 1
                else:
                    logger.warning(
                        f"No geocoding data returned for ({det.latitude}, {det.longitude})"
                    )
                    failed_count += 1
                break  # Success or no data, exit retry loop

            except Exception as e:
                if attempt < max_retries - 1:
                    logger.debug(
                        f"Geocode fetch attempt {attempt + 1}/{max_retries} failed for ({det.latitude}, {det.longitude}): {e}, retrying..."
                    )
                    await asyncio.sleep(0.5)
                else:
                    failed_count += 1
                    logger.error(
                        f"Geocode fetch failed after {max_retries} attempts for ({det.latitude}, {det.longitude}): {e}"
                    )

    logger.info(
        f"Geocoded {success_count}/{len(detections)} detections, {failed_count} failed"
    )
    return {"detections": detections}


# ============================================================================
# Agent: Score and Decide
# ============================================================================


async def score_and_decide_agent(context: DAGContext) -> dict[str, Any]:
    """
    Score fuel-positive detections and decide which to alert on.
    Adds scoring data directly to each detection.
    """
    # Get detections from fuel agent - all enrichment agents modify the same list
    fuel_result = context.results.get("fuel")
    if not fuel_result or not fuel_result.output:
        logger.warning("Fuel agent failed or missing, cannot score detections")
        return {"detections": [], "alerts": []}

    detections: list[EnrichedDetection] = fuel_result.output.get("detections", [])

    if not detections:
        logger.info("No fuel-positive detections to score")
        return {"detections": [], "alerts": []}

    logger.info(f"Scoring {len(detections)} enriched detections")

    alerts = []

    for det in detections:
        # Scoring logic
        score = 0.0
        reasons = []

        # FRP contribution (Fire Radiative Power)
        if det.frp > 100:
            score += 30
            reasons.append(f"High FRP ({det.frp:.1f} MW)")
        elif det.frp > 50:
            score += 20
            reasons.append(f"Moderate FRP ({det.frp:.1f} MW)")
        elif det.frp > 20:
            score += 10
            reasons.append(f"Low FRP ({det.frp:.1f} MW)")

        # Confidence contribution
        if det.confidence in ["h", "high"]:
            score += 15
            reasons.append("High confidence detection")
        elif det.confidence in ["n", "nominal"]:
            score += 10

        # Fuel contribution (already filtered to fuel-positive)
        if det.burnable_ratio is not None:
            burnable_ratio = det.burnable_ratio
            if burnable_ratio > 0.6:
                score += 20
                reasons.append(f"High fuel load ({burnable_ratio:.0%})")
            elif burnable_ratio > 0.4:
                score += 10
                reasons.append(f"Moderate fuel load ({burnable_ratio:.0%})")

        # Weather contribution
        if det.weather:
            spread_risk = det.weather.spread_risk or 0
            if spread_risk > 0.6:
                score += 25
                reasons.append(
                    f"High spread risk (wind: {det.weather.max_wind_24h or 0:.1f} km/h, "
                    f"RH: {det.weather.min_rh_24h or 0:.0f}%)"
                )
            elif spread_risk > 0.3:
                score += 10
                reasons.append("Moderate spread risk")

        # Pollution contribution (optional)
        if det.pollution and det.pollution.pm2_5:
            pm2_5 = det.pollution.pm2_5
            if pm2_5 > 50:  # Elevated PM2.5 could indicate smoke
                score += 5
                reasons.append(f"Elevated PM2.5 ({pm2_5:.1f} µg/m³)")

        # Determine severity
        if score >= 80:
            severity = Severity.CRITICAL
        elif score >= 60:
            severity = Severity.HIGH
        elif score >= 40:
            severity = Severity.MEDIUM
        else:
            severity = Severity.LOW

        # Confidence (normalized 0-1)
        confidence = min(score / 100.0, 1.0)

        # Alert decision - alert on HIGH and CRITICAL
        should_alert = severity in [Severity.HIGH, Severity.CRITICAL]

        # Add scoring data directly to the detection
        det.severity = severity
        det.confidence_score = confidence
        det.should_alert = should_alert
        det.score = score
        det.reasons = reasons

        if should_alert:
            alerts.append(det)

    logger.info(f"Scored {len(detections)} detections, {len(alerts)} should alert")

    return {
        "detections": detections,
        "alerts": alerts,
    }
