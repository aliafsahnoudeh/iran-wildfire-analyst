"""Agent nodes for the wildfire detection pipeline."""

import asyncio
import hashlib
import json
import os
from datetime import datetime
from math import atan2, cos, radians, sin, sqrt
from typing import Any

from dotenv import load_dotenv
from google import genai
from google.genai.types import GenerateContentConfig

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

# Configure Gemini
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
if GEMINI_API_KEY:
    genai_client = genai.Client(api_key=GEMINI_API_KEY)
else:
    genai_client = None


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


async def _analyze_detection_with_llm(detection: EnrichedDetection) -> dict[str, Any]:
    """
    Use Gemini LLM to analyze a wildfire detection and determine its severity.

    Returns:
        dict with keys: score (float), severity (str), reasons (list[str]), should_alert (bool)
    """
    if not GEMINI_API_KEY:
        logger.warning(
            "Gemini API key not configured, falling back to rule-based scoring"
        )
        return _fallback_scoring(detection)

    # Prepare detection data for LLM
    detection_data = {
        "location": {
            "latitude": detection.latitude,
            "longitude": detection.longitude,
            "place_name": detection.place_name or "Unknown",
            "admin_area": detection.admin_area or "Unknown",
            "country": detection.country or "Unknown",
        },
        "detection_info": {
            "satellite": detection.satellite,
            "instrument": detection.instrument,
            "datetime": detection.acq_datetime.isoformat(),
            "confidence": detection.confidence,
        },
        "fire_metrics": {
            "frp": detection.frp,  # Fire Radiative Power in MW
            "bright_ti4": detection.bright_ti4,  # Brightness temperature band 4
            "bright_ti5": detection.bright_ti5,  # Brightness temperature band 5
        },
        "fuel_data": {
            "is_fuel_possible": detection.is_fuel_possible,
            "burnable_ratio": detection.burnable_ratio,
        },
    }

    # Add weather data if available
    if detection.weather:
        detection_data["weather"] = {
            "current_temp_celsius": detection.weather.current_temp,
            "current_wind_speed_kmh": detection.weather.current_wind_speed,
            "max_wind_24h_kmh": detection.weather.max_wind_24h,
            "min_relative_humidity_24h_percent": detection.weather.min_rh_24h,
            "precipitation_sum_24h_mm": detection.weather.precip_sum_24h,
            "spread_risk": detection.weather.spread_risk,
        }

    # Add pollution data if available
    if detection.pollution:
        detection_data["air_quality"] = {
            "pm10": detection.pollution.pm10,
            "pm2_5": detection.pollution.pm2_5,
            "o3": detection.pollution.o3,
            "no2": detection.pollution.no2,
        }

    # Create prompt for Gemini
    prompt = f"""You are an expert wildfire analyst. Analyze this satellite wildfire detection and assess its severity and alerting priority.

Detection Data:
{json.dumps(detection_data, indent=2)}

Context:
- FRP (Fire Radiative Power): Higher values (>50 MW) indicate more intense fires
- Confidence levels: 'h'/'high' = most reliable, 'n'/'nominal' = moderate, 'l'/'low' = least reliable
- Burnable ratio: Percentage of vegetation that can fuel a wildfire (higher = more dangerous)
- Spread risk: 0-1 score based on weather conditions (high wind + low humidity + no rain = high risk)
- PM2.5 and PM10: Particulate matter that increases with smoke

Task:
Evaluate this detection and provide:
1. A severity level: CRITICAL, HIGH, MEDIUM, or LOW
2. A numerical score (0-100) representing the overall threat level
3. Specific reasons for your assessment (3-5 key factors)
4. Whether this detection should trigger an alert (true/false)

Consider:
- Fire intensity (FRP, brightness)
- Detection reliability (confidence, satellite quality)
- Fuel availability (burnable ratio)
- Weather conditions (wind speed, humidity, precipitation)
- Spread potential
- Air quality indicators

Respond ONLY with valid JSON in this exact format:
{{
  "severity": "CRITICAL|HIGH|MEDIUM|LOW",
  "score": 0-100,
  "reasons": ["reason 1", "reason 2", "reason 3"],
  "should_alert": true/false
}}"""

    try:
        if not genai_client:
            logger.warning(
                "Gemini client not initialized, falling back to rule-based scoring"
            )
            return _fallback_scoring(detection)

        # Run in thread pool to avoid blocking
        loop = asyncio.get_event_loop()
        response = await loop.run_in_executor(
            None,
            lambda: genai_client.models.generate_content(
                model="gemini-2.0-flash-exp",
                contents=prompt,
                config=GenerateContentConfig(
                    temperature=0.3,  # Lower temperature for more consistent results
                    max_output_tokens=500,
                ),
            ),
        )

        # Parse response
        response_text = response.text.strip()

        # Try to extract JSON from response (handle markdown code blocks)
        if "```json" in response_text:
            response_text = response_text.split("```json")[1].split("```")[0].strip()
        elif "```" in response_text:
            response_text = response_text.split("```")[1].split("```")[0].strip()

        result = json.loads(response_text)

        logger.debug(f"LLM response: {json.dumps(result, indent=2)}")

        # Validate and normalize the response
        severity = result.get("severity", "MEDIUM").upper()
        if severity not in ["CRITICAL", "HIGH", "MEDIUM", "LOW"]:
            severity = "MEDIUM"

        score = float(result.get("score", 50))
        score = max(0, min(100, score))  # Clamp to 0-100

        reasons = result.get("reasons", [])
        if not isinstance(reasons, list):
            reasons = [str(reasons)]

        should_alert = bool(
            result.get("should_alert", severity in ["CRITICAL", "HIGH"])
        )

        logger.debug(
            f"LLM analysis for detection at ({detection.latitude}, {detection.longitude}): "
            f"severity={severity}, score={score:.1f}, alert={should_alert}"
        )

        return {
            "score": score,
            "severity": severity,
            "reasons": reasons,
            "should_alert": should_alert,
        }

    except Exception as e:
        logger.error(
            f"LLM analysis failed for detection: {e}, falling back to rule-based scoring"
        )
        return _fallback_scoring(detection)


def _fallback_scoring(detection: EnrichedDetection) -> dict[str, Any]:
    """
    Fallback rule-based scoring when LLM is unavailable.
    """
    score = 0.0
    reasons = []

    # FRP contribution
    if detection.frp > 100:
        score += 30
        reasons.append(f"High FRP ({detection.frp:.1f} MW)")
    elif detection.frp > 50:
        score += 20
        reasons.append(f"Moderate FRP ({detection.frp:.1f} MW)")
    elif detection.frp > 20:
        score += 10
        reasons.append(f"Low FRP ({detection.frp:.1f} MW)")

    # Confidence contribution
    if detection.confidence in ["h", "high"]:
        score += 15
        reasons.append("High confidence detection")
    elif detection.confidence in ["n", "nominal"]:
        score += 10

    # Fuel contribution
    if detection.burnable_ratio is not None:
        burnable_ratio = detection.burnable_ratio
        if burnable_ratio > 0.6:
            score += 20
            reasons.append(f"High fuel load ({burnable_ratio:.0%})")
        elif burnable_ratio > 0.4:
            score += 10
            reasons.append(f"Moderate fuel load ({burnable_ratio:.0%})")

    # Weather contribution
    if detection.weather:
        spread_risk = detection.weather.spread_risk or 0
        if spread_risk > 0.6:
            score += 25
            reasons.append(
                f"High spread risk (wind: {detection.weather.max_wind_24h or 0:.1f} km/h, "
                f"RH: {detection.weather.min_rh_24h or 0:.0f}%)"
            )
        elif spread_risk > 0.3:
            score += 10
            reasons.append("Moderate spread risk")

    # Pollution contribution
    if detection.pollution and detection.pollution.pm2_5:
        pm2_5 = detection.pollution.pm2_5
        if pm2_5 > 50:
            score += 5
            reasons.append(f"Elevated PM2.5 ({pm2_5:.1f} µg/m³)")

    # Determine severity
    if score >= 80:
        severity = "CRITICAL"
    elif score >= 60:
        severity = "HIGH"
    elif score >= 40:
        severity = "MEDIUM"
    else:
        severity = "LOW"

    should_alert = severity in ["HIGH", "CRITICAL"]

    return {
        "score": score,
        "severity": severity,
        "reasons": reasons,
        "should_alert": should_alert,
    }


async def score_and_decide_agent(context: DAGContext) -> dict[str, Any]:
    """
    Score fuel-positive detections using Gemini LLM and decide which to alert on.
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

    logger.info(f"Scoring {len(detections)} enriched detections using Gemini LLM")

    alerts = []

    # Process detections with LLM analysis
    for det in detections:
        try:
            # Get LLM analysis
            analysis = await _analyze_detection_with_llm(det)

            # Map severity string to enum
            severity_map = {
                "CRITICAL": Severity.CRITICAL,
                "HIGH": Severity.HIGH,
                "MEDIUM": Severity.MEDIUM,
                "LOW": Severity.LOW,
            }
            severity = severity_map.get(analysis["severity"], Severity.MEDIUM)

            # Add scoring data directly to the detection
            det.severity = severity
            det.confidence_score = min(analysis["score"] / 100.0, 1.0)
            det.should_alert = analysis["should_alert"]
            det.score = analysis["score"]
            det.reasons = analysis["reasons"]

            if det.should_alert:
                alerts.append(det)

        except Exception as e:
            logger.error(
                f"Failed to score detection at ({det.latitude}, {det.longitude}): {e}"
            )
            # Use fallback scoring
            analysis = _fallback_scoring(det)
            severity_map = {
                "CRITICAL": Severity.CRITICAL,
                "HIGH": Severity.HIGH,
                "MEDIUM": Severity.MEDIUM,
                "LOW": Severity.LOW,
            }
            det.severity = severity_map.get(analysis["severity"], Severity.MEDIUM)
            det.confidence_score = min(analysis["score"] / 100.0, 1.0)
            det.should_alert = analysis["should_alert"]
            det.score = analysis["score"]
            det.reasons = analysis["reasons"]

            if det.should_alert:
                alerts.append(det)

    logger.info(f"Scored {len(detections)} detections, {len(alerts)} should alert")

    return {
        "detections": detections,
        "alerts": alerts,
    }
