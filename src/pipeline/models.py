"""Data models for the wildfire detection pipeline."""

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum


class EventStatus(str, Enum):
    """Event lifecycle states."""

    NEW = "NEW"
    UPDATED = "UPDATED"
    ESCALATED = "ESCALATED"
    RESOLVED = "RESOLVED"


class Severity(str, Enum):
    """Severity levels for wildfire events."""

    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


@dataclass
class Event:
    """A clustered wildfire event composed of one or more detections."""

    event_id: str
    centroid_lat: float
    centroid_lon: float
    first_detected: datetime
    last_updated: datetime
    detection_count: int
    max_frp: float
    avg_confidence: str
    status: EventStatus
    detections: list[str] = field(default_factory=list)  # detection_ids


@dataclass
class WeatherData:
    """Weather data from Open-Meteo."""

    current_temp: float
    current_wind_speed: float
    max_wind_24h: float | None = None
    min_rh_24h: float | None = None
    precip_sum_24h: float | None = None
    spread_risk: float | None = None  # heuristic 0-1


@dataclass
class PollutionData:
    """Air pollution data from OpenWeatherMap."""

    pm10: float | None = None
    pm2_5: float | None = None
    o3: float | None = None
    no2: float | None = None


@dataclass
class EnrichedDetection:
    """A fire detection from FIRMS, enriched with fuel, weather, pollution, geocoding, and scoring data.

    This object flows through the pipeline and gets progressively enriched by each agent.
    All enrichment fields are optional and added by respective agents.
    """

    # Base detection fields (from FIRMS)
    detection_id: str
    latitude: float
    longitude: float
    acq_datetime: datetime  # normalized to UTC
    frp: float
    confidence: str
    bright_ti4: float
    bright_ti5: float
    satellite: str
    instrument: str
    scan: float
    track: float
    raw_data: dict = field(default_factory=dict)

    # Fuel data (added by fuel_agent)
    burnable_ratio: float | None = None
    is_fuel_possible: bool | None = None

    # Geocoding data (added by geocode_agent)
    place_name: str | None = None
    admin_area: str | None = None
    country: str | None = None

    # Scoring data (added by score_and_decide_agent)
    severity: Severity | None = None
    score: float | None = None
    confidence_score: float | None = (
        None  # Renamed to avoid conflict with confidence field
    )
    should_alert: bool | None = None
    reasons: list[str] = field(default_factory=list)

    # Nested enrichment data
    weather: WeatherData | None = None
    pollution: PollutionData | None = None


@dataclass
class Report:
    """Generated report (LLM or template)."""

    event_id: str
    title: str
    summary: str
    key_evidence: list[str]
    uncertainties: list[str] = field(default_factory=list)
    recommended_actions: list[str] = field(default_factory=list)
    generated_by: str = "template"  # "llm" or "template"


@dataclass
class TelegramNotification:
    """Record of a Telegram notification."""

    event_id: str
    chat_id: str
    message_id: int | None = None
    sent_at: datetime | None = None
    status: str = "pending"
