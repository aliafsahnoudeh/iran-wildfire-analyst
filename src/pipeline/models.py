"""Data models for the wildfire detection pipeline."""

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Optional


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
class Detection:
    """A single fire detection from FIRMS."""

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

    latitude: float
    longitude: float
    current_temp: float
    current_wind_speed: float
    max_wind_24h: Optional[float] = None
    min_rh_24h: Optional[float] = None
    precip_sum_24h: Optional[float] = None
    spread_risk: Optional[float] = None  # heuristic 0-1


@dataclass
class FuelData:
    """Fuel potential from ESA WorldCover."""

    latitude: float
    longitude: float
    burnable_ratio: float
    is_fuel_possible: bool


@dataclass
class GeocodeData:
    """Reverse geocoding result."""

    latitude: float
    longitude: float
    place_name: Optional[str] = None
    admin_area: Optional[str] = None
    country: Optional[str] = None


@dataclass
class ScoringEvidence:
    """Evidence used in scoring."""

    event: Event
    weather: Optional[WeatherData] = None
    fuel: Optional[FuelData] = None
    geocode: Optional[GeocodeData] = None


@dataclass
class ScoringResult:
    """Result of scoring and decision logic."""

    event_id: str
    severity: Severity
    confidence: float  # 0-1
    should_alert: bool
    reasons: list[str] = field(default_factory=list)
    evidence: dict[str, Any] = field(default_factory=dict)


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
    message_id: Optional[int] = None
    sent_at: Optional[datetime] = None
    status: str = "pending"
