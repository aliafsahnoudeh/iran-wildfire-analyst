from dataclasses import dataclass
from enum import Enum


class DayNight(str, Enum):
    DAY = "D"
    NIGHT = "N"


class Confidence(str, Enum):
    LOW = "l"
    NOMINAL = "n"
    HIGH = "h"
    # Some datasets use percentage strings, so keep str as fallback


@dataclass
class RawFireData:
    latitude: float  # Center latitude of the detected fire pixel
    longitude: float  # Center longitude of the detected fire pixel
    bright_ti4: float  # Brightness temperature (Kelvin) in MODIS/VIIRS band I4/T4
    scan: float  # Scan pixel size (degrees)
    track: float  # Track pixel size (degrees)
    acq_date: str  # Acquisition date (YYYY-MM-DD)
    acq_time: str  # Acquisition time (HHMM, UTC)
    satellite: str  # Satellite name (e.g., "Aqua", "Terra", "N20")
    instrument: str  # Instrument name (e.g., "MODIS", "VIIRS")
    confidence: str  # Detection confidence: 'l' (low), 'n' (nominal), 'h' (high), or percent string
    version: str  # Processing version (e.g., "2.0NRT")
    bright_ti5: float  # Brightness temperature (Kelvin) in MODIS/VIIRS band I5/T5
    frp: float  # Fire Radiative Power (MW)
    daynight: DayNight  # 'D' for day, 'N' for night detection
