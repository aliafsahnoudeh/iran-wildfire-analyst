"""Generate an interactive HTML map of Iran with wildfire detections."""

from pathlib import Path

import folium

from .logger import get_logger
from .models import EnrichedDetection

logger = get_logger()

# Iran approximate center and bounds
IRAN_CENTER = [32.5, 53.7]
IRAN_ZOOM = 5

SEVERITY_COLORS = {
    "CRITICAL": "red",
    "HIGH": "orange",
    "MEDIUM": "beige",
    "LOW": "green",
}


def build_fire_map(
    detections: list[EnrichedDetection],
    output_path: Path,
    timestamp: str,
) -> Path | None:
    """
    Create an interactive Folium map of Iran with fire detection markers.

    Args:
        detections: Scored/enriched detections to plot.
        output_path: Directory to write the HTML file.
        timestamp: Timestamp string for the filename.

    Returns:
        Path to the generated HTML file, or None if no detections.
    """
    if not detections:
        logger.info("No detections to map")
        return None

    m = folium.Map(location=IRAN_CENTER, zoom_start=IRAN_ZOOM, tiles="OpenStreetMap")

    for det in detections:
        severity_label = det.severity.value if det.severity else "UNKNOWN"
        color = SEVERITY_COLORS.get(severity_label, "gray")

        # Build popup content
        popup_lines = [
            f"<b>Detection:</b> {det.detection_id}",
            f"<b>Lat:</b> {det.latitude:.4f}  <b>Lon:</b> {det.longitude:.4f}",
            f"<b>Time:</b> {det.acq_datetime.isoformat()}",
            f"<b>FRP:</b> {det.frp}",
            f"<b>Confidence:</b> {det.confidence}",
            f"<b>Satellite:</b> {det.satellite}",
            f"<b>Severity:</b> {severity_label}",
        ]
        if det.place_name:
            popup_lines.append(f"<b>Location:</b> {det.place_name}")
        if det.admin_area:
            popup_lines.append(f"<b>Province:</b> {det.admin_area}")
        if det.score is not None:
            popup_lines.append(f"<b>Score:</b> {det.score:.2f}")
        if det.reasons:
            popup_lines.append(f"<b>Reasons:</b> {', '.join(det.reasons)}")

        popup_html = "<br>".join(popup_lines)

        folium.Marker(
            location=[det.latitude, det.longitude],
            popup=folium.Popup(popup_html, max_width=320),
            tooltip=f"{severity_label} – FRP {det.frp}",
            icon=folium.Icon(color=color, icon="fire", prefix="fa"),
        ).add_to(m)

    map_file = output_path / f"fire_map_{timestamp}.html"
    m.save(str(map_file))
    logger.info(f"Wrote fire map with {len(detections)} markers to {map_file}")
    return map_file
