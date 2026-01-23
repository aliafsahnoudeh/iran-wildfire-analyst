"""Main pipeline orchestration."""

import json
from datetime import datetime
from pathlib import Path
from typing import Optional

from .agents import (
    filter_and_normalize_agent,
    firms_ingest_agent,
    fuel_agent,
    geocode_agent,
    pollution_agent,
    score_and_decide_agent,
    weather_agent,
)
from .dag import DAGExecutor, DAGNode
from .logger import get_logger
from .notifiers import report_writer_agent, telegram_notifier_agent
from .storage import StateStore

logger = get_logger()


async def run_wildfire_pipeline(
    bbox: Optional[str] = None,
    since: Optional[datetime] = None,
    until: Optional[datetime] = None,
    dry_run: bool = False,
    output_dir: str = "output",
) -> dict:
    """
    Execute the complete wildfire detection pipeline.

    Args:
        bbox: Custom bounding box (lon_min,lat_min,lon_max,lat_max)
        since: Backfill from this datetime
        until: Query until this datetime (requires since)
        dry_run: If True, skip Telegram sending
        output_dir: Directory for JSON artifacts

    Returns:
        Pipeline execution summary
    """
    # Create output directory
    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)

    # Define DAG
    nodes = [
        DAGNode(
            node_id="firms_ingest",
            func=firms_ingest_agent,
            dependencies=[],
            timeout_seconds=60.0,
            max_retries=2,
        ),
        DAGNode(
            node_id="filter_and_normalize",
            func=filter_and_normalize_agent,
            dependencies=["firms_ingest"],
            timeout_seconds=30.0,
            max_retries=1,
        ),
        # Fuel check on all locations (chunked)
        DAGNode(
            node_id="fuel",
            func=fuel_agent,
            dependencies=["filter_and_normalize"],
            timeout_seconds=120.0,
            max_retries=2,
        ),
        # Enrichment on fuel-positive locations (run in parallel)
        DAGNode(
            node_id="weather",
            func=weather_agent,
            dependencies=["fuel"],
            timeout_seconds=60.0,
            max_retries=2,
            required=False,
        ),
        DAGNode(
            node_id="pollution",
            func=pollution_agent,
            dependencies=["fuel"],
            timeout_seconds=60.0,
            max_retries=2,
            required=False,
        ),
        DAGNode(
            node_id="geocode",
            func=geocode_agent,
            dependencies=["fuel"],
            timeout_seconds=60.0,
            max_retries=2,
            required=False,
        ),
        # Scoring (requires fuel, optionally uses enrichment)
        DAGNode(
            node_id="score_and_decide",
            func=score_and_decide_agent,
            dependencies=["fuel", "weather", "pollution", "geocode"],
            timeout_seconds=30.0,
            max_retries=1,
        ),
        # Reporting and notification
        DAGNode(
            node_id="report_writer",
            func=report_writer_agent,
            dependencies=["score_and_decide"],
            timeout_seconds=60.0,
            max_retries=1,
        ),
        DAGNode(
            node_id="telegram_notifier",
            func=telegram_notifier_agent,
            dependencies=["score_and_decide", "report_writer"],
            timeout_seconds=60.0,
            max_retries=2,
        ),
    ]

    executor = DAGExecutor(
        nodes,
        initial_shared_data={
            "bbox": bbox,
            "since": since,
            "until": until,
            "dry_run": dry_run,
        },
    )

    # Initialize state store and record run
    store = StateStore()
    store.record_run_start(executor.run_id)

    try:
        logger.info(f"Starting pipeline run {executor.run_id}")

        # Execute DAG
        context = await executor.execute()

        # Write artifacts
        await _write_artifacts(context, output_path, executor.run_id)

        # Record success
        store.record_run_complete(executor.run_id, "success")

        # Build summary
        summary = _build_summary(context)
        logger.info(f"Pipeline completed: {summary}")

        return summary

    except Exception as e:
        logger.error(f"Pipeline failed: {e}", exc_info=True)
        store.record_run_complete(executor.run_id, "failed", str(e))
        raise


async def _write_artifacts(context, output_path: Path, run_id: str):
    """Write JSON artifacts to disk for audit."""
    timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")

    # All detections (after filtering and normalization)
    if "filter_and_normalize" in context.results:
        result = context.results["filter_and_normalize"]
        if result.output:
            detections = result.output.get("detections", [])
            if detections:
                detections_file = output_path / f"detections_{timestamp}.json"
                detections_data = [
                    {
                        "detection_id": d.detection_id,
                        "latitude": d.latitude,
                        "longitude": d.longitude,
                        "acq_datetime": d.acq_datetime.isoformat(),
                        "frp": d.frp,
                        "confidence": d.confidence,
                        "satellite": d.satellite,
                    }
                    for d in detections
                ]
                detections_file.write_text(json.dumps(detections_data, indent=2))
                logger.info(f"Wrote {len(detections)} detections to {detections_file}")

    # Fuel-positive detections
    if "fuel" in context.results:
        fuel_result = context.results["fuel"]
        if fuel_result.output:
            fuel_detections = fuel_result.output.get("detections", [])
            if fuel_detections:
                fuel_file = output_path / f"fuel_detections_{timestamp}.json"
                fuel_data = [
                    {
                        "detection_id": d.detection_id,
                        "latitude": d.latitude,
                        "longitude": d.longitude,
                        "acq_datetime": d.acq_datetime.isoformat(),
                        "frp": d.frp,
                        "confidence": d.confidence,
                        "burnable_ratio": d.burnable_ratio,
                    }
                    for d in fuel_detections
                ]
                fuel_file.write_text(json.dumps(fuel_data, indent=2))
                logger.info(
                    f"Wrote {len(fuel_detections)} fuel-positive detections to {fuel_file}"
                )

    # Scored detections (fully enriched)
    if "score_and_decide" in context.results:
        score_result = context.results["score_and_decide"]
        if score_result.output:
            scored_detections = score_result.output.get("detections", [])
            if scored_detections:
                scores_file = output_path / f"enriched_detections_{timestamp}.json"
                scores_data = [
                    {
                        "detection_id": d.detection_id,
                        "latitude": d.latitude,
                        "longitude": d.longitude,
                        "acq_datetime": d.acq_datetime.isoformat(),
                        "frp": d.frp,
                        "confidence": d.confidence,
                        "satellite": d.satellite,
                        # Fuel data
                        "burnable_ratio": d.burnable_ratio,
                        "is_fuel_possible": d.is_fuel_possible,
                        # Geocoding data
                        "place_name": d.place_name,
                        "admin_area": d.admin_area,
                        "country": d.country,
                        # Weather data
                        "weather": {
                            "current_temp": d.weather.current_temp,
                            "current_wind_speed": d.weather.current_wind_speed,
                            "max_wind_24h": d.weather.max_wind_24h,
                            "min_rh_24h": d.weather.min_rh_24h,
                            "precip_sum_24h": d.weather.precip_sum_24h,
                            "spread_risk": d.weather.spread_risk,
                        }
                        if d.weather
                        else None,
                        # Pollution data
                        "pollution": {
                            "pm10": d.pollution.pm10,
                            "pm2_5": d.pollution.pm2_5,
                            "o3": d.pollution.o3,
                            "no2": d.pollution.no2,
                        }
                        if d.pollution
                        else None,
                        # Scoring data
                        "severity": d.severity.value if d.severity else None,
                        "confidence_score": d.confidence_score,
                        "should_alert": d.should_alert,
                        "score": d.score,
                        "reasons": d.reasons,
                    }
                    for d in scored_detections
                ]
                scores_file.write_text(json.dumps(scores_data, indent=2))
                logger.info(
                    f"Wrote {len(scored_detections)} enriched detections to {scores_file}"
                )

            # Write alerts separately
            alerts = score_result.output.get("alerts", [])
            if alerts:
                alerts_file = output_path / f"alerts_{timestamp}.json"
                alerts_data = [
                    {
                        "detection_id": d.detection_id,
                        "latitude": d.latitude,
                        "longitude": d.longitude,
                        "acq_datetime": d.acq_datetime.isoformat(),
                        "severity": d.severity.value if d.severity else None,
                        "confidence_score": d.confidence_score,
                        "score": d.score,
                        "reasons": d.reasons,
                        "place_name": d.place_name,
                    }
                    for d in alerts
                ]
                alerts_file.write_text(json.dumps(alerts_data, indent=2))
                logger.info(f"Wrote {len(alerts)} alerts to {alerts_file}")
        else:
            logger.warning("score_and_decide node failed, skipping scores output")

    # Run summary
    summary_file = output_path / f"run_{run_id}_{timestamp}.json"
    summary = _build_summary(context)
    summary["run_id"] = run_id
    summary["timestamp"] = timestamp
    summary_file.write_text(json.dumps(summary, indent=2))


def _build_summary(context) -> dict:
    """Build execution summary."""
    summary = {
        "nodes_executed": len(context.results),
        "nodes_succeeded": sum(
            1 for r in context.results.values() if r.status.value == "SUCCESS"
        ),
        "nodes_failed": sum(
            1 for r in context.results.values() if r.status.value == "FAILED"
        ),
    }

    if "filter_and_normalize" in context.results:
        result = context.results["filter_and_normalize"]
        if result.output:
            detections = result.output.get("detections", [])
            summary["detections_count"] = len(detections)

    if "fuel" in context.results:
        result = context.results["fuel"]
        if result.output:
            fuel_detections = result.output.get("detections", [])
            summary["fuel_positive_count"] = len(fuel_detections)

    if "score_and_decide" in context.results:
        result = context.results["score_and_decide"]
        if result.output:
            alerts = result.output.get("alerts", [])
            summary["alerts_count"] = len(alerts)

    if "telegram_notifier" in context.results:
        result = context.results["telegram_notifier"]
        if result.output:
            notifs = result.output.get("notifications", [])
            summary["notifications_sent"] = len(notifs)

    return summary
