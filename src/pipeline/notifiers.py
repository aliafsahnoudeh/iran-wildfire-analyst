"""LLM-based report generation and Telegram notification agents."""

import json
import os
from datetime import datetime
from typing import Any, Optional

import httpx
from dotenv import load_dotenv

from .dag import DAGContext
from .logger import get_logger
from .models import Report, TelegramNotification
from .storage import StateStore

load_dotenv()
logger = get_logger()


# ============================================================================
# Agent: Report Writer (LLM)
# ============================================================================


async def report_writer_agent(context: DAGContext) -> dict[str, Any]:
    """
    Generate structured reports using google-genai for high-severity events.
    Falls back to template if LLM fails or API key not set.
    """
    score_result = context.results.get("score_and_decide")
    if not score_result or not score_result.output:
        logger.error("score_and_decide failed - cannot generate reports")
        return {"reports": {}}

    output = score_result.output
    scoring_results: list[dict] = output.get("scoring_results", [])

    # Filter to detections that should alert
    alert_items = [
        result for result in scoring_results if result.get("should_alert", False)
    ]

    if not alert_items:
        logger.info("No detections require reports")
        return {"reports": {}}

    gemini_api_key = os.getenv("GEMINI_API_KEY")
    use_llm = gemini_api_key is not None

    reports = {}

    for result in alert_items:
        detection_id = result["detection_id"]
        # Build evidence payload from scoring result
        evidence_payload = {
            "detection_id": detection_id,
            "latitude": result["latitude"],
            "longitude": result["longitude"],
            "acq_datetime": result["acq_datetime"],
            "severity": result["severity"],
            "confidence": result["confidence"],
            "score": result["score"],
            "reasons": result["reasons"],
        }

        # Add enrichment data from evidence dict if available
        evidence = result.get("evidence", {})

        if "weather" in evidence:
            evidence_payload["weather"] = evidence["weather"]

        if "burnable_ratio" in evidence:
            evidence_payload["fuel"] = {
                "burnable_ratio": evidence["burnable_ratio"],
            }

        if "location" in evidence:
            evidence_payload["location"] = evidence["location"]

        if use_llm:
            try:
                report = await _generate_llm_report(evidence_payload, gemini_api_key)
                reports[detection_id] = report
                continue
            except Exception as e:
                logger.warning(f"LLM report generation failed for {detection_id}: {e}")
                # Fall through to template

        # Template fallback
        report = _generate_template_report(evidence_payload)
        reports[detection_id] = report

    logger.info(f"Generated {len(reports)} reports")
    return {"reports": reports}


async def _generate_llm_report(evidence: dict, api_key: str) -> Report:
    """Generate report using Google Gemini."""
    prompt = f"""You are a wildfire analyst. Generate a structured fire alert report based on the following detection evidence.

Evidence:
{json.dumps(evidence, indent=2)}

Generate a JSON response with this exact schema:
{{
  "title": "short headline (< 80 chars)",
  "summary": "2-3 sentence summary of the situation",
  "key_evidence": ["bullet point 1", "bullet point 2", ...],
  "uncertainties": ["limitation 1", "limitation 2", ...],
  "recommended_actions": ["action 1", "action 2", ...]
}}

Rules:
- Be factual and grounded in the evidence provided
- Do NOT fabricate data not present in the evidence
- Mention specific numeric values (FRP, detection count, weather)
- Keep title concise and actionable
- Include 3-5 key evidence bullets
- Note uncertainties if weather/fuel data is missing
- Recommend verification and monitoring actions

Respond ONLY with valid JSON, no other text."""

    async with httpx.AsyncClient(timeout=30.0) as client:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash-exp:generateContent?key={api_key}"

        payload = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {
                "temperature": 0.3,
                "maxOutputTokens": 1024,
            },
        }

        resp = await client.post(url, json=payload)
        resp.raise_for_status()
        data = resp.json()

        # Extract text from response
        text = data["candidates"][0]["content"]["parts"][0]["text"]

        # Parse JSON (handle markdown code blocks)
        text = text.strip()
        if text.startswith("```json"):
            text = text[7:]
        if text.startswith("```"):
            text = text[3:]
        if text.endswith("```"):
            text = text[:-3]
        text = text.strip()

        report_data = json.loads(text)

        return Report(
            event_id=evidence["detection_id"],
            title=report_data["title"],
            summary=report_data["summary"],
            key_evidence=report_data["key_evidence"],
            uncertainties=report_data.get("uncertainties", []),
            recommended_actions=report_data.get("recommended_actions", []),
            generated_by="llm",
        )


def _generate_template_report(evidence: dict) -> Report:
    """Generate report using a template (no LLM)."""
    severity = evidence.get("severity", "UNKNOWN")
    location = evidence.get("location", {})
    place = (
        location.get("place_name") or location.get("admin_area") or "Unknown location"
    )

    title = f"{severity} wildfire alert: {place}"

    lat = evidence.get("latitude", 0)
    lon = evidence.get("longitude", 0)
    confidence = evidence.get("confidence", 0)

    summary = (
        f"Wildfire detected near {place} at ({lat:.4f}, {lon:.4f}). "
        f"Confidence: {confidence:.0%}."
    )

    key_evidence = evidence.get("reasons", [])

    weather = evidence.get("weather")
    if weather:
        key_evidence.append(
            f"Weather: Wind {weather.get('max_wind_24h', 0):.1f} km/h, "
            f"RH {weather.get('min_rh_24h', 0):.0f}%, "
            f"Precip {weather.get('precip_sum_24h', 0):.1f} mm"
        )

    fuel = evidence.get("fuel")
    if fuel:
        key_evidence.append(f"Burnable vegetation: {fuel.get('burnable_ratio', 0):.0%}")

    uncertainties = []
    if not weather:
        uncertainties.append("Weather data unavailable")
    if not fuel:
        uncertainties.append("Fuel data unavailable")
    if not location.get("place_name"):
        uncertainties.append("Location name could not be resolved")

    recommended_actions = [
        "Verify detection with local authorities",
        "Monitor for spread using satellite imagery",
        "Assess accessibility for ground response",
    ]

    return Report(
        event_id=evidence["detection_id"],
        title=title,
        summary=summary,
        key_evidence=key_evidence,
        uncertainties=uncertainties,
        recommended_actions=recommended_actions,
        generated_by="template",
    )


# ============================================================================
# Agent: Telegram Notifier
# ============================================================================


async def telegram_notifier_agent(context: DAGContext) -> dict[str, Any]:
    """
    Send Telegram notifications for events that should alert.
    Implements throttling and message threading.
    """
    bot_token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    dry_run = context.shared_data.get("dry_run", False)

    if not bot_token or not chat_id:
        if not dry_run:
            raise ValueError("TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID must be set")
        logger.warning("Telegram not configured, skipping (dry-run mode)")
        return {"notifications": []}

    score_result = context.results.get("score_and_decide")
    if not score_result or not score_result.output:
        logger.warning("score_and_decide failed - skipping notifications")
        return {"notifications": []}

    output = score_result.output
    scoring_results: list[dict] = output.get("scoring_results", [])
    evidence_map: dict = output.get("evidence_map", {})

    report_result = context.results.get("report_writer")
    reports = (
        report_result.output.get("reports", {})
        if (report_result and report_result.output)
        else {}
    )

    geocode_data = evidence_map.get("geocode", {})

    # Filter to detections that should alert
    alert_items = [
        result for result in scoring_results if result.get("should_alert", False)
    ]

    if not alert_items:
        logger.info("No detections to notify")
        return {"notifications": []}

    store = StateStore()
    throttle_minutes = context.shared_data.get("telegram_throttle_minutes", 30)

    notifications = []

    async with httpx.AsyncClient(timeout=15.0) as client:
        for result in alert_items:
            detection_id = result["detection_id"]
            # Check if we recently notified this detection
            last_notif = store.get_last_telegram_notification(detection_id, chat_id)
            if last_notif and last_notif.sent_at:
                elapsed = (datetime.utcnow() - last_notif.sent_at).total_seconds() / 60
                if elapsed < throttle_minutes:
                    logger.info(
                        f"Skipping notification for {detection_id} "
                        f"(last notified {elapsed:.1f}m ago)"
                    )
                    continue

            # Build message
            geocode = geocode_data.get(detection_id)
            report = reports.get(detection_id)
            message = _build_telegram_message(
                result,
                geocode,
                report,
            )

            if dry_run:
                logger.info(f"[DRY-RUN] Would send to Telegram:\n{message}")
                notif = TelegramNotification(
                    event_id=detection_id,
                    chat_id=chat_id,
                    sent_at=datetime.utcnow(),
                    status="dry-run",
                )
                notifications.append(notif)
                continue

            # Send message
            try:
                url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
                payload = {
                    "chat_id": chat_id,
                    "text": message,
                    "parse_mode": "HTML",
                    "disable_web_page_preview": os.getenv(
                        "TELEGRAM_DISABLE_WEB_PREVIEW", "1"
                    )
                    == "1",
                }

                # Thread if we have a previous message
                if last_notif and last_notif.message_id:
                    payload["reply_to_message_id"] = last_notif.message_id

                resp = await client.post(url, json=payload)
                resp.raise_for_status()
                result_data = resp.json()

                message_id = result_data["result"]["message_id"]
                logger.info(
                    f"Sent Telegram notification for {detection_id}: msg {message_id}"
                )

                notif = TelegramNotification(
                    event_id=detection_id,
                    chat_id=chat_id,
                    message_id=message_id,
                    sent_at=datetime.utcnow(),
                    status="sent",
                )
                store.record_telegram_notification(notif)
                notifications.append(notif)

            except Exception as e:
                logger.error(
                    f"Failed to send Telegram notification for {detection_id}: {e}"
                )
                notif = TelegramNotification(
                    event_id=detection_id,
                    chat_id=chat_id,
                    sent_at=datetime.utcnow(),
                    status="failed",
                )
                store.record_telegram_notification(notif)

    logger.info(f"Sent {len(notifications)} Telegram notifications")
    return {"notifications": notifications}


def _build_telegram_message(
    result: dict,
    geocode: Optional[Any],
    report: Optional[Report],
) -> str:
    """Build formatted Telegram message with HTML markup."""
    # Headline
    severity = result.get("severity", "UNKNOWN")
    place = "Unknown location"
    if geocode:
        if geocode.place_name:
            place = geocode.place_name
            if geocode.admin_area:
                place += f", {geocode.admin_area}"
        elif geocode.admin_area:
            place = geocode.admin_area

    headline = f"🔥 <b>{severity}</b>: {place}"

    # Coordinates and map link
    lat = result.get("latitude", 0)
    lon = result.get("longitude", 0)
    coords_line = (
        f"📍 {lat:.4f}, {lon:.4f}\n"
        f"<a href='https://www.google.com/maps?q={lat},{lon}'>View on Google Maps</a>"
    )

    # Time
    acq_time = result.get("acq_datetime", "")
    time_line = f"🕐 Detected: {acq_time}"

    # Evidence
    evidence_lines = []
    evidence_dict = result.get("evidence", {})

    # FRP from evidence if available
    frp = evidence_dict.get("frp", 0)
    if frp:
        evidence_lines.append(f"🔥 FRP: {frp:.1f} MW")

    confidence = result.get("confidence", 0)
    evidence_lines.append(f"✓ Confidence: {confidence:.0%}")

    reasons = result.get("reasons", [])
    for reason in reasons[:3]:  # Limit to top 3
        evidence_lines.append(f"• {reason}")

    # Report summary if available
    report_section = ""
    if report:
        report_section = f"\n\n<b>Analysis:</b>\n{report.summary}"

    # Build full message
    message_parts = [
        headline,
        "",
        coords_line,
        time_line,
        "",
        "<b>Evidence:</b>",
        *evidence_lines,
    ]

    if report_section:
        message_parts.append(report_section)

    detection_id = result.get("detection_id", "unknown")
    message_parts.append(f"\n<i>Detection ID: {detection_id}</i>")

    return "\n".join(message_parts)


async def test_telegram_agent(context: DAGContext) -> dict[str, Any]:
    """Send a test message to verify Telegram configuration."""
    bot_token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")

    if not bot_token or not chat_id:
        raise ValueError("TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID must be set")

    message = (
        "✅ <b>Wildfire Detection Bot Active</b>\n\n"
        f"Run ID: {context.run_id}\n"
        f"Time: {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}\n\n"
        "Bot is configured and ready to send alerts."
    )

    async with httpx.AsyncClient(timeout=15.0) as client:
        url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
        payload = {
            "chat_id": chat_id,
            "text": message,
            "parse_mode": "HTML",
        }

        resp = await client.post(url, json=payload)
        resp.raise_for_status()
        result = resp.json()

        logger.info(f"Test message sent: {result['result']['message_id']}")

    return {"test_sent": True}
