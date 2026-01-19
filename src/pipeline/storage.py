"""SQLite state storage for wildfire detection pipeline."""

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Generator, Optional

from .logger import get_logger
from .models import Detection, Event, EventStatus, TelegramNotification

logger = get_logger()


class StateStore:
    """SQLite-based state storage for deduplication and event tracking."""

    def __init__(self, db_path: str = "data/wildfire_state.db"):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    @contextmanager
    def _get_conn(self) -> Generator[sqlite3.Connection, None, None]:
        """Context manager for database connections."""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_db(self):
        """Initialize database schema."""
        with self._get_conn() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS runs (
                    run_id TEXT PRIMARY KEY,
                    started_at TEXT NOT NULL,
                    completed_at TEXT,
                    status TEXT,
                    error TEXT
                );

                CREATE TABLE IF NOT EXISTS detections (
                    detection_id TEXT PRIMARY KEY,
                    latitude REAL NOT NULL,
                    longitude REAL NOT NULL,
                    acq_datetime TEXT NOT NULL,
                    frp REAL NOT NULL,
                    confidence TEXT NOT NULL,
                    bright_ti4 REAL NOT NULL,
                    bright_ti5 REAL NOT NULL,
                    satellite TEXT NOT NULL,
                    instrument TEXT NOT NULL,
                    scan REAL NOT NULL,
                    track REAL NOT NULL,
                    raw_data TEXT,
                    created_at TEXT NOT NULL,
                    event_id TEXT
                );

                CREATE INDEX IF NOT EXISTS idx_detections_event_id
                ON detections(event_id);
                CREATE INDEX IF NOT EXISTS idx_detections_datetime
                ON detections(acq_datetime);

                CREATE TABLE IF NOT EXISTS events (
                    event_id TEXT PRIMARY KEY,
                    centroid_lat REAL NOT NULL,
                    centroid_lon REAL NOT NULL,
                    first_detected TEXT NOT NULL,
                    last_updated TEXT NOT NULL,
                    detection_count INTEGER NOT NULL,
                    max_frp REAL NOT NULL,
                    avg_confidence TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_events_status
                ON events(status);
                CREATE INDEX IF NOT EXISTS idx_events_last_updated
                ON events(last_updated);

                CREATE TABLE IF NOT EXISTS event_observations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL,
                    observed_at TEXT NOT NULL,
                    detection_count INTEGER NOT NULL,
                    max_frp REAL NOT NULL,
                    status_change TEXT,
                    FOREIGN KEY (event_id) REFERENCES events(event_id)
                );

                CREATE TABLE IF NOT EXISTS telegram_notifications (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL,
                    chat_id TEXT NOT NULL,
                    message_id INTEGER,
                    sent_at TEXT,
                    status TEXT NOT NULL,
                    FOREIGN KEY (event_id) REFERENCES events(event_id)
                );

                CREATE INDEX IF NOT EXISTS idx_telegram_event_chat
                ON telegram_notifications(event_id, chat_id);
            """)
        logger.info(f"Database initialized at {self.db_path}")

    def record_run_start(self, run_id: str):
        """Record the start of a pipeline run."""
        with self._get_conn() as conn:
            conn.execute(
                "INSERT INTO runs (run_id, started_at, status) VALUES (?, ?, ?)",
                (run_id, datetime.utcnow().isoformat(), "running"),
            )

    def record_run_complete(
        self, run_id: str, status: str, error: Optional[str] = None
    ):
        """Record the completion of a pipeline run."""
        with self._get_conn() as conn:
            conn.execute(
                "UPDATE runs SET completed_at = ?, status = ?, error = ? WHERE run_id = ?",
                (datetime.utcnow().isoformat(), status, error, run_id),
            )

    def insert_detection(self, detection: Detection) -> bool:
        """Insert a detection. Returns True if new, False if duplicate."""
        with self._get_conn() as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO detections (
                        detection_id, latitude, longitude, acq_datetime, frp,
                        confidence, bright_ti4, bright_ti5, satellite, instrument,
                        scan, track, raw_data, created_at, event_id
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        detection.detection_id,
                        detection.latitude,
                        detection.longitude,
                        detection.acq_datetime.isoformat(),
                        detection.frp,
                        detection.confidence,
                        detection.bright_ti4,
                        detection.bright_ti5,
                        detection.satellite,
                        detection.instrument,
                        detection.scan,
                        detection.track,
                        json.dumps(detection.raw_data),
                        datetime.utcnow().isoformat(),
                        None,
                    ),
                )
                return True
            except sqlite3.IntegrityError:
                # Already exists
                return False

    def get_detection(self, detection_id: str) -> Optional[Detection]:
        """Retrieve a detection by ID."""
        with self._get_conn() as conn:
            row = conn.execute(
                "SELECT * FROM detections WHERE detection_id = ?", (detection_id,)
            ).fetchone()
            if not row:
                return None
            return Detection(
                detection_id=row["detection_id"],
                latitude=row["latitude"],
                longitude=row["longitude"],
                acq_datetime=datetime.fromisoformat(row["acq_datetime"]),
                frp=row["frp"],
                confidence=row["confidence"],
                bright_ti4=row["bright_ti4"],
                bright_ti5=row["bright_ti5"],
                satellite=row["satellite"],
                instrument=row["instrument"],
                scan=row["scan"],
                track=row["track"],
                raw_data=json.loads(row["raw_data"]) if row["raw_data"] else {},
            )

    def upsert_event(self, event: Event):
        """Insert or update an event."""
        with self._get_conn() as conn:
            conn.execute(
                """
                INSERT INTO events (
                    event_id, centroid_lat, centroid_lon, first_detected,
                    last_updated, detection_count, max_frp, avg_confidence,
                    status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_id) DO UPDATE SET
                    centroid_lat = excluded.centroid_lat,
                    centroid_lon = excluded.centroid_lon,
                    last_updated = excluded.last_updated,
                    detection_count = excluded.detection_count,
                    max_frp = excluded.max_frp,
                    avg_confidence = excluded.avg_confidence,
                    status = excluded.status
                """,
                (
                    event.event_id,
                    event.centroid_lat,
                    event.centroid_lon,
                    event.first_detected.isoformat(),
                    event.last_updated.isoformat(),
                    event.detection_count,
                    event.max_frp,
                    event.avg_confidence,
                    event.status.value,
                    datetime.utcnow().isoformat(),
                ),
            )

            # Update detection -> event mapping
            for detection_id in event.detections:
                conn.execute(
                    "UPDATE detections SET event_id = ? WHERE detection_id = ?",
                    (event.event_id, detection_id),
                )

    def get_event(self, event_id: str) -> Optional[Event]:
        """Retrieve an event by ID."""
        with self._get_conn() as conn:
            row = conn.execute(
                "SELECT * FROM events WHERE event_id = ?", (event_id,)
            ).fetchone()
            if not row:
                return None

            # Get associated detections
            detection_rows = conn.execute(
                "SELECT detection_id FROM detections WHERE event_id = ?", (event_id,)
            ).fetchall()
            detection_ids = [r["detection_id"] for r in detection_rows]

            return Event(
                event_id=row["event_id"],
                centroid_lat=row["centroid_lat"],
                centroid_lon=row["centroid_lon"],
                first_detected=datetime.fromisoformat(row["first_detected"]),
                last_updated=datetime.fromisoformat(row["last_updated"]),
                detection_count=row["detection_count"],
                max_frp=row["max_frp"],
                avg_confidence=row["avg_confidence"],
                status=EventStatus(row["status"]),
                detections=detection_ids,
            )

    def get_active_events(self, max_age_hours: int = 48) -> list[Event]:
        """Get events that are not resolved and within max age."""
        with self._get_conn() as conn:
            from datetime import timedelta

            cutoff = datetime.utcnow() - timedelta(hours=max_age_hours)
            cutoff = cutoff.isoformat()

            rows = conn.execute(
                """
                SELECT * FROM events
                WHERE status != ? AND last_updated >= ?
                ORDER BY last_updated DESC
                """,
                (EventStatus.RESOLVED.value, cutoff),
            ).fetchall()

            events = []
            for row in rows:
                detection_rows = conn.execute(
                    "SELECT detection_id FROM detections WHERE event_id = ?",
                    (row["event_id"],),
                ).fetchall()
                detection_ids = [r["detection_id"] for r in detection_rows]

                events.append(
                    Event(
                        event_id=row["event_id"],
                        centroid_lat=row["centroid_lat"],
                        centroid_lon=row["centroid_lon"],
                        first_detected=datetime.fromisoformat(row["first_detected"]),
                        last_updated=datetime.fromisoformat(row["last_updated"]),
                        detection_count=row["detection_count"],
                        max_frp=row["max_frp"],
                        avg_confidence=row["avg_confidence"],
                        status=EventStatus(row["status"]),
                        detections=detection_ids,
                    )
                )
            return events

    def record_telegram_notification(self, notification: TelegramNotification):
        """Record a Telegram notification."""
        with self._get_conn() as conn:
            conn.execute(
                """
                INSERT INTO telegram_notifications (
                    event_id, chat_id, message_id, sent_at, status
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (
                    notification.event_id,
                    notification.chat_id,
                    notification.message_id,
                    notification.sent_at.isoformat() if notification.sent_at else None,
                    notification.status,
                ),
            )

    def get_last_telegram_notification(
        self, event_id: str, chat_id: str
    ) -> Optional[TelegramNotification]:
        """Get the most recent Telegram notification for an event."""
        with self._get_conn() as conn:
            row = conn.execute(
                """
                SELECT * FROM telegram_notifications
                WHERE event_id = ? AND chat_id = ?
                ORDER BY sent_at DESC LIMIT 1
                """,
                (event_id, chat_id),
            ).fetchone()
            if not row:
                return None
            return TelegramNotification(
                event_id=row["event_id"],
                chat_id=row["chat_id"],
                message_id=row["message_id"],
                sent_at=datetime.fromisoformat(row["sent_at"])
                if row["sent_at"]
                else None,
                status=row["status"],
            )
