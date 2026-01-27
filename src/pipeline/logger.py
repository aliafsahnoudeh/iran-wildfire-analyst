"""Centralized singleton logger for the wildfire detection system."""

import threading
import traceback
from datetime import datetime
from pathlib import Path
from typing import Literal

LogLevels = Literal["DEBUG", "INFO", "WARNING", "ERROR"]

# get the environment variable for log level called LOG_LEVEL
import os

from dotenv import load_dotenv

load_dotenv()
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()


class WildfireLogger:
    """Singleton logger that writes timestamped logs to a text file."""

    _instance = None
    _lock = threading.Lock()

    def __new__(cls):
        """Ensure only one instance exists (singleton pattern)."""
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        """Initialize the logger (only once)."""
        if self._initialized:
            return

        # Create logs directory if it doesn't exist
        self.logs_dir = Path("logs")
        self.logs_dir.mkdir(exist_ok=True)

        # Create log file with timestamp in name
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.log_file = self.logs_dir / f"wildfire_{timestamp}.txt"

        # Thread lock for file writing
        self.file_lock = threading.Lock()

        # Write initial log entry
        self._write_to_file("INFO", "Logger initialized")
        self._initialized = True

    def _write_to_file(self, level: LogLevels, message: str) -> None:
        """Write a log entry to the file.

        Format: YYYY-MM-DD HH:MM:SS [LEVEL] message
        """
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        log_entry = f"{timestamp} [{level}] {message}\n"

        with self.file_lock:
            with open(self.log_file, "a", encoding="utf-8") as f:
                f.write(log_entry)

    def debug(self, message: str) -> None:
        """Log a debug message."""
        if LOG_LEVEL in ["DEBUG"]:
            self._write_to_file("DEBUG", message)

    def info(self, message: str) -> None:
        """Log an info message."""
        if LOG_LEVEL in ["DEBUG", "INFO"]:
            self._write_to_file("INFO", message)

    def warning(self, message: str) -> None:
        """Log a warning message."""
        if LOG_LEVEL in ["DEBUG", "INFO", "WARNING"]:
            self._write_to_file("WARNING", message)

    def error(self, message: str, exc_info: bool = False) -> None:
        """Log an error message.

        Args:
            message: The error message to log
            exc_info: If True, include traceback information
        """
        if exc_info:
            tb = traceback.format_exc()
            full_message = f"{message}\n{tb}"
        else:
            full_message = message
        self._write_to_file("ERROR", full_message)


# Global singleton instance
_logger_instance = None
_logger_lock = threading.Lock()


def get_logger() -> WildfireLogger:
    """Get the singleton logger instance.

    Returns:
        WildfireLogger: The singleton logger instance.
    """
    global _logger_instance
    if _logger_instance is None:
        with _logger_lock:
            if _logger_instance is None:
                _logger_instance = WildfireLogger()
    return _logger_instance
