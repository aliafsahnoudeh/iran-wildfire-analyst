#!/usr/bin/env python3
"""CLI for the wildfire detection pipeline."""

import argparse
import asyncio
import sys
from datetime import datetime

from dotenv import load_dotenv

from .dag import DAGContext
from .logger import get_logger
from .notifiers import test_telegram_agent
from .pipeline import run_wildfire_pipeline

load_dotenv()
logger = get_logger()


def parse_args():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Iran Wildfire Detection System - Low-latency detection with Telegram alerts",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Single run
  python -m src.pipeline.cli --once

  # Continuous monitoring (every 15 minutes)
  python -m src.pipeline.cli --loop-seconds 900

  # Backfill from specific date
  python -m src.pipeline.cli --once --since 2025-12-30T00:00:00

  # Custom bounding box
  python -m src.pipeline.cli --once --bbox 44,25,63,40

  # Dry run (no Telegram messages)
  python -m src.pipeline.cli --once --dry-run

  # Test Telegram configuration
  python -m src.pipeline.cli --test-telegram
        """,
    )

    mode_group = parser.add_mutually_exclusive_group(required=True)
    mode_group.add_argument(
        "--once",
        action="store_true",
        help="Run pipeline once and exit",
    )
    mode_group.add_argument(
        "--loop-seconds",
        type=int,
        metavar="N",
        help="Run continuously, polling every N seconds",
    )
    mode_group.add_argument(
        "--test-telegram",
        action="store_true",
        help="Send test message to Telegram and exit",
    )

    parser.add_argument(
        "--since",
        type=str,
        metavar="ISO8601",
        help="Backfill from this datetime (ISO 8601 format, e.g., 2025-12-30T00:00:00)",
    )
    parser.add_argument(
        "--until",
        type=str,
        metavar="ISO8601",
        help="Query until this datetime (ISO 8601 format, e.g., 2025-12-31T23:59:59). Requires --since.",
    )
    parser.add_argument(
        "--bbox",
        type=str,
        metavar="BBOX",
        help="Override bounding box (format: lon_min,lat_min,lon_max,lat_max)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Compute results but do NOT send Telegram messages",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default="output",
        help="Directory for JSON artifacts (default: output)",
    )
    parser.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="Enable debug logging",
    )

    return parser.parse_args()


async def main():
    """Main entry point."""
    args = parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    # Test Telegram mode
    if args.test_telegram:
        logger.info("Testing Telegram configuration...")
        try:
            context = DAGContext(run_id="test")
            await test_telegram_agent(context)
            logger.info("✅ Telegram test successful")
            return 0
        except Exception as e:
            logger.error(f"❌ Telegram test failed: {e}")
            return 1

    # Parse optional arguments
    since = None
    if args.since:
        try:
            since = datetime.fromisoformat(args.since)
        except ValueError:
            logger.error(f"Invalid --since format: {args.since}")
            return 1

    until = None
    if args.until:
        if not args.since:
            logger.error("--until requires --since to be specified")
            return 1
        try:
            until = datetime.fromisoformat(args.until)
            if until <= since:
                logger.error("--until must be after --since")
                return 1
        except ValueError:
            logger.error(f"Invalid --until format: {args.until}")
            return 1

    bbox = args.bbox

    # Single run mode
    if args.once:
        logger.info("Running pipeline once...")
        try:
            summary = await run_wildfire_pipeline(
                bbox=bbox,
                since=since,
                until=until,
                dry_run=args.dry_run,
                output_dir=args.output_dir,
            )
            _print_summary(summary)
            return 0
        except Exception as e:
            logger.error(f"Pipeline failed: {e}", exc_info=True)
            return 1

    # Loop mode
    if args.loop_seconds:
        logger.info(f"Starting continuous monitoring (interval: {args.loop_seconds}s)")
        loop_count = 0
        while True:
            loop_count += 1
            logger.info(f"=== Loop iteration {loop_count} ===")
            try:
                summary = await run_wildfire_pipeline(
                    bbox=bbox,
                    since=since,
                    until=until,
                    dry_run=args.dry_run,
                    output_dir=args.output_dir,
                )
                _print_summary(summary)
            except Exception as e:
                logger.error(f"Pipeline iteration failed: {e}", exc_info=True)

            logger.info(f"Sleeping for {args.loop_seconds}s...")
            await asyncio.sleep(args.loop_seconds)


def _print_summary(summary: dict):
    """Print concise summary to stdout."""
    print("\n" + "=" * 60)
    print("PIPELINE SUMMARY")
    print("=" * 60)
    print(f"Detections fetched:  {summary.get('detections_count', 0)}")
    print(f"New detections:      {summary.get('new_detections', 0)}")
    print(f"Events processed:    {summary.get('events_count', 0)}")
    print(f"Alerts generated:    {summary.get('alerts_count', 0)}")
    print(f"Notifications sent:  {summary.get('notifications_sent', 0)}")
    print(
        f"Nodes succeeded:     {summary.get('nodes_succeeded', 0)}/{summary.get('nodes_executed', 0)}"
    )
    if summary.get("nodes_failed", 0) > 0:
        print(f"⚠️  Nodes failed:      {summary['nodes_failed']}")
    print("=" * 60 + "\n")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
