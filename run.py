"""
odk_pipeline/run.py
────────────────────
Entry point for the pipeline.

Usage
─────
  # Run once immediately (useful for cron / task-scheduler):
  python run.py --once

  # Run on a daily schedule (time set in .env → SCHEDULE_TIME = HH:MM):
  python run.py

  # Run on a custom schedule time:
  python run.py --time 03:00

The process writes structured logs to both stdout and logs/pipeline.log.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import schedule
from dotenv import load_dotenv

load_dotenv()

# ─── logging setup ────────────────────────────────────────────────────────────

LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s – %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOG_DIR / "pipeline.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger("odk_pipeline")

# ─── import pipeline after logging is configured ─────────────────────────────

# Ensure the project root is on the path when run from the project root
sys.path.insert(0, str(Path(__file__).parent))
from pipeline import run_pipeline  # noqa: E402


def _safe_run() -> None:
    """Wrap run_pipeline so a single failure does not crash the scheduler."""
    try:
        run_pipeline()
    except Exception:
        logger.exception("Pipeline run failed with an unhandled exception.")


# ─── CLI ──────────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(
        description="ODK → PostgreSQL pipeline",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run the pipeline once and exit (suitable for cron / Task Scheduler).",
    )
    parser.add_argument(
        "--time",
        default=os.getenv("SCHEDULE_TIME", "02:30"),
        metavar="HH:MM",
        help="Daily run time in 24-h format (default: value of SCHEDULE_TIME in .env).",
    )
    args = parser.parse_args()

    if args.once:
        logger.info("Running pipeline once (--once flag).")
        _safe_run()
        return

    logger.info(
        "Scheduler started – pipeline will run daily at %s.  "
        "Press Ctrl+C to stop.",
        args.time,
    )
    schedule.every().day.at(args.time).do(_safe_run)

    # Run immediately on first start so there is no initial gap
    logger.info("Running pipeline immediately on startup.")
    _safe_run()

    while True:
        schedule.run_pending()
        time.sleep(30)


if __name__ == "__main__":
    main()
