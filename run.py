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

  # Point to a different checklists JSON file:
  python run.py --checklists path/to/checklists.json

Checklist configuration
────────────────────────
Shared credentials (ODK server, PostgreSQL, S3) live in .env.
Per-checklist settings (name, ODK URL, metrics file, maps) live in
checklists.json.  Each entry in that file can override any per-checklist
env var while inheriting everything else from .env.

The process writes structured logs to both stdout and logs/pipeline.log.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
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

DEFAULT_CHECKLISTS_FILE = Path(__file__).parent / "checklists.json"


def load_checklists(path: Path) -> list[dict]:
    """
    Load the list of checklist configs from a JSON file.

    Falls back to a single empty-dict entry so the pipeline still runs
    using only .env values when checklists.json is absent (backwards compat).
    """
    if not path.exists():
        logger.warning(
            "checklists.json not found at %s – running with .env values only.", path
        )
        return [{}]
    with path.open(encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, list) or not data:
        raise ValueError(f"{path}: expected a non-empty JSON array of checklist objects.")
    logger.info("Loaded %d checklist(s) from %s", len(data), path)
    return data


def _safe_run_all(checklists: list[dict]) -> None:
    """Run the pipeline for every checklist; a single failure does not stop the rest."""
    for cfg in checklists:
        name = cfg.get("checklist_name", cfg.get("CHECKLIST_NAME", "(from .env)"))
        try:
            logger.info("▶ Starting checklist: %s", name)
            run_pipeline(config=cfg)
        except Exception:
            logger.exception("Pipeline failed for checklist '%s'.", name)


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
    parser.add_argument(
        "--checklists",
        default=str(DEFAULT_CHECKLISTS_FILE),
        metavar="FILE",
        help="Path to checklists.json (default: checklists.json next to run.py).",
    )
    args = parser.parse_args()

    checklists = load_checklists(Path(args.checklists))

    if args.once:
        logger.info("Running pipeline once (--once flag).")
        _safe_run_all(checklists)
        return

    logger.info(
        "Scheduler started – pipeline will run daily at %s.  "
        "Press Ctrl+C to stop.",
        args.time,
    )
    schedule.every().day.at(args.time).do(_safe_run_all, checklists)

    # Run immediately on first start so there is no initial gap
    logger.info("Running pipeline immediately on startup.")
    _safe_run_all(checklists)

    while True:
        schedule.run_pending()
        time.sleep(30)


if __name__ == "__main__":
    main()
