#!/usr/bin/env python3
"""Synchronize Supermetrics data, then send the campaign alert digest."""

import os
import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.campaign_not_live_alert import main as run_campaign_alert
from supermetrics_sync import result_json, run_sync


def main() -> int:
    sync_result = run_sync(dry_run=False)
    print("Supermetrics synchronization completed before campaign alert:")
    print(result_json(sync_result))

    # Cloud Scheduler owns the weekday/time gate for this chained production run.
    os.environ["ALERT_FORCE_RUN"] = "true"
    return run_campaign_alert()


if __name__ == "__main__":
    raise SystemExit(main())
