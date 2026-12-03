import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from api.campaign_intelligence_service import ensure_campaign_intelligence_tables
from api.config import get_secret
from api.dashboard_service import bq_context
from outlook_client import MicrosoftGraphError, OutlookInboxClient
from outlook_ingestion import (
    get_delta_link,
    mark_deleted_messages,
    matching_aliases,
    normalize_outlook_message,
    save_sync_state,
    upsert_outlook_messages,
)


DEFAULT_MAILBOX = "ashwin@acquirenz.com"
DEFAULT_ALIASES = "wtp@acquirenz.com,enterprise@acquirenz.com"


def setting(name: str, default: str = "") -> str:
    return get_secret(name, os.getenv(name, default)).strip()


def required_setting(name: str) -> str:
    value = setting(name)
    if not value:
        raise RuntimeError(f"Missing required setting: {name}")
    return value


def is_true(value: str) -> bool:
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}


def initial_received_since(days: int) -> str:
    cutoff = datetime.now(timezone.utc) - timedelta(days=max(1, days))
    return cutoff.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def main() -> int:
    mailbox = setting("OUTLOOK_CAMPAIGN_MAILBOX", DEFAULT_MAILBOX)
    folder = setting("OUTLOOK_CAMPAIGN_FOLDER", "inbox") or "inbox"
    aliases = [
        value.strip().lower()
        for value in setting("OUTLOOK_CAMPAIGN_ALIASES", DEFAULT_ALIASES).split(",")
        if value.strip()
    ]
    backfill_days = int(setting("OUTLOOK_CAMPAIGN_BACKFILL_DAYS", "90") or "90")
    dry_run = is_true(setting("OUTLOOK_CAMPAIGN_DRY_RUN", "true"))
    if not aliases:
        raise RuntimeError("OUTLOOK_CAMPAIGN_ALIASES must contain at least one address.")

    client = OutlookInboxClient(
        tenant_id=required_setting("MS_GRAPH_TENANT_ID"),
        client_id=required_setting("MS_GRAPH_CLIENT_ID"),
        client_secret=setting("MS_GRAPH_CLIENT_SECRET"),
        refresh_token=setting("MS_GRAPH_REFRESH_TOKEN"),
    )
    bq_client = None
    project_id = ""
    dataset = ""
    delta_link = ""
    if not dry_run:
        bq_client, project_id, dataset = bq_context()
        ensure_campaign_intelligence_tables(bq_client, project_id, dataset)
        delta_link = get_delta_link(bq_client, project_id, dataset, mailbox, folder)
    received_since = "" if delta_link else initial_received_since(backfill_days)

    scanned = 0
    matched = 0
    deleted_ids: list[str] = []
    records: list[dict] = []
    final_delta_link = ""
    page_count = 0

    try:
        for page in client.message_delta_pages(
            mailbox=mailbox,
            folder=folder,
            delta_link=delta_link,
            received_since=received_since,
        ):
            page_count += 1
            for message in page.get("value", []) or []:
                if not isinstance(message, dict):
                    continue
                scanned += 1
                if message.get("@removed"):
                    message_id = str(message.get("id") or "").strip()
                    if message_id:
                        deleted_ids.append(message_id)
                    continue
                if not matching_aliases(message, aliases):
                    continue
                message_id = str(message.get("id") or "").strip()
                if not message_id:
                    continue
                full_message = client.get_message(mailbox, message_id)
                full_message["internetMessageHeaders"] = message.get("internetMessageHeaders", [])
                normalized = normalize_outlook_message(full_message, aliases)
                if normalized:
                    records.append(normalized)
                    matched += 1
            final_delta_link = str(page.get("@odata.deltaLink") or final_delta_link)

        if not final_delta_link:
            raise RuntimeError("Outlook sync completed without a final delta link.")

        written = 0
        deletions = 0
        if not dry_run:
            if bq_client is None:
                raise RuntimeError("BigQuery client was not initialized for a live sync.")
            written = upsert_outlook_messages(bq_client, project_id, dataset, records)
            deletions = mark_deleted_messages(bq_client, project_id, dataset, deleted_ids)
            save_sync_state(
                bq_client,
                project_id,
                dataset,
                mailbox,
                folder,
                final_delta_link,
                "SUCCESS",
            )

        print("Outlook Campaign Intelligence Sync")
        print(f"Mailbox: {mailbox}")
        print(f"Folder: {folder}")
        print(f"Aliases: {', '.join(aliases)}")
        print(f"Mode: {'DRY RUN' if dry_run else 'LIVE'}")
        print(f"Delta mode: {'incremental' if delta_link else f'initial {backfill_days}-day backfill'}")
        print(f"Pages read: {page_count}")
        print(f"Messages scanned: {scanned}")
        print(f"Messages matching aliases: {matched}")
        print(f"Messages written: {written}")
        print(f"Previously stored messages marked deleted: {deletions}")
        print("AI extraction: not run")
        print("Outlook changes: none")
        return 0
    except Exception as exc:
        if not dry_run:
            try:
                if bq_client is None:
                    raise RuntimeError("BigQuery client was not initialized for a live sync.")
                save_sync_state(
                    bq_client,
                    project_id,
                    dataset,
                    mailbox,
                    folder,
                    delta_link,
                    "FAILED",
                    str(exc)[:2000],
                )
            except Exception:
                pass
        raise


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (RuntimeError, ValueError, MicrosoftGraphError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
