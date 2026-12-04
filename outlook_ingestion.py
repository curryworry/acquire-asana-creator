import html
import json
import uuid
from datetime import datetime, timezone
from html.parser import HTMLParser
from typing import Any, Iterable

from google.cloud import bigquery

from api.campaign_intelligence_service import MESSAGES_TABLE, SYNC_STATE_TABLE
from api.dashboard_service import table_fqn


FORWARDING_HEADER_NAMES = {
    "to",
    "cc",
    "delivered-to",
    "envelope-to",
    "x-forwarded-to",
    "x-original-to",
    "resent-to",
}


class _TextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.parts: list[str] = []

    def handle_data(self, data: str) -> None:
        clean = data.strip()
        if clean:
            self.parts.append(clean)


def clean_body(content: str, content_type: str = "text") -> str:
    if not content:
        return ""
    if content_type.strip().lower() != "html" and "<html" not in content.lower():
        return content.strip()
    parser = _TextExtractor()
    parser.feed(content)
    return html.unescape("\n".join(parser.parts)).strip()


def recipient_addresses(message: dict[str, Any], key: str) -> list[str]:
    addresses: list[str] = []
    for recipient in message.get(key, []) or []:
        if not isinstance(recipient, dict):
            continue
        email_address = recipient.get("emailAddress", {})
        if not isinstance(email_address, dict):
            continue
        address = str(email_address.get("address") or "").strip().lower()
        if address and address not in addresses:
            addresses.append(address)
    return addresses


def matching_aliases(message: dict[str, Any], aliases: Iterable[str]) -> list[str]:
    normalized_aliases = {str(alias).strip().lower() for alias in aliases if str(alias).strip()}
    visible_addresses = set(recipient_addresses(message, "toRecipients"))
    visible_addresses.update(recipient_addresses(message, "ccRecipients"))
    header_values: list[str] = []
    for header in message.get("internetMessageHeaders", []) or []:
        if not isinstance(header, dict):
            continue
        name = str(header.get("name") or "").strip().lower()
        if name in FORWARDING_HEADER_NAMES:
            header_values.append(str(header.get("value") or "").lower())
    return sorted(
        alias
        for alias in normalized_aliases
        if alias in visible_addresses or any(alias in value for value in header_values)
    )


def normalize_outlook_message(message: dict[str, Any], aliases: Iterable[str]) -> dict[str, Any] | None:
    matched = matching_aliases(message, aliases)
    if not matched:
        return None
    sender = message.get("sender", {}) if isinstance(message.get("sender"), dict) else {}
    sender_email = sender.get("emailAddress", {}) if isinstance(sender.get("emailAddress"), dict) else {}
    body = message.get("body", {}) if isinstance(message.get("body"), dict) else {}
    now = datetime.now(timezone.utc).isoformat()
    return {
        "message_id": str(message.get("id") or ""),
        "conversation_id": str(message.get("conversationId") or ""),
        "internet_message_id": str(message.get("internetMessageId") or ""),
        "job_number": None,
        "job_match_status": "PENDING",
        "job_match_confidence": None,
        "subject": str(message.get("subject") or ""),
        "sender_name": str(sender_email.get("name") or ""),
        "sender_email": str(sender_email.get("address") or "").lower(),
        "to_addresses": recipient_addresses(message, "toRecipients"),
        "cc_addresses": recipient_addresses(message, "ccRecipients"),
        "matched_aliases": matched,
        "received_at": str(message.get("receivedDateTime") or "") or None,
        "body_preview": str(message.get("bodyPreview") or ""),
        "body_text": clean_body(str(body.get("content") or ""), str(body.get("contentType") or "text")),
        "web_link": str(message.get("webLink") or ""),
        "is_deleted": False,
        "ingested_at": now,
        "updated_at": now,
    }


def message_table_schema() -> list[bigquery.SchemaField]:
    return [
        bigquery.SchemaField("message_id", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("conversation_id", "STRING"),
        bigquery.SchemaField("internet_message_id", "STRING"),
        bigquery.SchemaField("job_number", "STRING"),
        bigquery.SchemaField("job_match_status", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("job_match_confidence", "FLOAT64"),
        bigquery.SchemaField("subject", "STRING"),
        bigquery.SchemaField("sender_name", "STRING"),
        bigquery.SchemaField("sender_email", "STRING"),
        bigquery.SchemaField("to_addresses", "STRING", mode="REPEATED"),
        bigquery.SchemaField("cc_addresses", "STRING", mode="REPEATED"),
        bigquery.SchemaField("matched_aliases", "STRING", mode="REPEATED"),
        bigquery.SchemaField("received_at", "TIMESTAMP"),
        bigquery.SchemaField("body_preview", "STRING"),
        bigquery.SchemaField("body_text", "STRING"),
        bigquery.SchemaField("web_link", "STRING"),
        bigquery.SchemaField("is_deleted", "BOOLEAN"),
        bigquery.SchemaField("ingested_at", "TIMESTAMP", mode="REQUIRED"),
        bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
    ]


def upsert_outlook_messages(
    client: bigquery.Client,
    project_id: str,
    dataset: str,
    records: list[dict[str, Any]],
) -> int:
    if not records:
        return 0
    records = list(
        {
            str(record.get("message_id") or ""): record
            for record in records
            if str(record.get("message_id") or "").strip()
        }.values()
    )
    if not records:
        return 0
    staging_name = f"{MESSAGES_TABLE}_staging_{uuid.uuid4().hex}"
    staging_id = f"{project_id}.{dataset}.{staging_name}"
    staging_fqn = table_fqn(project_id, dataset, staging_name)
    target_fqn = table_fqn(project_id, dataset, MESSAGES_TABLE)
    staging_table = bigquery.Table(staging_id, schema=message_table_schema())
    client.create_table(staging_table)
    try:
        client.load_table_from_json(records, staging_id).result()
        columns = [field.name for field in message_table_schema()]
        updates = ",\n    ".join(
            f"{column} = S.{column}"
            for column in columns
            if column not in {"message_id", "ingested_at"}
        )
        insert_columns = ", ".join(columns)
        insert_values = ", ".join(f"S.{column}" for column in columns)
        client.query(
            f"""
MERGE {target_fqn} T
USING {staging_fqn} S
ON T.message_id = S.message_id
WHEN MATCHED THEN UPDATE SET
    {updates}
WHEN NOT MATCHED THEN INSERT ({insert_columns})
VALUES ({insert_values})
"""
        ).result()
    finally:
        client.delete_table(staging_id, not_found_ok=True)
    return len(records)


def mark_deleted_messages(
    client: bigquery.Client,
    project_id: str,
    dataset: str,
    message_ids: list[str],
) -> int:
    clean_ids = sorted({value.strip() for value in message_ids if value.strip()})
    if not clean_ids:
        return 0
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ArrayQueryParameter("message_ids", "STRING", clean_ids)]
    )
    client.query(
        f"""
UPDATE {table_fqn(project_id, dataset, MESSAGES_TABLE)}
SET is_deleted = TRUE, updated_at = CURRENT_TIMESTAMP()
WHERE message_id IN UNNEST(@message_ids)
""",
        job_config=job_config,
    ).result()
    return len(clean_ids)


def get_delta_link(
    client: bigquery.Client,
    project_id: str,
    dataset: str,
    mailbox: str,
    folder_id: str,
) -> str:
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("mailbox", "STRING", mailbox),
            bigquery.ScalarQueryParameter("folder_id", "STRING", folder_id),
        ]
    )
    rows = list(
        client.query(
            f"""
SELECT delta_link
FROM {table_fqn(project_id, dataset, SYNC_STATE_TABLE)}
WHERE mailbox = @mailbox AND folder_id = @folder_id
ORDER BY updated_at DESC
LIMIT 1
""",
            job_config=job_config,
        ).result()
    )
    return str(rows[0]["delta_link"] or "") if rows else ""


def save_sync_state(
    client: bigquery.Client,
    project_id: str,
    dataset: str,
    mailbox: str,
    folder_id: str,
    delta_link: str,
    status: str,
    error_message: str = "",
) -> None:
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("mailbox", "STRING", mailbox),
            bigquery.ScalarQueryParameter("folder_id", "STRING", folder_id),
            bigquery.ScalarQueryParameter("delta_link", "STRING", delta_link),
            bigquery.ScalarQueryParameter("status", "STRING", status),
            bigquery.ScalarQueryParameter("error_message", "STRING", error_message),
        ]
    )
    client.query(
        f"""
MERGE {table_fqn(project_id, dataset, SYNC_STATE_TABLE)} T
USING (SELECT @mailbox AS mailbox, @folder_id AS folder_id) S
ON T.mailbox = S.mailbox AND T.folder_id = S.folder_id
WHEN MATCHED THEN UPDATE SET
  delta_link = @delta_link,
  last_success_at = IF(@status = 'SUCCESS', CURRENT_TIMESTAMP(), T.last_success_at),
  last_status = @status,
  last_error = @error_message,
  updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
  mailbox, folder_id, delta_link, last_success_at, last_status, last_error, updated_at
) VALUES (
  @mailbox, @folder_id, @delta_link,
  IF(@status = 'SUCCESS', CURRENT_TIMESTAMP(), NULL),
  @status, @error_message, CURRENT_TIMESTAMP()
)
""",
        job_config=job_config,
    ).result()


def aliases_json(aliases: Iterable[str]) -> str:
    return json.dumps(sorted({alias.strip().lower() for alias in aliases if alias.strip()}))
