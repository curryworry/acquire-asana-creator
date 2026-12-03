import uuid
from typing import Any

from google.cloud import bigquery

from api.dashboard_service import bq_context, records_from_rows, table_fqn


CLAIMS_TABLE = "campaign_intelligence_claims"
HISTORY_TABLE = "campaign_intelligence_history"
MESSAGES_TABLE = "campaign_intelligence_messages"
SYNC_STATE_TABLE = "campaign_intelligence_sync_state"
ALLOWED_REVIEW_ACTIONS = {"verify", "reject", "correct", "supersede"}


def ensure_campaign_intelligence_tables(
    client: bigquery.Client,
    project_id: str,
    dataset: str,
) -> None:
    client.query(
        f"""
CREATE TABLE IF NOT EXISTS {table_fqn(project_id, dataset, MESSAGES_TABLE)} (
  message_id STRING NOT NULL,
  conversation_id STRING,
  internet_message_id STRING,
  job_number STRING,
  job_match_status STRING NOT NULL,
  job_match_confidence FLOAT64,
  subject STRING,
  sender_name STRING,
  sender_email STRING,
  to_addresses ARRAY<STRING>,
  cc_addresses ARRAY<STRING>,
  matched_aliases ARRAY<STRING>,
  received_at TIMESTAMP,
  body_preview STRING,
  body_text STRING,
  web_link STRING,
  is_deleted BOOL,
  ingested_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(received_at)
CLUSTER BY job_number, conversation_id
"""
    ).result()
    for column_sql in [
        "to_addresses ARRAY<STRING>",
        "cc_addresses ARRAY<STRING>",
        "matched_aliases ARRAY<STRING>",
        "body_text STRING",
        "is_deleted BOOL",
    ]:
        client.query(
            f"ALTER TABLE {table_fqn(project_id, dataset, MESSAGES_TABLE)} ADD COLUMN IF NOT EXISTS {column_sql}"
        ).result()
    client.query(
        f"""
CREATE TABLE IF NOT EXISTS {table_fqn(project_id, dataset, CLAIMS_TABLE)} (
  claim_id STRING NOT NULL,
  job_number STRING NOT NULL,
  category STRING NOT NULL,
  summary STRING NOT NULL,
  detail STRING,
  status STRING NOT NULL,
  confidence FLOAT64,
  field_name STRING,
  current_value STRING,
  proposed_value STRING,
  source_message_id STRING,
  source_conversation_id STRING,
  source_subject STRING,
  source_sender_name STRING,
  source_sender_email STRING,
  source_received_at TIMESTAMP,
  source_web_link STRING,
  created_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL,
  reviewed_by STRING,
  reviewed_at TIMESTAMP
)
PARTITION BY DATE(created_at)
CLUSTER BY job_number, status, category
"""
    ).result()
    client.query(
        f"""
CREATE TABLE IF NOT EXISTS {table_fqn(project_id, dataset, SYNC_STATE_TABLE)} (
  mailbox STRING NOT NULL,
  folder_id STRING NOT NULL,
  delta_link STRING,
  last_success_at TIMESTAMP,
  last_status STRING,
  last_error STRING,
  updated_at TIMESTAMP NOT NULL
)
CLUSTER BY mailbox, folder_id
"""
    ).result()
    client.query(
        f"""
CREATE TABLE IF NOT EXISTS {table_fqn(project_id, dataset, HISTORY_TABLE)} (
  event_id STRING NOT NULL,
  claim_id STRING NOT NULL,
  job_number STRING NOT NULL,
  action STRING NOT NULL,
  previous_status STRING,
  new_status STRING,
  previous_summary STRING,
  new_summary STRING,
  note STRING,
  actor STRING NOT NULL,
  event_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(event_at)
CLUSTER BY job_number, claim_id
"""
    ).result()


def _clean_job_number(job_number: str) -> str:
    clean = str(job_number or "").strip()
    if not clean:
        raise ValueError("Job number is required.")
    if len(clean) > 100:
        raise ValueError("Job number is too long.")
    return clean


def campaign_intelligence_for_job(job_number: str) -> dict[str, Any]:
    clean_job_number = _clean_job_number(job_number)
    client, project_id, dataset = bq_context()
    job_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("job_number", "STRING", clean_job_number)]
    )
    claims = list(
        client.query(
            f"""
SELECT *
FROM {table_fqn(project_id, dataset, CLAIMS_TABLE)}
WHERE job_number = @job_number
ORDER BY
  CASE status
    WHEN 'NEEDS_VERIFICATION' THEN 0
    WHEN 'VERIFIED' THEN 1
    WHEN 'SUPERSEDED' THEN 2
    ELSE 3
  END,
  COALESCE(source_received_at, created_at) DESC,
  claim_id
""",
            job_config=job_config,
        ).result()
    )
    history = list(
        client.query(
            f"""
SELECT *
FROM {table_fqn(project_id, dataset, HISTORY_TABLE)}
WHERE job_number = @job_number
ORDER BY event_at DESC, event_id DESC
LIMIT 250
""",
            job_config=job_config,
        ).result()
    )
    claim_rows = records_from_rows([dict(row.items()) for row in claims])
    history_rows = records_from_rows([dict(row.items()) for row in history])
    needs_verification = sum(1 for row in claim_rows if row.get("status") == "NEEDS_VERIFICATION")
    return {
        "claims": claim_rows,
        "history": history_rows,
        "meta": {
            "job_number": clean_job_number,
            "claim_count": len(claim_rows),
            "needs_verification": needs_verification,
            "history_count": len(history_rows),
        },
    }


def review_campaign_claim(
    claim_id: str,
    action: str,
    actor: str,
    note: str = "",
    corrected_summary: str = "",
) -> dict[str, Any]:
    clean_claim_id = str(claim_id or "").strip()
    clean_action = str(action or "").strip().lower()
    clean_actor = str(actor or "").strip()
    clean_summary = str(corrected_summary or "").strip()
    if not clean_claim_id:
        raise ValueError("Claim ID is required.")
    if clean_action not in ALLOWED_REVIEW_ACTIONS:
        raise ValueError("Review action must be verify, reject, correct, or supersede.")
    if clean_action == "correct" and not clean_summary:
        raise ValueError("A corrected summary is required when correcting a claim.")

    client, project_id, dataset = bq_context()
    lookup_config = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("claim_id", "STRING", clean_claim_id)]
    )
    existing_rows = list(
        client.query(
            f"SELECT * FROM {table_fqn(project_id, dataset, CLAIMS_TABLE)} WHERE claim_id = @claim_id LIMIT 1",
            job_config=lookup_config,
        ).result()
    )
    if not existing_rows:
        raise ValueError("Campaign intelligence claim was not found.")
    existing = dict(existing_rows[0].items())
    next_status = {
        "verify": "VERIFIED",
        "correct": "VERIFIED",
        "reject": "REJECTED",
        "supersede": "SUPERSEDED",
    }[clean_action]
    next_summary = clean_summary if clean_action == "correct" else str(existing.get("summary") or "")
    event_id = uuid.uuid4().hex
    update_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("claim_id", "STRING", clean_claim_id),
            bigquery.ScalarQueryParameter("event_id", "STRING", event_id),
            bigquery.ScalarQueryParameter("job_number", "STRING", str(existing.get("job_number") or "")),
            bigquery.ScalarQueryParameter("action", "STRING", clean_action.upper()),
            bigquery.ScalarQueryParameter("previous_status", "STRING", str(existing.get("status") or "")),
            bigquery.ScalarQueryParameter("next_status", "STRING", next_status),
            bigquery.ScalarQueryParameter("previous_summary", "STRING", str(existing.get("summary") or "")),
            bigquery.ScalarQueryParameter("next_summary", "STRING", next_summary),
            bigquery.ScalarQueryParameter("note", "STRING", str(note or "").strip()),
            bigquery.ScalarQueryParameter("actor", "STRING", clean_actor),
        ]
    )
    client.query(
        f"""
BEGIN TRANSACTION;
UPDATE {table_fqn(project_id, dataset, CLAIMS_TABLE)}
SET status = @next_status,
    summary = @next_summary,
    reviewed_by = @actor,
    reviewed_at = CURRENT_TIMESTAMP(),
    updated_at = CURRENT_TIMESTAMP()
WHERE claim_id = @claim_id;

INSERT INTO {table_fqn(project_id, dataset, HISTORY_TABLE)} (
  event_id, claim_id, job_number, action, previous_status, new_status,
  previous_summary, new_summary, note, actor, event_at
)
VALUES (
  @event_id, @claim_id, @job_number, @action, @previous_status, @next_status,
  @previous_summary, @next_summary, @note, @actor, CURRENT_TIMESTAMP()
);
COMMIT TRANSACTION;
""",
        job_config=update_config,
    ).result()
    return campaign_intelligence_for_job(str(existing.get("job_number") or ""))
