import re
import uuid
from datetime import datetime, timezone
from typing import Any, Iterable

from google.cloud import bigquery

from api.dashboard_service import bq_context, records_from_rows, table_fqn


CLAIMS_TABLE = "campaign_intelligence_claims"
HISTORY_TABLE = "campaign_intelligence_history"
MESSAGES_TABLE = "campaign_intelligence_messages"
SYNC_STATE_TABLE = "campaign_intelligence_sync_state"
ACTIONS_TABLE = "campaign_intelligence_actions"
ALLOWED_REVIEW_ACTIONS = {"verify", "reject", "correct", "supersede"}
ALLOWED_ACTION_STATUSES = {"NEEDS_VERIFICATION", "OPEN", "IN_PROGRESS", "DONE", "DISMISSED"}
ACTION_CATEGORIES = {"ACTION", "DEADLINE", "BLOCKER", "OPEN_QUESTION"}
CURRENT_CLAIM_STATUSES = {"NEEDS_VERIFICATION", "VERIFIED"}


def _normalized_text(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip()).lower()


def claim_identity(record: dict[str, Any]) -> str:
    """Stable reconciliation key for the same fact observed in later messages."""
    explicit_key = _normalized_text(record.get("reconciliation_key"))
    if explicit_key:
        return explicit_key
    parts = [
        _normalized_text(record.get("job_number")),
        _normalized_text(record.get("category")),
        _normalized_text(record.get("field_name")),
        _normalized_text(record.get("summary")),
    ]
    return "|".join(parts)


def reconcile_claim_records(
    existing: Iterable[dict[str, Any]],
    observations: Iterable[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Classify observations without mutating stored records.

    Exact identities refresh the existing claim. A new value for the same named
    field supersedes the old current claim. Everything else is inserted.
    """
    current = [dict(row) for row in existing if str(row.get("status") or "") in CURRENT_CLAIM_STATUSES]
    by_identity = {claim_identity(row): row for row in current}
    by_field: dict[tuple[str, str, str], dict[str, Any]] = {}
    for row in current:
        field_name = _normalized_text(row.get("field_name"))
        if field_name:
            by_field[(
                _normalized_text(row.get("job_number")),
                _normalized_text(row.get("category")),
                field_name,
            )] = row

    result: dict[str, list[dict[str, Any]]] = {"insert": [], "refresh": [], "supersede": []}
    for raw_observation in observations:
        observation = dict(raw_observation)
        identity = claim_identity(observation)
        if identity in by_identity:
            observation["claim_id"] = by_identity[identity].get("claim_id")
            result["refresh"].append(observation)
            continue
        field_name = _normalized_text(observation.get("field_name"))
        field_key = (
            _normalized_text(observation.get("job_number")),
            _normalized_text(observation.get("category")),
            field_name,
        )
        if field_name and field_key in by_field:
            old_claim = by_field[field_key]
            observation["supersedes_claim_id"] = old_claim.get("claim_id")
            result["supersede"].append({"existing": old_claim, "replacement": observation})
        else:
            result["insert"].append(observation)
    return result


def action_candidate_from_claim(claim: dict[str, Any]) -> dict[str, Any] | None:
    category = str(claim.get("category") or "").upper()
    status = str(claim.get("status") or "").upper()
    item_status = str(claim.get("item_status") or "OPEN").upper()
    if (
        category not in ACTION_CATEGORIES
        or status not in CURRENT_CLAIM_STATUSES
        or item_status in {"RESOLVED", "CLOSED", "DONE"}
    ):
        return None
    claim_id = str(claim.get("claim_id") or "").strip()
    if not claim_id:
        return None
    return {
        "action_id": f"claim-{claim_id}",
        "claim_id": claim_id,
        "job_number": str(claim.get("job_number") or "").strip(),
        "title": str(claim.get("summary") or "").strip(),
        "detail": str(claim.get("detail") or "").strip(),
        "category": category,
        "status": "NEEDS_VERIFICATION" if status == "NEEDS_VERIFICATION" else "OPEN",
        "priority": str(claim.get("priority") or ("HIGH" if category == "BLOCKER" else "MEDIUM")).upper(),
        "owner": str(claim.get("owner") or "").strip(),
        "due_at": claim.get("due_at"),
        "confidence": claim.get("confidence"),
        "evidence_excerpt": str(claim.get("evidence_excerpt") or "").strip(),
        "reasoning": str(claim.get("reasoning") or "").strip(),
        "source_subject": str(claim.get("source_subject") or "").strip(),
        "source_sender_name": str(claim.get("source_sender_name") or "").strip(),
        "source_sender_email": str(claim.get("source_sender_email") or "").strip(),
        "source_received_at": claim.get("source_received_at"),
        "source_web_link": str(claim.get("source_web_link") or "").strip(),
    }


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
  reviewed_at TIMESTAMP,
  item_status STRING,
  priority STRING,
  owner STRING,
  due_at TIMESTAMP,
  evidence_excerpt STRING,
  reasoning STRING,
  first_seen_at TIMESTAMP,
  last_confirmed_at TIMESTAMP,
  supersedes_claim_id STRING,
  reconciliation_key STRING
)
PARTITION BY DATE(created_at)
CLUSTER BY job_number, status, category
"""
    ).result()
    for column_sql in [
        "item_status STRING",
        "priority STRING",
        "owner STRING",
        "due_at TIMESTAMP",
        "evidence_excerpt STRING",
        "reasoning STRING",
        "first_seen_at TIMESTAMP",
        "last_confirmed_at TIMESTAMP",
        "supersedes_claim_id STRING",
        "reconciliation_key STRING",
    ]:
        client.query(
            f"ALTER TABLE {table_fqn(project_id, dataset, CLAIMS_TABLE)} ADD COLUMN IF NOT EXISTS {column_sql}"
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
    client.query(
        f"""
CREATE TABLE IF NOT EXISTS {table_fqn(project_id, dataset, ACTIONS_TABLE)} (
  action_id STRING NOT NULL,
  claim_id STRING NOT NULL,
  job_number STRING NOT NULL,
  title STRING NOT NULL,
  detail STRING,
  category STRING NOT NULL,
  status STRING NOT NULL,
  priority STRING,
  owner STRING,
  due_at TIMESTAMP,
  confidence FLOAT64,
  evidence_excerpt STRING,
  reasoning STRING,
  source_subject STRING,
  source_sender_name STRING,
  source_sender_email STRING,
  source_received_at TIMESTAMP,
  source_web_link STRING,
  asana_task_gid STRING,
  asana_task_url STRING,
  created_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL,
  resolved_at TIMESTAMP,
  reviewed_by STRING,
  reviewed_at TIMESTAMP
)
PARTITION BY DATE(created_at)
CLUSTER BY status, job_number, priority
"""
    ).result()
    client.query(
        f"""
MERGE {table_fqn(project_id, dataset, ACTIONS_TABLE)} T
USING (
  SELECT
    CONCAT('claim-', claim_id) AS action_id,
    claim_id,
    job_number,
    summary AS title,
    detail,
    category,
    IF(status = 'NEEDS_VERIFICATION', 'NEEDS_VERIFICATION', 'OPEN') AS action_status,
    COALESCE(priority, IF(category = 'BLOCKER', 'HIGH', 'MEDIUM')) AS priority,
    owner,
    due_at,
    confidence,
    evidence_excerpt,
    reasoning,
    source_subject,
    source_sender_name,
    source_sender_email,
    source_received_at,
    source_web_link,
    created_at,
    updated_at
  FROM {table_fqn(project_id, dataset, CLAIMS_TABLE)}
  WHERE category IN ('ACTION', 'DEADLINE', 'BLOCKER', 'OPEN_QUESTION')
    AND status IN ('NEEDS_VERIFICATION', 'VERIFIED')
    AND COALESCE(item_status, 'OPEN') NOT IN ('RESOLVED', 'CLOSED', 'DONE')
) S
ON T.action_id = S.action_id
WHEN MATCHED AND T.status NOT IN ('DONE', 'DISMISSED') THEN UPDATE SET
  title = S.title,
  detail = S.detail,
  category = S.category,
  status = IF(T.status = 'IN_PROGRESS', T.status, S.action_status),
  priority = S.priority,
  owner = S.owner,
  due_at = S.due_at,
  confidence = S.confidence,
  evidence_excerpt = S.evidence_excerpt,
  reasoning = S.reasoning,
  source_subject = S.source_subject,
  source_sender_name = S.source_sender_name,
  source_sender_email = S.source_sender_email,
  source_received_at = S.source_received_at,
  source_web_link = S.source_web_link,
  updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
  action_id, claim_id, job_number, title, detail, category, status, priority, owner,
  due_at, confidence, evidence_excerpt, reasoning, source_subject, source_sender_name,
  source_sender_email, source_received_at, source_web_link, created_at, updated_at
) VALUES (
  S.action_id, S.claim_id, S.job_number, S.title, S.detail, S.category, S.action_status,
  S.priority, S.owner, S.due_at, S.confidence, S.evidence_excerpt, S.reasoning,
  S.source_subject, S.source_sender_name, S.source_sender_email, S.source_received_at,
  S.source_web_link, S.created_at, S.updated_at
)
"""
    ).result()


def _clean_job_number(job_number: str) -> str:
    clean = str(job_number or "").strip()
    if not clean:
        raise ValueError("Job number is required.")
    if len(clean) > 100:
        raise ValueError("Job number is too long.")
    return clean


def _current_summary(claims: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for claim in claims:
        if str(claim.get("status") or "") not in CURRENT_CLAIM_STATUSES:
            continue
        grouped.setdefault(str(claim.get("category") or "OTHER"), []).append(claim)
    return grouped


def _action_meta(actions: list[dict[str, Any]]) -> dict[str, int]:
    return {
        "total": len(actions),
        "needs_verification": sum(1 for row in actions if row.get("status") == "NEEDS_VERIFICATION"),
        "open": sum(1 for row in actions if row.get("status") in {"OPEN", "IN_PROGRESS"}),
        "done": sum(1 for row in actions if row.get("status") == "DONE"),
    }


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
    actions = list(
        client.query(
            f"""
SELECT *
FROM {table_fqn(project_id, dataset, ACTIONS_TABLE)}
WHERE job_number = @job_number
ORDER BY
  CASE status
    WHEN 'NEEDS_VERIFICATION' THEN 0
    WHEN 'OPEN' THEN 1
    WHEN 'IN_PROGRESS' THEN 2
    WHEN 'DONE' THEN 3
    ELSE 4
  END,
  due_at IS NULL,
  due_at,
  updated_at DESC
""",
            job_config=job_config,
        ).result()
    )
    claim_rows = records_from_rows([dict(row.items()) for row in claims])
    history_rows = records_from_rows([dict(row.items()) for row in history])
    action_rows = records_from_rows([dict(row.items()) for row in actions])
    needs_verification = sum(1 for row in claim_rows if row.get("status") == "NEEDS_VERIFICATION")
    return {
        "claims": claim_rows,
        "history": history_rows,
        "actions": action_rows,
        "current_summary": _current_summary(claim_rows),
        "meta": {
            "job_number": clean_job_number,
            "claim_count": len(claim_rows),
            "needs_verification": needs_verification,
            "history_count": len(history_rows),
            "action_count": len(action_rows),
        },
    }


def action_inbox(
    status: str = "ACTIVE",
    query_text: str = "",
    job_number: str = "",
    limit: int = 250,
) -> dict[str, Any]:
    clean_status = str(status or "ACTIVE").strip().upper()
    if clean_status not in ALLOWED_ACTION_STATUSES | {"ACTIVE", "ALL"}:
        raise ValueError("Unknown action status filter.")
    clean_query = str(query_text or "").strip().lower()
    clean_job = str(job_number or "").strip()
    clean_limit = max(1, min(int(limit), 500))
    filters = []
    if clean_status == "ACTIVE":
        filters.append("status IN ('NEEDS_VERIFICATION', 'OPEN', 'IN_PROGRESS')")
    elif clean_status != "ALL":
        filters.append("status = @status")
    if clean_query:
        filters.append("LOWER(CONCAT(title, ' ', COALESCE(detail, ''), ' ', job_number, ' ', COALESCE(source_subject, ''))) LIKE @query")
    if clean_job:
        filters.append("job_number = @job_number")
    where_clause = f"WHERE {' AND '.join(filters)}" if filters else ""
    client, project_id, dataset = bq_context()
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("status", "STRING", clean_status),
            bigquery.ScalarQueryParameter("query", "STRING", f"%{clean_query}%"),
            bigquery.ScalarQueryParameter("job_number", "STRING", clean_job),
            bigquery.ScalarQueryParameter("limit", "INT64", clean_limit),
        ]
    )
    rows = list(
        client.query(
            f"""
SELECT *
FROM {table_fqn(project_id, dataset, ACTIONS_TABLE)}
{where_clause}
ORDER BY
  CASE status WHEN 'NEEDS_VERIFICATION' THEN 0 WHEN 'OPEN' THEN 1 WHEN 'IN_PROGRESS' THEN 2 ELSE 3 END,
  CASE priority WHEN 'URGENT' THEN 0 WHEN 'HIGH' THEN 1 WHEN 'MEDIUM' THEN 2 ELSE 3 END,
  due_at IS NULL,
  due_at,
  updated_at DESC
LIMIT @limit
""",
            job_config=job_config,
        ).result()
    )
    action_rows = records_from_rows([dict(row.items()) for row in rows])
    return {"actions": action_rows, "meta": _action_meta(action_rows)}


def update_campaign_action(
    action_id: str,
    actor: str,
    status: str | None = None,
    owner: str | None = None,
    due_at: str | None = None,
    priority: str | None = None,
) -> dict[str, Any]:
    clean_action_id = str(action_id or "").strip()
    if not clean_action_id:
        raise ValueError("Action ID is required.")
    clean_status = str(status or "").strip().upper()
    if clean_status and clean_status not in ALLOWED_ACTION_STATUSES:
        raise ValueError("Action status must be needs verification, open, in progress, done, or dismissed.")
    clean_priority = str(priority or "").strip().upper()
    if clean_priority and clean_priority not in {"LOW", "MEDIUM", "HIGH", "URGENT"}:
        raise ValueError("Priority must be low, medium, high, or urgent.")
    clean_due_at = str(due_at or "").strip() or None
    if clean_due_at:
        try:
            datetime.fromisoformat(clean_due_at.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("Due date must be an ISO-8601 date or timestamp.") from exc

    client, project_id, dataset = bq_context()
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("action_id", "STRING", clean_action_id),
            bigquery.ScalarQueryParameter("status", "STRING", clean_status),
            bigquery.ScalarQueryParameter("owner", "STRING", str(owner or "").strip()),
            bigquery.ScalarQueryParameter("due_at", "STRING", clean_due_at),
            bigquery.ScalarQueryParameter("priority", "STRING", clean_priority),
            bigquery.ScalarQueryParameter("actor", "STRING", str(actor or "").strip()),
            bigquery.ScalarQueryParameter("set_status", "BOOL", status is not None),
            bigquery.ScalarQueryParameter("set_owner", "BOOL", owner is not None),
            bigquery.ScalarQueryParameter("set_due_at", "BOOL", due_at is not None),
            bigquery.ScalarQueryParameter("set_priority", "BOOL", priority is not None),
        ]
    )
    query_job = client.query(
        f"""
UPDATE {table_fqn(project_id, dataset, ACTIONS_TABLE)}
SET status = IF(@set_status, @status, status),
    owner = IF(@set_owner, @owner, owner),
    due_at = IF(@set_due_at, SAFE_CAST(@due_at AS TIMESTAMP), due_at),
    priority = IF(@set_priority, @priority, priority),
    reviewed_by = IF(@set_status AND @status != 'NEEDS_VERIFICATION', @actor, reviewed_by),
    reviewed_at = IF(@set_status AND @status != 'NEEDS_VERIFICATION', CURRENT_TIMESTAMP(), reviewed_at),
    resolved_at = IF(@set_status AND @status IN ('DONE', 'DISMISSED'), CURRENT_TIMESTAMP(), NULL),
    updated_at = CURRENT_TIMESTAMP()
WHERE action_id = @action_id
""",
        job_config=job_config,
    )
    query_job.result()
    if getattr(query_job, "num_dml_affected_rows", None) == 0:
        raise ValueError("Campaign action was not found.")
    rows = list(
        client.query(
            f"SELECT * FROM {table_fqn(project_id, dataset, ACTIONS_TABLE)} WHERE action_id = @action_id LIMIT 1",
            job_config=job_config,
        ).result()
    )
    if not rows:
        raise ValueError("Campaign action was not found.")
    return records_from_rows([dict(rows[0].items())])[0]


def upsert_action_candidates(
    client: bigquery.Client,
    project_id: str,
    dataset: str,
    claims: Iterable[dict[str, Any]],
) -> int:
    candidates = [candidate for claim in claims if (candidate := action_candidate_from_claim(claim))]
    if not candidates:
        return 0
    now = datetime.now(timezone.utc).isoformat()
    for candidate in candidates:
        for field in ("due_at", "source_received_at"):
            value = candidate.get(field)
            if isinstance(value, datetime):
                candidate[field] = value.isoformat()
        candidate["created_at"] = now
        candidate["updated_at"] = now
    staging_name = f"{ACTIONS_TABLE}_staging_{uuid.uuid4().hex}"
    staging_id = f"{project_id}.{dataset}.{staging_name}"
    staging_fqn = table_fqn(project_id, dataset, staging_name)
    target_fqn = table_fqn(project_id, dataset, ACTIONS_TABLE)
    schema = [
        bigquery.SchemaField("action_id", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("claim_id", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("job_number", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("title", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("detail", "STRING"),
        bigquery.SchemaField("category", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("status", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("priority", "STRING"),
        bigquery.SchemaField("owner", "STRING"),
        bigquery.SchemaField("due_at", "TIMESTAMP"),
        bigquery.SchemaField("confidence", "FLOAT64"),
        bigquery.SchemaField("evidence_excerpt", "STRING"),
        bigquery.SchemaField("reasoning", "STRING"),
        bigquery.SchemaField("source_subject", "STRING"),
        bigquery.SchemaField("source_sender_name", "STRING"),
        bigquery.SchemaField("source_sender_email", "STRING"),
        bigquery.SchemaField("source_received_at", "TIMESTAMP"),
        bigquery.SchemaField("source_web_link", "STRING"),
        bigquery.SchemaField("created_at", "TIMESTAMP", mode="REQUIRED"),
        bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
    ]
    client.create_table(bigquery.Table(staging_id, schema=schema))
    try:
        client.load_table_from_json(candidates, staging_id).result()
        client.query(
            f"""
MERGE {target_fqn} T
USING {staging_fqn} S
ON T.action_id = S.action_id
WHEN MATCHED AND T.status NOT IN ('DONE', 'DISMISSED') THEN UPDATE SET
  title = S.title, detail = S.detail, category = S.category,
  status = IF(T.status = 'IN_PROGRESS', T.status, S.status),
  priority = S.priority, owner = S.owner, due_at = S.due_at,
  confidence = S.confidence, evidence_excerpt = S.evidence_excerpt,
  reasoning = S.reasoning, source_subject = S.source_subject,
  source_sender_name = S.source_sender_name, source_sender_email = S.source_sender_email,
  source_received_at = S.source_received_at, source_web_link = S.source_web_link,
  updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
  action_id, claim_id, job_number, title, detail, category, status, priority, owner,
  due_at, confidence, evidence_excerpt, reasoning, source_subject, source_sender_name,
  source_sender_email, source_received_at, source_web_link, created_at, updated_at
) VALUES (
  S.action_id, S.claim_id, S.job_number, S.title, S.detail, S.category, S.status, S.priority, S.owner,
  S.due_at, S.confidence, S.evidence_excerpt, S.reasoning, S.source_subject, S.source_sender_name,
  S.source_sender_email, S.source_received_at, S.source_web_link, S.created_at, S.updated_at
)
"""
        ).result()
    finally:
        client.delete_table(staging_id, not_found_ok=True)
    return len(candidates)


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
    if clean_action in {"reject", "supersede"}:
        client.query(
            f"""
UPDATE {table_fqn(project_id, dataset, ACTIONS_TABLE)}
SET status = 'DISMISSED', resolved_at = CURRENT_TIMESTAMP(), updated_at = CURRENT_TIMESTAMP(),
    reviewed_by = @actor, reviewed_at = CURRENT_TIMESTAMP()
WHERE claim_id = @claim_id AND status NOT IN ('DONE', 'DISMISSED')
""",
            job_config=update_config,
        ).result()
    else:
        updated_claim = dict(existing)
        updated_claim["status"] = next_status
        updated_claim["summary"] = next_summary
        upsert_action_candidates(client, project_id, dataset, [updated_claim])
    return campaign_intelligence_for_job(str(existing.get("job_number") or ""))
