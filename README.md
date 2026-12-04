# Acquire Ops

React + FastAPI operations dashboard for Acquire trafficking control, alert review, pacing, margin, QA checks, and automation triggers.

Production UI:
- `https://ops.acquire.agency`

## Local Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r requirements.txt
```

Run the API:

```bash
uvicorn api.main:app --reload --port 8000
```

Run the React frontend:

```bash
cd frontend
npm install
npm run dev
```

Open:

```text
http://localhost:5173
```

The Vite dev server proxies `/api/*` requests to `http://127.0.0.1:8000`.

## Production Deploy

Cloud Run deployment is handled by:
- `.github/workflows/deploy_cloud_run.yml`

## Supermetrics BigQuery Sync

`scripts/sync_supermetrics_bigquery.py` synchronizes data from the Supermetrics-owned
`sm-storage-628074.Supermetrics` dataset into
`sm-test-391201.supermetrics_data`. It uses an offline OAuth refresh token for the
source-authorized user, while query and load jobs are billed to `sm-test-391201`.

The delivery table is compared by partition fingerprint. Each changed source
partition is queried with partition pruning, streamed through the job container,
and loaded into the matching US destination partition. `B27F8_BUY_DATA` is replaced
only when its full-table fingerprint changes. The source dataset is read-only
throughout.

Deployment creates the `supermetrics-bigquery-sync` Cloud Run job. It can be queued
from Admin in Ops Center or run manually from
`.github/workflows/supermetrics_bigquery_sync.yml`.

The `supermetrics-sync-0730-nz` Cloud Scheduler job runs the synchronization every
day, including weekends, at `07:30 Pacific/Auckland`. Scheduler invocation failures
are retried five times with exponential backoff. Cloud Monitoring emails the Ops
notification channel if either the Scheduler invocation or Cloud Run execution fails.

The `campaign-alert-chain` Cloud Run Job runs at `08:30 Pacific/Auckland` on New
Zealand weekdays. It completes and validates the Supermetrics synchronization before
generating the alert digest, so the alert never runs against a failed copy. This
weekday validation is separate from the daily import and is intentionally retained as
a safety check. The GitHub workflow remains available as a manual fallback only.

Required secret values in `streamlit-secrets-toml`:

- `BQ_USER_CLIENT_ID`
- `BQ_USER_CLIENT_SECRET`
- `BQ_USER_REFRESH_TOKEN`

Useful optional settings include `BQ_SYNC_SOURCE_PROJECT`,
`BQ_SYNC_SOURCE_DATASET`, `BQ_SYNC_SOURCE_LOCATION`,
`BQ_SYNC_DESTINATION_LOCATION`, and `BQ_SYNC_MAX_PARTITIONS`.

The container builds the React app, installs the FastAPI runtime, and serves `api.main:app` through `uvicorn`.

Production secrets are loaded from Google Secret Manager into `STREAMLIT_SECRETS_TOML` for compatibility with the existing secret. The application no longer runs Streamlit.

## Alert Digest Email Automation

Workflow file:
- `.github/workflows/campaign_not_live_alert.yml`

Script:
- `scripts/campaign_not_live_alert.py`

The script covers:
- `NOT_LIVE`
- `STOPPED_IMPRESSIONS`
- `MISSING_OUR_REF`
- `ENDED_BUT_IMPRESSIONS`

Behavior:
- Runs at `08:30 Pacific/Auckland` on weekdays through Cloud Scheduler.
- Synchronizes and validates Supermetrics data before evaluating alerts.
- Stores each run in `supermetrics_data.live_alert_snapshots`.
- Sends one digest email with CSV attachments.
- Email includes one dashboard URL: `https://ops.acquire.agency`.

Required GitHub repository secrets/vars:
- `BQ_PROJECT_ID`
- `BQ_DATASET`
- `BQ_VIEW`
- `BQ_SERVICE_ACCOUNT_JSON`
- `GMAIL_CLIENT_ID`
- `GMAIL_CLIENT_SECRET`
- `GMAIL_REFRESH_TOKEN`
- `ALERT_EMAIL_TO`

Optional:
- `GMAIL_USER` defaults to `me`
- `ALERT_EMAIL_SUBJECT`
- `ALERT_FORCE_RUN`

## Daily Trafficking Automation

Workflow file:
- `.github/workflows/daily_trafficking_dry_run.yml`

Script:
- `scripts/daily_trafficking_dry_run.py`

Production schedule:
- Cloud Run Job: `daily-trafficking`
- Primary Cloud Scheduler: `daily-trafficking-1330-et` at `1:30 PM` daily in `America/New_York`.
- Recovery Cloud Scheduler: `daily-trafficking-backup-1530-et` at `3:30 PM` daily in `America/New_York`.
- The recovery run exits without sending an email when the primary run already processed the report.
- Both Scheduler jobs retry invocation failures five times with exponential backoff; the Cloud Run Job retries task failures twice.
- Cloud Monitoring emails `ashwin@acquirenz.com` when either Scheduler invocation or the Cloud Run execution fails.
- The GitHub Actions workflow is retained for manual fallback runs only.

Flow:
1. Pull latest matching Gmail attachment.
2. Parse trafficking file (`.tsv`, `.csv`, `.xls`, `.xlsx`).
3. Build parent/subtask dry-run outputs.
4. Check dedupe in Asana projects using `JobNumber`.
5. Email summary and CSV attachments to `REPORT_EMAIL_TO`.
6. In live mode only, mark source email as read and add Gmail label `processed` (also used if the configured label is blank).

If no matching unprocessed email exists, the scheduled job logs a successful skip and exits without sending a summary. Gmail authentication errors, unsupported attachments, invalid report data, and BigQuery or Asana failures still fail the job.

In the Ops Center, checking `Dry run (preview only)` runs a dry run; unchecking it runs live. This selection overrides the backend `DRY_RUN_MODE` setting for that manual run. Scheduled runs continue to use their configured setting. Dry runs send the report and sync BigQuery, but leave the source email's read status and labels unchanged.

Required secrets:
- `ASANA_ACCESS_TOKEN`
- `ASANA_WORKSPACE_GID`
- `ASANA_PROJECT_GID`
- `ASANA_DEDUPE_PROJECT_GIDS`
- `GMAIL_CLIENT_ID`
- `GMAIL_CLIENT_SECRET`
- `GMAIL_REFRESH_TOKEN`
- `REPORT_EMAIL_TO`

Optional:
- `GMAIL_USER`
- `GMAIL_SEARCH_QUERY`
- `GMAIL_PROCESSED_LABEL`
- `TRAFFICKING_SKIP_TOP_ROWS`
- `DRY_RUN_MODE`
- `DEFAULT_ASSIGNEE_GID`
- `DASH_ASSIGNEE_GID`

## QA: TradeMe Video Report

Workflow file:
- `.github/workflows/qa_video_on_trademe.yml`

Script:
- `scripts/load_qa_video_on_trademe.py`

Behavior:
- Runs daily at 9 AM `America/New_York` through Cloud Scheduler.
- Pulls the latest Gmail attachment where the subject contains `TradeMe On Video - Last 7 Days`.
- Parses the DV360 CSV campaign/impressions rows.
- Overwrites `supermetrics_data.qa_video_on_trademe`.
- Dashboard endpoint `/api/qa/video-on-trademe` reads the table.

## QA: Missing Inclusion List

Workflow file:
- `.github/workflows/qa_missing_inclusion_list.yml`

Script:
- `scripts/load_qa_missing_inclusion_list.py`

Behavior:
- Runs daily at 9 AM America/New_York.
- Downloads DV360 SDF campaign, insertion order, line item, and line item QA files in advertiser batches.
- Treats an insertion order as live only when its SDF status is `Active` and a budget segment covers the run date.
- Flags active line items under those live IOs when there is no LI-level channel/site/app include and no advertiser-level positive channel include.
- Overwrites `supermetrics_data.qa_missing_inclusion_list`.
- Dashboard endpoint `/api/qa/missing-inclusion-list` reads the table.

Required app TOML / Secret Manager values:
- `DV360_CLIENT_ID`
- `DV360_CLIENT_SECRET`
- `DV360_REFRESH_TOKEN`
- `DV360_PARTNER_ID`

## Required Trafficking Columns

- `OurRef`
- `JobNumber`
- `Status`
- `CreativeReceived`
- `CreativeTrafficked`
- `CampaignComplete`
- `PropertyName`
- `LocationText`
- `SpecificationText`
- `SpecialRequirements`
- `AdServing`
- `StartDate`
- `EndDate`
- `AdvertiserName`
- `CampaignName`
- `SalesChannel`
- `ClientContact`
- `ClientEmail`
- `NumUnits`
- `RatingMethod`
- `OurCost`
- `TraffickingInstructions`
- `AccountManagerName`
- `TraffickerName`

Each successful report run upserts the latest values by `OurRef` into
`supermetrics_data.TRAFFICKING_REPORT`. References outside the report's rolling
date window are retained. `BUY_DATA_ENHANCED` joins those latest-known details
to Buy Data, and `MASTER_ENHANCED` adds delivery data.

## Campaign Intelligence Pilot

The Job Details page includes a restricted Outlook intelligence area for the campaign's
living brief and operational state. The API stores extracted claims separately from
booking data and keeps an append-only verification history.

Access is enforced in both the UI and API. Configure a comma-separated allowlist:

```text
CAMPAIGN_INTELLIGENCE_ALLOWED_USERS=ashwin@acquirenz.com,zane@acquirenz.com
```

If the setting is omitted, those two pilot users are allowed by default.

### Outlook ingestion

The pilot reads `ashwin@acquirenz.com` directly through the connected Outlook
connector and retains only messages addressed to or copied to:

- `wtp@acquirenz.com`
- `enterprise@acquirenz.com`

The connector is read-only for this workflow: it does not mark, move, forward, or
delete mail. It supports the pilot backfill and validates the extraction logic
without forwarding messages to another mailbox.

The deployment also defines a read-only `outlook-campaign-intelligence-sync`
Cloud Run job using `scripts/sync_outlook_campaign_intelligence.py`. This is the
production path once the tenant approves the registered Microsoft app. The first
live run backfills 90 days; later runs use a Microsoft Graph delta cursor.

Production job settings:

- `MS_GRAPH_TENANT_ID`
- `MS_GRAPH_CLIENT_ID`
- `MS_GRAPH_REFRESH_TOKEN` (Secret Manager; never commit it)

Optional settings:

- `OUTLOOK_CAMPAIGN_MAILBOX` defaults to `ashwin@acquirenz.com`
- `OUTLOOK_CAMPAIGN_FOLDER` defaults to `inbox`
- `OUTLOOK_CAMPAIGN_ALIASES` defaults to the two addresses above
- `OUTLOOK_CAMPAIGN_BACKFILL_DAYS` defaults to `90`
- `OUTLOOK_CAMPAIGN_DRY_RUN` defaults to `true`

### Living intelligence and Action Inbox

Campaign Intelligence stays inside Job Details and groups current Outlook-derived
claims into client objectives, tracking/KPIs, decisions, preferences, open questions,
changes, actions, deadlines, blockers, assets, and assumptions. Each claim retains its
source email, evidence excerpt, confidence, and verification state. Corrections,
rejections, and superseded facts remain available in the history drawer.

Operational claim types (`ACTION`, `DEADLINE`, `BLOCKER`, and `OPEN_QUESTION`) fan out
to the cross-job Action Inbox. Uncertain items begin in `NEEDS_VERIFICATION`; verified
items begin in `OPEN` and can move through `IN_PROGRESS`, `DONE`, or `DISMISSED`. This
queue is stored in Ops Center and does not create or update Asana tasks.

API routes:

- `GET /api/campaign-intelligence/jobs/{job_number}` returns current claims, grouped
  summary data, actions, and review history.
- `POST /api/campaign-intelligence/claims/{claim_id}/review` reviews a claim.
- `GET /api/campaign-intelligence/actions` lists the cross-job Action Inbox.
- `PATCH /api/campaign-intelligence/actions/{action_id}` updates an action.

## Asana Naming Rules

- Parent task name: `CampaignName (JobNumber)`
- Subtask name: `(OurRef) PropertyName - LocationText: SpecificationText`
- Subtask due date: `StartDate` converted to `YYYY-MM-DD`
- Dedupe check: if any task name in `ASANA_DEDUPE_PROJECT_GIDS` contains `JobNumber`, parent status is `skip_exists`
