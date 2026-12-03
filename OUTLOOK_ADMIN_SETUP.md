# Outlook Campaign Intelligence — Pilot Setup

## Purpose

Acquire Ops uses Ashwin's delegated, read-only Outlook consent to ingest campaign
emails routed through two forwarding addresses.

- Target mailbox: `ashwin@acquirenz.com`
- Included routing addresses:
  - `wtp@acquirenz.com`
  - `enterprise@acquirenz.com`
- Mail folder: Inbox
- Required capability: read messages and message headers
- Not required: send, modify, move, mark read, or delete mail

## Microsoft permission model (currently blocked by tenant policy)

Create a single-tenant Microsoft Entra application named:

```text
Acquire Ops Outlook Intelligence
```

The single-tenant Entra application `Acquire Ops Outlook Intelligence` requests
delegated Microsoft Graph `Mail.Read` plus `offline_access`. Delegated access can
only read the signed-in user's mailbox, so the pilot cannot read another employee's
mailbox. It cannot send, modify, move, mark read, or delete messages.

Application identifiers:

```text
Tenant ID: 6beb8c97-dac9-4877-8bcb-12d571838f11
Client ID: 92cd4ba2-93fe-4483-a17f-817c6e2ff6ee
```

The app has public client/device-code flow enabled and delegated `Mail.Read`
configured. The tenant still requires administrator approval before Ashwin can
grant the app access. If an administrator later approves it, Ashwin can run:

```bash
python scripts/get_outlook_refresh_token.py --output /secure/temporary/path
```

After completing Microsoft's device sign-in, the output file can be placed in
Google Secret Manager as `ms-graph-refresh-token` and the temporary file removed.

## No-admin pilot route

The connected Outlook connector can search and read `ashwin@acquirenz.com`
directly. The pilot uses that connector to validate filters, backfill messages,
and test extraction without forwarding mail to another mailbox. The standalone
Cloud Run job still needs tenant approval because connector credentials are not
exported to the application.

## Values needed by Acquire Ops

The direct Graph route uses the following values. Do not send or commit a refresh
token.

```text
MS_GRAPH_TENANT_ID=6beb8c97-dac9-4877-8bcb-12d571838f11
MS_GRAPH_CLIENT_ID=92cd4ba2-93fe-4483-a17f-817c6e2ff6ee
MS_GRAPH_REFRESH_TOKEN=<Secret Manager: ms-graph-refresh-token>
```

Non-secret ingestion settings are already configured in the deployment:

```text
OUTLOOK_CAMPAIGN_MAILBOX=ashwin@acquirenz.com
OUTLOOK_CAMPAIGN_FOLDER=inbox
OUTLOOK_CAMPAIGN_ALIASES=wtp@acquirenz.com,enterprise@acquirenz.com
OUTLOOK_CAMPAIGN_BACKFILL_DAYS=90
OUTLOOK_CAMPAIGN_DRY_RUN=true
```

## First validation

Acquire will initially execute the Cloud Run job in dry-run mode. The run reads
routing metadata, fetches full content only for messages that match the two routing
addresses, and reports aggregate counts. It does not store messages, save the delta
cursor, or modify Outlook.

After the match counts have been reviewed, Acquire will enable live ingestion.
Live ingestion remains read-only in Microsoft 365.
