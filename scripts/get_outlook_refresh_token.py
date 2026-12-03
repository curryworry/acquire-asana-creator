import argparse
import os
import sys
import time
from pathlib import Path

import requests


DEFAULT_TENANT_ID = "6beb8c97-dac9-4877-8bcb-12d571838f11"
DEFAULT_CLIENT_ID = "92cd4ba2-93fe-4483-a17f-817c6e2ff6ee"
SCOPES = "offline_access https://graph.microsoft.com/Mail.Read"


def main() -> int:
    parser = argparse.ArgumentParser(description="Authorize read-only Outlook access.")
    parser.add_argument("--tenant-id", default=os.getenv("MS_GRAPH_TENANT_ID", DEFAULT_TENANT_ID))
    parser.add_argument("--client-id", default=os.getenv("MS_GRAPH_CLIENT_ID", DEFAULT_CLIENT_ID))
    parser.add_argument("--output", required=True, help="Secure file to receive the refresh token.")
    args = parser.parse_args()

    authority = f"https://login.microsoftonline.com/{args.tenant_id}/oauth2/v2.0"
    device_response = requests.post(
        f"{authority}/devicecode",
        data={"client_id": args.client_id, "scope": SCOPES},
        timeout=30,
    )
    device_response.raise_for_status()
    device = device_response.json()
    print(str(device.get("message") or "Open the Microsoft verification URL and enter the displayed code."))
    sys.stdout.flush()

    interval = int(device.get("interval") or 5)
    deadline = time.time() + int(device.get("expires_in") or 900)
    while time.time() < deadline:
        time.sleep(interval)
        token_response = requests.post(
            f"{authority}/token",
            data={
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                "client_id": args.client_id,
                "device_code": device["device_code"],
            },
            timeout=30,
        )
        payload = token_response.json()
        if token_response.status_code < 400:
            refresh_token = str(payload.get("refresh_token") or "")
            if not refresh_token:
                raise RuntimeError("Microsoft did not return a refresh token.")
            output_path = Path(args.output).expanduser().resolve()
            output_path.write_text(refresh_token, encoding="utf-8")
            output_path.chmod(0o600)
            print(f"Authorization complete. Refresh token saved securely to {output_path}.")
            return 0
        error = str(payload.get("error") or "")
        if error == "authorization_pending":
            continue
        if error == "slow_down":
            interval += 5
            continue
        raise RuntimeError(str(payload.get("error_description") or error or "Microsoft authorization failed."))
    raise RuntimeError("Microsoft authorization timed out before approval was completed.")


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (RuntimeError, requests.RequestException) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
