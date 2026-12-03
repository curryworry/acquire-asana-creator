import time
from typing import Any, Iterator
from urllib.parse import quote, urlparse

import requests


GRAPH_BASE_URL = "https://graph.microsoft.com/v1.0"
GRAPH_SCOPE = "https://graph.microsoft.com/.default"


class MicrosoftGraphError(Exception):
    pass


class OutlookInboxClient:
    def __init__(
        self,
        tenant_id: str,
        client_id: str,
        client_secret: str = "",
        refresh_token: str = "",
        timeout: int = 30,
    ) -> None:
        if not tenant_id or not client_id:
            raise ValueError("Microsoft tenant ID and client ID are required.")
        if not client_secret and not refresh_token:
            raise ValueError("A Microsoft client secret or delegated refresh token is required.")
        self.tenant_id = tenant_id.strip()
        self.client_id = client_id.strip()
        self.client_secret = client_secret.strip()
        self.refresh_token = refresh_token.strip()
        self.delegated = bool(self.refresh_token)
        self.timeout = timeout
        self.session = requests.Session()
        self._access_token = ""
        self._token_expires_at = 0.0

    def _token(self) -> str:
        if self._access_token and time.time() < self._token_expires_at - 120:
            return self._access_token
        token_url = f"https://login.microsoftonline.com/{quote(self.tenant_id, safe='')}/oauth2/v2.0/token"
        if self.delegated:
            token_data = {
                "client_id": self.client_id,
                "refresh_token": self.refresh_token,
                "scope": "offline_access https://graph.microsoft.com/Mail.Read",
                "grant_type": "refresh_token",
            }
            if self.client_secret:
                token_data["client_secret"] = self.client_secret
        else:
            token_data = {
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "scope": GRAPH_SCOPE,
                "grant_type": "client_credentials",
            }
        response = self.session.post(token_url, data=token_data, timeout=self.timeout)
        if response.status_code >= 400:
            raise MicrosoftGraphError(self._error_message(response, "Token request failed"))
        payload = response.json()
        token = str(payload.get("access_token") or "")
        if not token:
            raise MicrosoftGraphError("Microsoft token response did not contain an access token.")
        self._access_token = token
        rotated_refresh_token = str(payload.get("refresh_token") or "")
        if rotated_refresh_token:
            self.refresh_token = rotated_refresh_token
        self._token_expires_at = time.time() + int(payload.get("expires_in") or 3600)
        return token

    def _get(self, url: str, params: dict[str, str] | None = None) -> dict[str, Any]:
        parsed = urlparse(url)
        if parsed.scheme != "https" or parsed.netloc.lower() != "graph.microsoft.com":
            raise MicrosoftGraphError("Refusing to request an unexpected Microsoft Graph URL.")
        for attempt in range(5):
            response = self.session.get(
                url,
                params=params,
                headers={
                    "Authorization": f"Bearer {self._token()}",
                    "Accept": "application/json",
                    "Prefer": 'outlook.body-content-type="text", odata.maxpagesize=100',
                },
                timeout=self.timeout,
            )
            if response.status_code < 400:
                payload = response.json()
                if not isinstance(payload, dict):
                    raise MicrosoftGraphError("Microsoft Graph returned an unexpected response.")
                return payload
            if response.status_code == 401 and attempt == 0:
                self._access_token = ""
                continue
            if response.status_code in {429, 500, 502, 503, 504} and attempt < 4:
                retry_after = response.headers.get("Retry-After", "")
                try:
                    wait_seconds = max(1, min(int(retry_after), 30))
                except ValueError:
                    wait_seconds = min(2 ** attempt, 16)
                time.sleep(wait_seconds)
                continue
            raise MicrosoftGraphError(self._error_message(response, "Microsoft Graph request failed"))
        raise MicrosoftGraphError("Microsoft Graph request failed after retries.")

    def message_delta_pages(
        self,
        mailbox: str,
        folder: str,
        delta_link: str = "",
        received_since: str = "",
    ) -> Iterator[dict[str, Any]]:
        if delta_link:
            next_url = delta_link
            params = None
        else:
            folder_path = quote(folder.strip() or "inbox", safe="")
            mailbox_path = "me" if self.delegated else f"users/{quote(mailbox.strip(), safe='')}"
            next_url = f"{GRAPH_BASE_URL}/{mailbox_path}/mailFolders/{folder_path}/messages/delta"
            params = {
                "$select": ",".join(
                    [
                        "id",
                        "conversationId",
                        "internetMessageId",
                        "subject",
                        "sender",
                        "toRecipients",
                        "ccRecipients",
                        "receivedDateTime",
                        "webLink",
                        "internetMessageHeaders",
                    ]
                )
            }
            if received_since:
                params["$filter"] = f"receivedDateTime ge {received_since}"

        while next_url:
            payload = self._get(next_url, params=params)
            params = None
            yield payload
            next_url = str(payload.get("@odata.nextLink") or "")
            if not next_url and not payload.get("@odata.deltaLink"):
                raise MicrosoftGraphError("Microsoft Graph delta response did not include a continuation token.")

    def get_message(self, mailbox: str, message_id: str) -> dict[str, Any]:
        mailbox_path = "me" if self.delegated else f"users/{quote(mailbox.strip(), safe='')}"
        message_path = quote(message_id.strip(), safe="")
        url = f"{GRAPH_BASE_URL}/{mailbox_path}/messages/{message_path}"
        return self._get(
            url,
            params={
                "$select": ",".join(
                    [
                        "id",
                        "conversationId",
                        "internetMessageId",
                        "subject",
                        "sender",
                        "toRecipients",
                        "ccRecipients",
                        "receivedDateTime",
                        "bodyPreview",
                        "body",
                        "webLink",
                    ]
                )
            },
        )

    @staticmethod
    def _error_message(response: requests.Response, prefix: str) -> str:
        try:
            payload = response.json()
        except ValueError:
            return f"{prefix} ({response.status_code}): {response.text[:500]}"
        error = payload.get("error", {}) if isinstance(payload, dict) else {}
        if isinstance(error, dict):
            code = str(error.get("code") or "")
            message = str(error.get("message") or "")
            if code or message:
                return f"{prefix} ({response.status_code}, {code}): {message}"
        return f"{prefix} ({response.status_code}): {str(payload)[:500]}"
