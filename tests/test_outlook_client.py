import unittest

from outlook_client import GRAPH_BASE_URL, OutlookInboxClient


class OutlookInboxClientTests(unittest.TestCase):
    def test_requires_a_credential(self) -> None:
        with self.assertRaises(ValueError):
            OutlookInboxClient("tenant", "client")

    def test_refresh_token_selects_delegated_mode(self) -> None:
        client = OutlookInboxClient("tenant", "client", refresh_token="refresh")
        self.assertTrue(client.delegated)

    def test_delegated_delta_uses_me_endpoint(self) -> None:
        client = OutlookInboxClient("tenant", "client", refresh_token="refresh")
        captured: list[tuple[str, dict[str, str] | None]] = []

        def fake_get(url: str, params: dict[str, str] | None = None) -> dict:
            captured.append((url, params))
            return {"value": [], "@odata.deltaLink": f"{GRAPH_BASE_URL}/delta-token"}

        client._get = fake_get  # type: ignore[method-assign]
        list(client.message_delta_pages("some-other-user@example.com", "inbox"))

        self.assertEqual(
            captured[0][0],
            f"{GRAPH_BASE_URL}/me/mailFolders/inbox/messages/delta",
        )

    def test_app_only_delta_uses_requested_mailbox(self) -> None:
        client = OutlookInboxClient("tenant", "client", client_secret="secret")
        captured: list[str] = []

        def fake_get(url: str, params: dict[str, str] | None = None) -> dict:
            captured.append(url)
            return {"value": [], "@odata.deltaLink": f"{GRAPH_BASE_URL}/delta-token"}

        client._get = fake_get  # type: ignore[method-assign]
        list(client.message_delta_pages("mailbox@example.com", "inbox"))

        self.assertEqual(
            captured[0],
            f"{GRAPH_BASE_URL}/users/mailbox%40example.com/mailFolders/inbox/messages/delta",
        )


if __name__ == "__main__":
    unittest.main()
