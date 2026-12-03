import unittest

from outlook_ingestion import clean_body, matching_aliases, normalize_outlook_message


ALIASES = ["wtp@acquirenz.com", "enterprise@acquirenz.com"]


def base_message() -> dict:
    return {
        "id": "message-1",
        "conversationId": "conversation-1",
        "internetMessageId": "<message-1@example.com>",
        "subject": "Campaign launch change",
        "sender": {"emailAddress": {"name": "Client", "address": "client@example.com"}},
        "toRecipients": [],
        "ccRecipients": [],
        "receivedDateTime": "2026-11-30T12:00:00Z",
        "bodyPreview": "Please move the launch.",
        "body": {"contentType": "text", "content": "Please move the launch."},
        "webLink": "https://outlook.office.com/mail/id/message-1",
        "internetMessageHeaders": [],
    }


class OutlookIngestionTests(unittest.TestCase):
    def test_matches_visible_recipient_alias(self) -> None:
        message = base_message()
        message["toRecipients"] = [
            {"emailAddress": {"name": "WTP", "address": "WTP@AcquireNZ.com"}}
        ]
        self.assertEqual(matching_aliases(message, ALIASES), ["wtp@acquirenz.com"])

    def test_matches_original_forwarding_header(self) -> None:
        message = base_message()
        message["toRecipients"] = [
            {"emailAddress": {"name": "Ashwin", "address": "ashwin@acquirenz.com"}}
        ]
        message["internetMessageHeaders"] = [
            {"name": "X-Original-To", "value": "Enterprise <enterprise@acquirenz.com>"}
        ]
        self.assertEqual(matching_aliases(message, ALIASES), ["enterprise@acquirenz.com"])

    def test_ignores_unrelated_message(self) -> None:
        message = base_message()
        message["toRecipients"] = [
            {"emailAddress": {"name": "Ashwin", "address": "ashwin@acquirenz.com"}}
        ]
        self.assertIsNone(normalize_outlook_message(message, ALIASES))

    def test_normalizes_relevant_message_without_modifying_source(self) -> None:
        message = base_message()
        message["ccRecipients"] = [
            {"emailAddress": {"name": "Enterprise", "address": "enterprise@acquirenz.com"}}
        ]
        normalized = normalize_outlook_message(message, ALIASES)
        self.assertIsNotNone(normalized)
        assert normalized is not None
        self.assertEqual(normalized["message_id"], "message-1")
        self.assertEqual(normalized["matched_aliases"], ["enterprise@acquirenz.com"])
        self.assertEqual(normalized["job_match_status"], "PENDING")
        self.assertFalse(normalized["is_deleted"])

    def test_converts_html_body_to_plain_text(self) -> None:
        self.assertEqual(clean_body("<p>Hello <strong>team</strong></p>", "html"), "Hello\nteam")


if __name__ == "__main__":
    unittest.main()
