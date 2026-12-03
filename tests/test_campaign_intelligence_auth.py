import unittest
from unittest.mock import patch

from api.auth import campaign_intelligence_allowed


class CampaignIntelligenceAuthTests(unittest.TestCase):
    @patch("api.auth.get_secret", return_value="")
    def test_default_pilot_users_are_allowed(self, _get_secret) -> None:
        self.assertTrue(campaign_intelligence_allowed({"username": "ashwin@acquirenz.com"}))
        self.assertTrue(campaign_intelligence_allowed({"username": "ZANE@ACQUIRENZ.COM"}))
        self.assertFalse(campaign_intelligence_allowed({"username": "someone@acquirenz.com"}))

    @patch("api.auth.get_secret", return_value="pilot@example.com, second@example.com")
    def test_configured_allowlist_replaces_defaults(self, _get_secret) -> None:
        self.assertTrue(campaign_intelligence_allowed({"username": "pilot@example.com"}))
        self.assertFalse(campaign_intelligence_allowed({"username": "ashwin@acquirenz.com"}))


if __name__ == "__main__":
    unittest.main()
