import unittest
from unittest.mock import patch

from scripts import run_campaign_alert_chain as chain


class CampaignAlertChainTests(unittest.TestCase):
    def test_alert_runs_only_after_successful_sync(self):
        with patch.object(chain, "run_sync", return_value={"status": "ok"}) as sync, patch.object(
            chain, "result_json", return_value="{}"
        ), patch.object(chain, "run_campaign_alert", return_value=0) as alert, patch.dict(
            chain.os.environ, {}, clear=True
        ):
            self.assertEqual(chain.main(), 0)

        sync.assert_called_once_with(dry_run=False)
        alert.assert_called_once_with()

    def test_sync_failure_prevents_alert(self):
        with patch.object(chain, "run_sync", side_effect=RuntimeError("sync failed")), patch.object(
            chain, "run_campaign_alert"
        ) as alert:
            with self.assertRaisesRegex(RuntimeError, "sync failed"):
                chain.main()

        alert.assert_not_called()
