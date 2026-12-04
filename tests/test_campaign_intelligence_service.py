import unittest

from api.campaign_intelligence_service import (
    action_candidate_from_claim,
    claim_identity,
    reconcile_claim_records,
)


class CampaignIntelligenceReconciliationTests(unittest.TestCase):
    def test_identity_normalizes_whitespace_and_case(self) -> None:
        left = {"job_number": "9081", "category": "DECISION", "summary": "Use completed  views"}
        right = {"job_number": "9081", "category": "decision", "summary": " use COMPLETED views "}
        self.assertEqual(claim_identity(left), claim_identity(right))

    def test_exact_observation_refreshes_existing_claim(self) -> None:
        existing = [{
            "claim_id": "claim-1",
            "job_number": "9081",
            "category": "TRACKING_REQUIREMENT",
            "summary": "Track completed views",
            "status": "VERIFIED",
        }]
        result = reconcile_claim_records(existing, [{
            "job_number": "9081",
            "category": "TRACKING_REQUIREMENT",
            "summary": "Track completed views",
        }])
        self.assertEqual(result["refresh"][0]["claim_id"], "claim-1")
        self.assertEqual(result["insert"], [])

    def test_changed_named_field_supersedes_current_claim(self) -> None:
        existing = [{
            "claim_id": "claim-old",
            "job_number": "9088",
            "category": "CHANGE",
            "field_name": "creative_copy",
            "summary": "Use the original copy",
            "status": "VERIFIED",
        }]
        result = reconcile_claim_records(existing, [{
            "job_number": "9088",
            "category": "CHANGE",
            "field_name": "creative_copy",
            "summary": "Use the revised copy",
        }])
        replacement = result["supersede"][0]["replacement"]
        self.assertEqual(replacement["supersedes_claim_id"], "claim-old")

    def test_verified_operational_claim_becomes_open_action(self) -> None:
        action = action_candidate_from_claim({
            "claim_id": "claim-action",
            "job_number": "9126",
            "category": "ACTION",
            "summary": "Update the Meta audience split",
            "status": "VERIFIED",
            "confidence": 0.96,
        })
        self.assertIsNotNone(action)
        assert action is not None
        self.assertEqual(action["status"], "OPEN")
        self.assertEqual(action["action_id"], "claim-claim-action")

    def test_uncertain_question_stays_behind_verification_gate(self) -> None:
        action = action_candidate_from_claim({
            "claim_id": "claim-question",
            "job_number": "9132",
            "category": "OPEN_QUESTION",
            "summary": "Confirm Drive access",
            "status": "NEEDS_VERIFICATION",
        })
        self.assertIsNotNone(action)
        assert action is not None
        self.assertEqual(action["status"], "NEEDS_VERIFICATION")

    def test_non_operational_knowledge_does_not_create_action(self) -> None:
        action = action_candidate_from_claim({
            "claim_id": "claim-objective",
            "job_number": "9081",
            "category": "CLIENT_OBJECTIVE",
            "summary": "Maximise completed video views",
            "status": "VERIFIED",
        })
        self.assertIsNone(action)

    def test_resolved_operational_claim_does_not_reopen_action(self) -> None:
        action = action_candidate_from_claim({
            "claim_id": "claim-old-deadline",
            "job_number": "9081",
            "category": "DEADLINE",
            "summary": "Send reporting by end of day",
            "status": "VERIFIED",
            "item_status": "RESOLVED",
        })
        self.assertIsNone(action)


if __name__ == "__main__":
    unittest.main()
