from __future__ import annotations

import unittest

from clean_barrel_index.ultrapure_index_ledger.service import UltrapureIndexLedgerService


class TestLedgerIdempotentAppend(unittest.TestCase):
    def test_same_idempotency_key_appends_once(self) -> None:
        ledger = UltrapureIndexLedgerService("ep-1", "cfg-1")
        kwargs = dict(
            event_kind="REINSPECTION_RELEASE",
            epoch_id="ep-1",
            epoch_version=2,
            config_hash="cfg-1",
            actor="lab",
            reason="WASH_REINSPECTION_CLEARANCE",
        )
        e1, created1 = ledger.append_idempotent_event(
            idempotency_key="REINSPECTION:RPT-1",
            payload={"report_id": "RPT-1", "tanker_id": "TK-1"},
            **kwargs,
        )
        # Simulate the client retrying after an assumed-failed first submit.
        e2, created2 = ledger.append_idempotent_event(
            idempotency_key="REINSPECTION:RPT-1",
            payload={"report_id": "RPT-1", "tanker_id": "TK-1"},
            **kwargs,
        )
        e3, created3 = ledger.append_idempotent_event(
            idempotency_key="REINSPECTION:RPT-2",
            payload={"report_id": "RPT-2", "tanker_id": "TK-1"},
            **kwargs,
        )

        self.assertTrue(created1)
        self.assertFalse(created2)
        self.assertTrue(created3)
        self.assertIs(e1, e2)
        self.assertEqual(len(ledger.entries()), 2)
        report = ledger.verify_chain()
        self.assertTrue(report.valid)
        self.assertEqual(report.total_entries, 2)

    def test_idempotency_index_rebuilt_after_load(self) -> None:
        ledger = UltrapureIndexLedgerService("ep-1", "cfg-1")
        entry, _ = ledger.append_idempotent_event(
            idempotency_key="REINSPECTION:RPT-9",
            event_kind="REINSPECTION_RELEASE",
            epoch_id="ep-1",
            epoch_version=2,
            config_hash="cfg-1",
            actor="lab",
            reason="WASH_REINSPECTION_CLEARANCE",
            payload={"idempotency_key": "REINSPECTION:RPT-9", "report_id": "RPT-9"},
        )
        reloaded = UltrapureIndexLedgerService("ep-1", "cfg-1")
        reloaded.load_entries([entry])
        again, created = reloaded.append_idempotent_event(
            idempotency_key="REINSPECTION:RPT-9",
            event_kind="REINSPECTION_RELEASE",
            epoch_id="ep-1",
            epoch_version=2,
            config_hash="cfg-1",
            actor="lab",
            reason="WASH_REINSPECTION_CLEARANCE",
            payload={"idempotency_key": "REINSPECTION:RPT-9", "report_id": "RPT-9"},
        )
        self.assertFalse(created)
        self.assertEqual(again.seq_no, entry.seq_no)
        self.assertEqual(len(reloaded.entries()), 1)


if __name__ == "__main__":
    unittest.main()
