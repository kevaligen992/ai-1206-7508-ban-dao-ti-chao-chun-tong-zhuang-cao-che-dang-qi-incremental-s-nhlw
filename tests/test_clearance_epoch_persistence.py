from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from clean_barrel_index.fill_berth_search.contracts import BerthSearchQuery
from clean_barrel_index.fill_berth_search.service import FillBerthSearchService
from clean_barrel_index.leach_abort_revoker.contracts import (
    LeachExceedanceAlert,
    ReinspectionSubmission,
)
from clean_barrel_index.leach_abort_revoker.service import LeachAbortRevokerService
from clean_barrel_index.ppt_grade_slot_idx.service import PptGradeSlotIndexService
from clean_barrel_index.tanker_delta_intake.contracts import NormalizedTankerSlot
from clean_barrel_index.tanker_delta_intake.service import parse_utc_timestamp
from clean_barrel_index.tanker_epoch_vault.contracts import (
    EpochRollbackRequest,
    EpochSwitchRequest,
)
from clean_barrel_index.tanker_epoch_vault.service import TankerEpochVaultService
from clean_barrel_index.tanker_wal_store import TankerWalStore
from clean_barrel_index.ultrapure_index_ledger.service import UltrapureIndexLedgerService


def _slot(slot_id: str, tanker_id: str) -> NormalizedTankerSlot:
    return NormalizedTankerSlot(
        slot_id=slot_id,
        tanker_id=tanker_id,
        container_type="ISO_TANK_20KL",
        chemical_service="EL_HF",
        purity_tier="SEMI_G5_10PPT",
        purity_rank=4,
        diss_valve="DISS_632",
        berth_hub="FAB12-BAY-A1",
        start_ts=parse_utc_timestamp("2026-12-06T08:00:00Z"),
        end_ts=parse_utc_timestamp("2026-12-06T12:00:00Z"),
        single_ion_ppt=4.0,
        total_ions_ppt=12.0,
        n2_blanket_kpa=40.0,
        dew_point_c=-70.0,
        particle_005um=5,
        capacity_liters=20000,
        cycle_count=10,
        telemetry_tags=("n2_blanket_ok",),
        delta_seq=1,
    )


class TestClearanceEpochPersistence(unittest.TestCase):
    def _build(self, db_path: str | Path):
        wal = TankerWalStore(db_path, initial_epoch="epoch-000", initial_config_hash="init")
        idx = PptGradeSlotIndexService("epoch-000", "init")
        rev = LeachAbortRevokerService(initial_epoch="epoch-000")
        search = FillBerthSearchService(idx, rev, "epoch-000", "init")
        ledger = UltrapureIndexLedgerService("epoch-000", "init")
        vault = TankerEpochVaultService(
            wal_store=wal,
            index_service=idx,
            revoker_service=rev,
            search_service=search,
            ledger_service=ledger,
            policy={"rrf_k": 60},
        )
        return wal, idx, rev, search, ledger, vault

    def test_hold_and_clearance_survive_epoch_switch_and_rollback_on_disk(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_file = Path(tmp) / "vault.sqlite"
            wal, idx, rev, search, ledger, vault = self._build(db_file)
            t08 = parse_utc_timestamp("2026-12-06T08:00:00Z")
            t10 = parse_utc_timestamp("2026-12-06T10:00:00Z")
            t12 = parse_utc_timestamp("2026-12-06T12:00:00Z")
            try:
                idx.stage_delta_slots([_slot("S1", "TK-1")])
                ep0 = vault.advance_epoch(EpochSwitchRequest("epoch-base", expected_version=1))
                self.assertTrue(ep0.accepted)

                rev.evaluate_alert(
                    LeachExceedanceAlert(
                        alert_id="ALR-DB",
                        tanker_id="TK-1",
                        purity_tier="SEMI_G5_10PPT",
                        start_ts=t08,
                        end_ts=t12,
                        ion_readings_ppt={"Na": 50.0},
                    )
                )
                ep1 = vault.advance_epoch(
                    EpochSwitchRequest("epoch-hold", expected_version=ep0.epoch.epoch_version)
                )
                self.assertTrue(ep1.accepted)

                rev.submit_reinspection(
                    ReinspectionSubmission(
                        report_id="RPT-DB",
                        tanker_id="TK-1",
                        purity_tier="SEMI_G5_10PPT",
                        start_ts=t10,
                        end_ts=t12,
                    )
                )
                ep2 = vault.advance_epoch(
                    EpochSwitchRequest("epoch-clear", expected_version=ep1.epoch.epoch_version)
                )
                self.assertTrue(ep2.accepted)

                res = search.search(BerthSearchQuery("SEMI_G5_10PPT", "EL_HF", "DISS_632"))
                s1 = next(c for c in res.candidates if c.slot_id == "S1")
                self.assertEqual(
                    [(w.start_ts, w.end_ts) for w in s1.bookable_windows],
                    [(t10, t12)],
                )
                wal.close()

                # Reopen from disk: the WAL snapshot must carry both hold and clearance.
                _, idx2, rev2, search2, _, vault2 = self._build(db_file)
                head = vault2.current_epoch()
                self.assertEqual(head.epoch_id, "epoch-clear")

                # Rebuild the in-memory segment history (the inverted index is a
                # write-on-merge structure) before asking for the hold-epoch view.
                idx2.stage_delta_slots([_slot("S1", "TK-1")])
                idx2.merge_segments_atomic("epoch-hold", head.config_hash)

                # Roll back to the hold epoch: the clearance did not exist there, so
                # the slot becomes fully blocked again; the hold (still effective)
                # must not disappear.
                rb = vault2.rollback_epoch(
                    EpochRollbackRequest("epoch-hold", expected_version=head.epoch_version)
                )
                self.assertTrue(rb.accepted)
                self.assertEqual(len(rev2.active_clearances()), 0)
                self.assertEqual(len(rev2.active_tombstones()), 1)
                res2 = search2.search(BerthSearchQuery("SEMI_G5_10PPT", "EL_HF", "DISS_632"))
                self.assertEqual(res2.candidates, [])
                self.assertIn("S1", res2.revoked_filtered_ids)
                vault2._wal.close()
            finally:
                try:
                    wal.close()
                except Exception:
                    pass


if __name__ == "__main__":
    unittest.main()
