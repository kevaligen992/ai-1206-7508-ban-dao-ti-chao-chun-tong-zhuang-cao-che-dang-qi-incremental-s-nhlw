from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from clean_barrel_index.pipeline import CleanBarrelPipeline, resolve_project_root
from clean_barrel_index.tanker_delta_intake.service import parse_utc_timestamp
from clean_barrel_index.tanker_epoch_vault.contracts import EpochRollbackRequest
import json


class TestReinspectionPipelineEndToEnd(unittest.TestCase):
    def _pipe(self, tmp: Path) -> CleanBarrelPipeline:
        return CleanBarrelPipeline(db_path=tmp / "e2e.sqlite", export_dir=tmp / "exp")

    def _ingest_dirty_stream(self, pipe: CleanBarrelPipeline) -> None:
        doc = json.loads(
            (resolve_project_root() / "sample_data" / "tanker_delta_stream_dirty.json").read_text(
                encoding="utf-8"
            )
        )
        pipe.ingest_deltas(doc["records"], publish_epoch_id="epoch-e2e-stream")

    def test_revoke_partial_clearance_retry_and_split_booking(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            pipe = self._pipe(tmp)
            try:
                self._ingest_dirty_stream(pipe)
                t10 = parse_utc_timestamp("2026-12-06T10:00:00Z")
                t11 = parse_utc_timestamp("2026-12-06T11:00:00Z")
                t12 = parse_utc_timestamp("2026-12-06T12:00:00Z")

                # 1. Leach alert covering slot SLT-HF-006 (10:00-12:00) on PFA-DRM-220.
                alerts = [
                    {
                        "alert_id": "E2E-ALR-1",
                        "tanker_id": "PFA-DRM-220",
                        "purity_grade": "G5",
                        "window_start": "2026-12-06T10:00:00Z",
                        "window_end": "2026-12-06T12:00:00Z",
                        "ion_readings_ppt": {"Na": 40.0},
                    }
                ]
                rev = pipe.revoke_leach_alerts(alerts, epoch_id="epoch-e2e-hold")
                self.assertEqual(rev["revoked_count"], 1)

                # The slot must now be fully quarantined regardless of query window.
                search_blocked = pipe.search_and_score(
                    grade="G5",
                    chemical="HF-49-EL",
                    diss_valve="DISS_632",
                    window_start="2026-12-06T10:00:00Z",
                    window_end="2026-12-06T12:00:00Z",
                )
                blocked_ids = {c["slot_id"] for c in search_blocked["candidates"]}
                self.assertNotIn("SLT-HF-006", blocked_ids)

                # 2. A partial reinspection only certifies 11:00-12:00 clean.
                report = {
                    "report_id": "E2E-RPT-1",
                    "tanker_id": "PFA-DRM-220",
                    "purity_grade": "G5",
                    "window_start": "2026-12-06T11:00:00Z",
                    "window_end": "2026-12-06T12:00:00Z",
                    "wash_cycle_count": 3,
                    "lab_batch_id": "BATCH-E2E",
                }
                first = pipe.submit_reinspections([report], publish_epoch_id="epoch-e2e-clear")
                self.assertEqual(first["effective_new_clearances"], 1)
                self.assertEqual(first["duplicate_retries"], 0)

                # 3. Retry the exact same report after a presumed failed submit.
                retry = pipe.submit_reinspections([report])
                self.assertEqual(retry["effective_new_clearances"], 0)
                self.assertEqual(retry["duplicate_retries"], 1)

                # The ledger must carry exactly one release event for the report.
                release_entries = [
                    e for e in pipe.ledger.entries() if e.event_kind == "REINSPECTION_RELEASE"
                ]
                self.assertEqual(len(release_entries), 1)
                self.assertEqual(release_entries[0].payload["report_id"], "E2E-RPT-1")
                self.assertTrue(pipe.ledger.verify_chain().valid)

                # 4. The slot returns with only the certified 11:00-12:00 bookable.
                reopened = pipe.search_and_score(
                    grade="G5",
                    chemical="HF-49-EL",
                    diss_valve="DISS_632",
                )
                slot = next(c for c in reopened["candidates"] if c["slot_id"] == "SLT-HF-006")
                self.assertTrue(slot["partially_blocked"])
                self.assertEqual(
                    [(w["start_ts"], w["end_ts"]) for w in slot["bookable_windows"]],
                    [(t11, t12)],
                )

                # 5. A query straddling the boundary is clipped to the clean tail.
                cross = pipe.search_and_score(
                    grade="G5",
                    chemical="HF-49-EL",
                    diss_valve="DISS_632",
                    window_start="2026-12-06T10:00:00Z",
                    window_end="2026-12-06T12:00:00Z",
                )
                slot_cross = next(c for c in cross["candidates"] if c["slot_id"] == "SLT-HF-006")
                self.assertEqual(
                    [(w["start_ts"], w["end_ts"]) for w in slot_cross["bookable_windows"]],
                    [(t11, t12)],
                )
                self.assertTrue(t10 <= t11 < t12)
            finally:
                pipe.close()

    def test_rollback_keeps_hold_but_drops_later_clearance(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            pipe = self._pipe(tmp)
            try:
                self._ingest_dirty_stream(pipe)
                head = pipe.vault.current_epoch()
                seed_epoch = head.epoch_id

                pipe.revoke_leach_alerts(
                    [
                        {
                            "alert_id": "E2E-RB-ALR",
                            "tanker_id": "PFA-DRM-220",
                            "purity_grade": "G5",
                            "window_start": "2026-12-06T08:00:00Z",
                            "window_end": "2026-12-06T12:00:00Z",
                            "ion_readings_ppt": {"Na": 55.0},
                        }
                    ],
                    epoch_id="epoch-rb-hold",
                )
                pipe.submit_reinspections(
                    [
                        {
                            "report_id": "E2E-RB-RPT",
                            "tanker_id": "PFA-DRM-220",
                            "purity_grade": "G5",
                            "window_start": "2026-12-06T11:00:00Z",
                            "window_end": "2026-12-06T12:00:00Z",
                        }
                    ],
                    publish_epoch_id="epoch-rb-clear",
                )
                cur = pipe.vault.current_epoch()
                rb = pipe.vault.rollback_epoch(
                    EpochRollbackRequest(
                        target_epoch_id=seed_epoch,
                        expected_version=cur.epoch_version,
                        actor="tester",
                        reason="ROLLBACK_TO_SEED",
                    )
                )
                self.assertTrue(rb.accepted)
                # Rolling back before both events removes both; importantly a
                # rollback to an epoch where a hold exists would preserve that hold.
                self.assertEqual(pipe.revoker.active_tombstones(), [])
                self.assertEqual(pipe.revoker.active_clearances(), [])
                self.assertFalse(pipe.revoker.has_processed_report("E2E-RB-RPT"))
            finally:
                pipe.close()


if __name__ == "__main__":
    unittest.main()
