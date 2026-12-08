from __future__ import annotations

import unittest

from clean_barrel_index.leach_abort_revoker.contracts import (
    LeachExceedanceAlert,
    ReinspectionSubmission,
)
from clean_barrel_index.leach_abort_revoker.service import LeachAbortRevokerService
from clean_barrel_index.tanker_delta_intake.service import parse_utc_timestamp


class TestReinspectionClearance(unittest.TestCase):
    def _revoker_with_hold(self) -> tuple[LeachAbortRevokerService, str]:
        t08 = parse_utc_timestamp("2026-12-06T08:00:00Z")
        t12 = parse_utc_timestamp("2026-12-06T12:00:00Z")
        rev = LeachAbortRevokerService(initial_epoch="ep-1")
        rev.evaluate_alert(
            LeachExceedanceAlert(
                alert_id="ALR-HOLD",
                tanker_id="TK-1",
                purity_tier="SEMI_G5_10PPT",
                start_ts=t08,
                end_ts=t12,
                ion_readings_ppt={"Na": 25.0},
            )
        )
        return rev, "TK-1"

    def test_unwashed_hold_blocks_full_slot_even_without_query_window(self) -> None:
        # Req 1: the hold on the slot's own window is what blocks, independent of
        # any query time range.
        rev, tanker = self._revoker_with_hold()
        t08 = parse_utc_timestamp("2026-12-06T08:00:00Z")
        t12 = parse_utc_timestamp("2026-12-06T12:00:00Z")
        self.assertEqual(rev.bookable_windows(tanker, t08, t12), [])

        # A query that "dodges" into a sub-range still sees zero bookable time.
        t09 = parse_utc_timestamp("2026-12-06T09:00:00Z")
        t10 = parse_utc_timestamp("2026-12-06T10:00:00Z")
        self.assertEqual(rev.bookable_windows(tanker, t08, t12, query_start_ts=t09, query_end_ts=t10), [])

    def test_partial_clearance_reopens_only_certified_window(self) -> None:
        # Req 4: a rinse/reinspection only certifies part of the slot clean; the
        # whole slot must not be re-enabled.
        rev, tanker = self._revoker_with_hold()
        t08 = parse_utc_timestamp("2026-12-06T08:00:00Z")
        t10 = parse_utc_timestamp("2026-12-06T10:00:00Z")
        t11 = parse_utc_timestamp("2026-12-06T11:00:00Z")
        t12 = parse_utc_timestamp("2026-12-06T12:00:00Z")

        result = rev.submit_reinspection(
            ReinspectionSubmission(
                report_id="RPT-PART-1",
                tanker_id=tanker,
                purity_tier="SEMI_G5_10PPT",
                start_ts=t10,
                end_ts=t11,
                wash_cycle_count=2,
                lab_batch_id="BATCH-1",
            )
        )
        self.assertTrue(result.accepted)
        self.assertFalse(result.duplicate)

        windows = rev.bookable_windows(tanker, t08, t12)
        # Slot spans 08:00-12:00; hold covers all of it; only 10:00-11:00 certified.
        self.assertEqual([(w.start_ts, w.end_ts) for w in windows], [(t10, t11)])

    def test_cross_boundary_slot_is_split_by_system_ruling(self) -> None:
        # Req 6: one slot straddling the reinspection boundary yields the exact
        # bookable segment rather than an all-or-nothing answer.
        rev, tanker = self._revoker_with_hold()
        t08 = parse_utc_timestamp("2026-12-06T08:00:00Z")
        t09 = parse_utc_timestamp("2026-12-06T09:00:00Z")
        t10 = parse_utc_timestamp("2026-12-06T10:00:00Z")
        t11 = parse_utc_timestamp("2026-12-06T11:00:00Z")
        t12 = parse_utc_timestamp("2026-12-06T12:00:00Z")
        # Certify clean only from 11:00 onward.
        rev.submit_reinspection(
            ReinspectionSubmission(
                report_id="RPT-TAIL",
                tanker_id=tanker,
                purity_tier="SEMI_G5_10PPT",
                start_ts=t11,
                end_ts=t12,
            )
        )
        windows = rev.bookable_windows(tanker, t08, t12)
        self.assertEqual([(w.start_ts, w.end_ts) for w in windows], [(t11, t12)])

        # A query for the pre-boundary morning returns nothing; a query across the
        # boundary is clipped to the certified tail.
        self.assertEqual(rev.bookable_windows(tanker, t08, t12, query_start_ts=t08, query_end_ts=t10), [])
        cross = rev.bookable_windows(tanker, t08, t12, query_start_ts=t09, query_end_ts=t12)
        self.assertEqual([(w.start_ts, w.end_ts) for w in cross], [(t11, t12)])

    def test_duplicate_report_retry_is_idempotent(self) -> None:
        # Req 3: retrying the same failed report submission never creates a second
        # effective release.
        rev, tanker = self._revoker_with_hold()
        t10 = parse_utc_timestamp("2026-12-06T10:00:00Z")
        t11 = parse_utc_timestamp("2026-12-06T11:00:00Z")
        sub = ReinspectionSubmission(
            report_id="RPT-DUP",
            tanker_id=tanker,
            purity_tier="SEMI_G5_10PPT",
            start_ts=t10,
            end_ts=t11,
        )
        first = rev.submit_reinspection(sub)
        second = rev.submit_reinspection(sub)
        third = rev.submit_reinspection(sub)

        self.assertFalse(first.duplicate)
        self.assertTrue(second.duplicate)
        self.assertTrue(third.duplicate)
        self.assertEqual(second.clearance, first.clearance)
        self.assertEqual(len(rev.active_clearances()), 1)
        self.assertTrue(rev.has_processed_report("RPT-DUP"))

    def test_clearance_outside_hold_does_not_block_unheld_region(self) -> None:
        # Hold 08:00-10:00, slot 08:00-12:00; clearance certifies 09:00-10:00.
        t08 = parse_utc_timestamp("2026-12-06T08:00:00Z")
        t09 = parse_utc_timestamp("2026-12-06T09:00:00Z")
        t10 = parse_utc_timestamp("2026-12-06T10:00:00Z")
        t12 = parse_utc_timestamp("2026-12-06T12:00:00Z")
        rev = LeachAbortRevokerService()
        rev.evaluate_alert(
            LeachExceedanceAlert(
                alert_id="ALR-P",
                tanker_id="TK-2",
                purity_tier="SEMI_G5_10PPT",
                start_ts=t08,
                end_ts=t10,
                ion_readings_ppt={"Na": 20.0},
            )
        )
        # Before any clearance the whole slot is quarantined, even beyond the hold.
        self.assertEqual(rev.bookable_windows("TK-2", t08, t12), [])

        rev.submit_reinspection(
            ReinspectionSubmission(
                report_id="RPT-2",
                tanker_id="TK-2",
                purity_tier="SEMI_G5_10PPT",
                start_ts=t09,
                end_ts=t10,
            )
        )
        windows = rev.bookable_windows("TK-2", t08, t12)
        # Only the certified-clean intersection with the hold (09:00-10:00) reopens;
        # 08:00-09:00 stays held and 10:00-12:00 stays quarantined pending clearance.
        self.assertEqual(
            [(w.start_ts, w.end_ts) for w in windows],
            [(t09, t10)],
        )

    def test_invalid_reinspection_window_rejected(self) -> None:
        rev = LeachAbortRevokerService()
        with self.assertRaises(ValueError):
            rev.submit_reinspection(
                ReinspectionSubmission(
                    report_id="RPT-BAD",
                    tanker_id="TK-3",
                    purity_tier="SEMI_G5_10PPT",
                    start_ts=1000,
                    end_ts=900,
                )
            )

    def test_snapshot_rollback_restores_tombstones_and_clearances(self) -> None:
        # Req 2: state that remains effective at the target epoch must survive a
        # rollback; newer state introduced after it is dropped.
        t08 = parse_utc_timestamp("2026-12-06T08:00:00Z")
        t10 = parse_utc_timestamp("2026-12-06T10:00:00Z")
        t12 = parse_utc_timestamp("2026-12-06T12:00:00Z")
        rev = LeachAbortRevokerService(initial_epoch="ep-base")
        rev.capture_snapshot("ep-base")

        rev.evaluate_alert(
            LeachExceedanceAlert(
                alert_id="ALR-RB",
                tanker_id="TK-9",
                purity_tier="SEMI_G5_10PPT",
                start_ts=t08,
                end_ts=t12,
                ion_readings_ppt={"Fe": 30.0},
            ),
            epoch_id="ep-hold",
        )
        rev.capture_snapshot("ep-hold")
        self.assertEqual(rev.bookable_windows("TK-9", t08, t12), [])

        # A clearance effective in ep-hold must remain effective after rollback to ep-hold.
        rev.submit_reinspection(
            ReinspectionSubmission(
                report_id="RPT-KEPT",
                tanker_id="TK-9",
                purity_tier="SEMI_G5_10PPT",
                start_ts=t10,
                end_ts=t12,
            ),
            epoch_id="ep-hold",
        )
        rev.capture_snapshot("ep-hold")

        # Then a later, separate clearance in a newer epoch.
        rev.submit_reinspection(
            ReinspectionSubmission(
                report_id="RPT-LATER",
                tanker_id="TK-9",
                purity_tier="SEMI_G5_10PPT",
                start_ts=t08,
                end_ts=t10,
            ),
            epoch_id="ep-later",
        )
        rev.capture_snapshot("ep-later")
        self.assertEqual(
            [(w.start_ts, w.end_ts) for w in rev.bookable_windows("TK-9", t08, t12)],
            [(t08, t10), (t10, t12)],
        )

        rev.restore_snapshot("ep-hold")
        # The ep-hold clearance (10:00-12:00) survives; the later one is gone.
        self.assertEqual(
            [(w.start_ts, w.end_ts) for w in rev.bookable_windows("TK-9", t08, t12)],
            [(t10, t12)],
        )
        self.assertTrue(rev.has_processed_report("RPT-KEPT"))
        self.assertFalse(rev.has_processed_report("RPT-LATER"))

if __name__ == "__main__":
    unittest.main()
