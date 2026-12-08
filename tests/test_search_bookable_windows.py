from __future__ import annotations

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


def _build() -> tuple[PptGradeSlotIndexService, LeachAbortRevokerService, FillBerthSearchService]:
    idx = PptGradeSlotIndexService("ep-1", "cfg-1")
    idx.stage_delta_slots([_slot("S1", "TK-1"), _slot("S2", "TK-2")])
    idx.merge_segments_atomic("ep-1", "cfg-1")
    rev = LeachAbortRevokerService(initial_epoch="ep-1")
    search = FillBerthSearchService(idx, rev, initial_epoch="ep-1", initial_config_hash="cfg-1")
    return idx, rev, search


def _query(start: str | None = None, end: str | None = None) -> BerthSearchQuery:
    return BerthSearchQuery(
        purity_tier="SEMI_G5_10PPT",
        chemical_service="EL_HF",
        diss_valve="DISS_632",
        window_start_ts=parse_utc_timestamp(start) if start else None,
        window_end_ts=parse_utc_timestamp(end) if end else None,
    )


class TestSearchBookableAdjudication(unittest.TestCase):
    def test_query_window_cannot_dodge_earlier_leach_hold(self) -> None:
        # Req 1: a hold on the slot's own window filters the slot even when the
        # query time range narrowly avoids the hold.
        _, rev, search = _build()
        t08 = parse_utc_timestamp("2026-12-06T08:00:00Z")
        t09 = parse_utc_timestamp("2026-12-06T09:00:00Z")
        t12 = parse_utc_timestamp("2026-12-06T12:00:00Z")
        rev.evaluate_alert(
            LeachExceedanceAlert(
                alert_id="ALR-1",
                tanker_id="TK-1",
                purity_tier="SEMI_G5_10PPT",
                start_ts=t08,
                end_ts=t09,
                ion_readings_ppt={"Na": 40.0},
            )
        )

        # Query entirely after the hold window: the slot is still under a
        # pre-wash contamination history and must not slip back as fully clean.
        res = search.search(
            _query("2026-12-06T10:00:00Z", "2026-12-06T12:00:00Z")
        )
        ids = [c.slot_id for c in res.candidates]
        self.assertNotIn("S1", ids)
        self.assertIn("S1", res.revoked_filtered_ids)
        # The unaffected tanker remains available.
        self.assertIn("S2", ids)

        # A broad query over the whole slot window also filters it.
        broad = search.search(_query("2026-12-06T08:00:00Z", "2026-12-06T12:00:00Z"))
        self.assertNotIn("S1", [c.slot_id for c in broad.candidates])
        self.assertTrue(t08 <= t12)

    def test_partial_clearance_keeps_later_fill_order_bookable(self) -> None:
        # Req 4 + 5: the slot is not wholly disabled; after a partial clearance
        # the later certified segment is offered with an explicit bookable window.
        _, rev, search = _build()
        t08 = parse_utc_timestamp("2026-12-06T08:00:00Z")
        t12 = parse_utc_timestamp("2026-12-06T12:00:00Z")
        t10 = parse_utc_timestamp("2026-12-06T10:00:00Z")
        t11 = parse_utc_timestamp("2026-12-06T11:00:00Z")
        rev.evaluate_alert(
            LeachExceedanceAlert(
                alert_id="ALR-2",
                tanker_id="TK-1",
                purity_tier="SEMI_G5_10PPT",
                start_ts=t08,
                end_ts=t12,
                ion_readings_ppt={"Na": 40.0},
            )
        )
        rev.submit_reinspection(
            ReinspectionSubmission(
                report_id="RPT-S1",
                tanker_id="TK-1",
                purity_tier="SEMI_G5_10PPT",
                start_ts=t10,
                end_ts=t11,
            )
        )
        res = search.search(_query())
        s1 = next(c for c in res.candidates if c.slot_id == "S1")
        self.assertTrue(s1.partially_blocked)
        self.assertEqual(
            [(w.start_ts, w.end_ts) for w in s1.bookable_windows],
            [(t10, t11)],
        )

    def test_cross_boundary_query_clipped_to_certified_segment(self) -> None:
        # Req 6: a query straddling the reinspection boundary returns only the
        # clean tail as the system-adjudicated bookable window.
        _, rev, search = _build()
        t08 = parse_utc_timestamp("2026-12-06T08:00:00Z")
        t12 = parse_utc_timestamp("2026-12-06T12:00:00Z")
        t11 = parse_utc_timestamp("2026-12-06T11:00:00Z")
        rev.evaluate_alert(
            LeachExceedanceAlert(
                alert_id="ALR-3",
                tanker_id="TK-1",
                purity_tier="SEMI_G5_10PPT",
                start_ts=t08,
                end_ts=t12,
                ion_readings_ppt={"Na": 40.0},
            )
        )
        rev.submit_reinspection(
            ReinspectionSubmission(
                report_id="RPT-S2",
                tanker_id="TK-1",
                purity_tier="SEMI_G5_10PPT",
                start_ts=t11,
                end_ts=t12,
            )
        )
        res = search.search(_query("2026-12-06T09:00:00Z", "2026-12-06T12:00:00Z"))
        s1 = next(c for c in res.candidates if c.slot_id == "S1")
        self.assertEqual(
            [(w.start_ts, w.end_ts) for w in s1.bookable_windows],
            [(t11, t12)],
        )

    def test_clean_slot_reports_full_bookable_window(self) -> None:
        _, _, search = _build()
        t08 = parse_utc_timestamp("2026-12-06T08:00:00Z")
        t12 = parse_utc_timestamp("2026-12-06T12:00:00Z")
        res = search.search(_query())
        s2 = next(c for c in res.candidates if c.slot_id == "S2")
        self.assertFalse(s2.partially_blocked)
        self.assertEqual(
            [(w.start_ts, w.end_ts) for w in s2.bookable_windows],
            [(t08, t12)],
        )


if __name__ == "__main__":
    unittest.main()
