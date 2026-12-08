from __future__ import annotations

import hashlib
import json
import threading
from typing import Any

from clean_barrel_index.leach_abort_revoker.contracts import (
    DEFAULT_TIER_THRESHOLDS_PPT,
    BookableWindow,
    LeachExceedanceAlert,
    ReinspectionClearance,
    ReinspectionSubmission,
    ReinspectionSubmissionResult,
    RevocationTombstone,
    RevokerSnapshot,
    WindowCheckResult,
)
from clean_barrel_index.tanker_delta_intake.service import parse_utc_timestamp


def half_open_windows_overlap(start_a: int, end_a: int, start_b: int, end_b: int) -> bool:
    """Strict UTC half-open [start, end) overlap predicate: adjacent boundaries never overlap."""
    if start_a >= end_a or start_b >= end_b:
        return False
    return start_a < end_b and start_b < end_a


def _merge_half_open(windows: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Merge strictly overlapping half-open windows; touching boundaries stay separate."""
    if not windows:
        return []
    ordered = sorted(windows)
    merged: list[list[int]] = [list(ordered[0])]
    for start, end in ordered[1:]:
        if start < merged[-1][1]:
            if end > merged[-1][1]:
                merged[-1][1] = end
        else:
            merged.append([start, end])
    return [(start, end) for start, end in merged]


def _intersect_half_open(
    left: list[tuple[int, int]],
    right: list[tuple[int, int]],
) -> list[tuple[int, int]]:
    """Intersect two sorted, disjoint half-open window lists."""
    result: list[tuple[int, int]] = []
    i = j = 0
    while i < len(left) and j < len(right):
        left_start, left_end = left[i]
        right_start, right_end = right[j]
        start = max(left_start, right_start)
        end = min(left_end, right_end)
        if start < end:
            result.append((start, end))
        if left_end <= right_end:
            i += 1
        else:
            j += 1
    return result


class LeachAbortRevokerService:
    """Manages trace-metal leaching tombstones, reinspection clearances and epoch snapshots."""

    def __init__(
        self,
        tier_thresholds: dict[str, dict[str, float]] | None = None,
        initial_epoch: str = "epoch-000",
    ) -> None:
        self._lock = threading.RLock()
        self._thresholds = {
            k: dict(v) for k, v in (tier_thresholds or DEFAULT_TIER_THRESHOLDS_PPT).items()
        }
        self._active_epoch = initial_epoch
        self._tombstones: dict[str, list[RevocationTombstone]] = {}
        self._clearances: dict[str, list[ReinspectionClearance]] = {}
        self._seen_report_ids: dict[str, str] = {}
        self._snapshots: dict[str, RevokerSnapshot] = {
            initial_epoch: RevokerSnapshot(epoch_id=initial_epoch)
        }

    # ------------------------------------------------------------------ alerts
    def evaluate_alert(
        self,
        alert: LeachExceedanceAlert,
        *,
        epoch_id: str | None = None,
        force_revoke: bool = False,
    ) -> RevocationTombstone | None:
        if alert.start_ts >= alert.end_ts:
            raise ValueError(
                f"INVALID_PURGE_WINDOW: start_ts ({alert.start_ts}) must be strictly less than end_ts ({alert.end_ts})"
            )
        limits = self._thresholds.get(alert.purity_tier)
        if limits is None:
            raise ValueError(f"UNKNOWN_PURITY_TIER: {alert.purity_tier}")

        max_single = alert.max_single_ion_ppt
        total_ions = alert.total_ions_ppt
        exceeded_single = max_single > limits["max_single_ion_ppt"]
        exceeded_total = total_ions > limits["max_total_ions_ppt"]
        exceeded_particle = float(alert.particle_005um) > limits["max_particle_005um"]

        if not (force_revoke or exceeded_single or exceeded_total or exceeded_particle):
            return None

        if exceeded_single or exceeded_total:
            reason = alert.reason_code or "TRACE_METAL_LEACH_EXCEEDED"
        elif exceeded_particle:
            reason = "PARTICLE_EXCURSION"
        else:
            reason = alert.reason_code or "MANUAL_VALVE_ISOLATION"

        with self._lock:
            target_epoch = epoch_id or self._active_epoch
            tombstone_id = hashlib.sha256(
                f"{alert.alert_id}|{alert.tanker_id}|{alert.start_ts}|{alert.end_ts}|{target_epoch}".encode("utf-8")
            ).hexdigest()[:16]
            stone = RevocationTombstone(
                tombstone_id=tombstone_id,
                alert_id=alert.alert_id,
                tanker_id=alert.tanker_id,
                purity_tier=alert.purity_tier,
                start_ts=alert.start_ts,
                end_ts=alert.end_ts,
                max_ion_ppt=round(max_single, 6),
                total_ions_ppt=round(total_ions, 6),
                reason_code=reason,
                epoch_id=target_epoch,
            )
            bucket = self._tombstones.setdefault(alert.tanker_id, [])
            if not any(existing.tombstone_id == stone.tombstone_id for existing in bucket):
                bucket.append(stone)
                bucket.sort(key=lambda t: (t.start_ts, t.end_ts, t.tombstone_id))
            return stone

    def evaluate_raw_alert(
        self,
        raw: dict[str, Any],
        *,
        canonical_tier: str,
        epoch_id: str | None = None,
        force_revoke: bool = False,
    ) -> RevocationTombstone | None:
        start_ts = parse_utc_timestamp(str(raw["window_start"]))
        end_ts = parse_utc_timestamp(str(raw["window_end"]))
        readings = {str(k): float(v) for k, v in (raw.get("ion_readings_ppt") or {}).items()}
        alert = LeachExceedanceAlert(
            alert_id=str(raw.get("alert_id", "ALR-ANON")).strip(),
            tanker_id=str(raw["tanker_id"]).strip(),
            purity_tier=canonical_tier,
            start_ts=start_ts,
            end_ts=end_ts,
            ion_readings_ppt=readings,
            particle_005um=int(raw.get("particle_005um", 0)),
            reason_code=str(raw.get("reason_code", "TRACE_METAL_LEACH_EXCEEDED")).strip(),
        )
        return self.evaluate_alert(alert, epoch_id=epoch_id, force_revoke=force_revoke)

    def check_window(self, tanker_id: str, start_ts: int, end_ts: int) -> WindowCheckResult:
        if start_ts >= end_ts:
            raise ValueError(f"INVALID_FILL_WINDOW: {start_ts} >= {end_ts}")
        with self._lock:
            stones = self._tombstones.get(tanker_id, [])
            matched = tuple(
                stone
                for stone in stones
                if half_open_windows_overlap(stone.start_ts, stone.end_ts, start_ts, end_ts)
            )
            reasons = tuple(sorted({stone.reason_code for stone in matched}))
            return WindowCheckResult(
                tanker_id=tanker_id,
                query_start_ts=start_ts,
                query_end_ts=end_ts,
                revoked=bool(matched),
                matched_tombstones=matched,
                reason_codes=reasons,
            )

    # ---------------------------------------------------------- reinspections
    def submit_reinspection(
        self,
        submission: ReinspectionSubmission,
        *,
        epoch_id: str | None = None,
    ) -> ReinspectionSubmissionResult:
        if not submission.report_id.strip():
            raise ValueError("INVALID_REINSPECTION_REPORT: report_id must be non-empty")
        if not submission.tanker_id.strip():
            raise ValueError("INVALID_REINSPECTION_REPORT: tanker_id must be non-empty")
        if submission.start_ts >= submission.end_ts:
            raise ValueError(
                f"INVALID_REINSPECTION_WINDOW: start_ts ({submission.start_ts}) "
                f"must be strictly less than end_ts ({submission.end_ts})"
            )

        with self._lock:
            # Idempotency: a retried report (same report_id, including after a failed
            # submit/network retry) returns the already-effective clearance and never
            # books a second release.
            duplicate_id = self._seen_report_ids.get(submission.report_id)
            if duplicate_id is not None:
                existing = self._find_clearance(duplicate_id)
                return ReinspectionSubmissionResult(
                    accepted=True,
                    duplicate=True,
                    status_code="REINSPECTION_DUPLICATE_IGNORED",
                    clearance=existing,
                    detail=f"report_id={submission.report_id} already effective as {duplicate_id}",
                )

            target_epoch = epoch_id or self._active_epoch
            clearance_id = hashlib.sha256(
                (
                    f"{submission.report_id}|{submission.tanker_id}|"
                    f"{submission.start_ts}|{submission.end_ts}|{target_epoch}"
                ).encode("utf-8")
            ).hexdigest()[:16]
            clearance = ReinspectionClearance(
                clearance_id=clearance_id,
                report_id=submission.report_id,
                tanker_id=submission.tanker_id,
                purity_tier=submission.purity_tier,
                start_ts=submission.start_ts,
                end_ts=submission.end_ts,
                wash_cycle_count=submission.wash_cycle_count,
                lab_batch_id=submission.lab_batch_id,
                reason_code=submission.reason_code,
                epoch_id=target_epoch,
            )
            bucket = self._clearances.setdefault(submission.tanker_id, [])
            bucket.append(clearance)
            bucket.sort(key=lambda c: (c.start_ts, c.end_ts, c.clearance_id))
            self._seen_report_ids[submission.report_id] = clearance_id
            return ReinspectionSubmissionResult(
                accepted=True,
                duplicate=False,
                status_code="REINSPECTION_CLEARANCE_RECORDED",
                clearance=clearance,
            )

    def submit_raw_reinspection(
        self,
        raw: dict[str, Any],
        *,
        canonical_tier: str,
        epoch_id: str | None = None,
    ) -> ReinspectionSubmissionResult:
        submission = ReinspectionSubmission(
            report_id=str(raw["report_id"]).strip(),
            tanker_id=str(raw["tanker_id"]).strip(),
            purity_tier=canonical_tier,
            start_ts=parse_utc_timestamp(str(raw["window_start"])),
            end_ts=parse_utc_timestamp(str(raw["window_end"])),
            wash_cycle_count=int(raw.get("wash_cycle_count", 0)),
            lab_batch_id=str(raw.get("lab_batch_id", "")).strip(),
            reason_code=str(raw.get("reason_code", "WASH_REINSPECTION_PASS")).strip(),
            actor=str(raw.get("actor", "lab-reinspector")).strip(),
        )
        return self.submit_reinspection(submission, epoch_id=epoch_id)

    def _find_clearance(self, clearance_id: str) -> ReinspectionClearance | None:
        for bucket in self._clearances.values():
            for clearance in bucket:
                if clearance.clearance_id == clearance_id:
                    return clearance
        return None

    def active_clearances(self) -> list[ReinspectionClearance]:
        with self._lock:
            return [
                clearance
                for tanker_id in sorted(self._clearances.keys())
                for clearance in self._clearances[tanker_id]
            ]

    def has_processed_report(self, report_id: str) -> bool:
        with self._lock:
            return report_id in self._seen_report_ids

    # ------------------------------------------------------- bookable adjudication
    def bookable_windows(
        self,
        tanker_id: str,
        slot_start_ts: int,
        slot_end_ts: int,
        *,
        query_start_ts: int | None = None,
        query_end_ts: int | None = None,
    ) -> list[BookableWindow]:
        """Adjudicate which half-open sub-ranges of a slot remain bookable.

        Tombstones cover the unwashed contamination hold. A reinspection clearance
        only re-opens the exact clean window it certifies; everything else under a
        hold stays blocked, so a partial rinse never re-opens a whole slot.
        """
        if slot_start_ts >= slot_end_ts:
            raise ValueError(f"INVALID_SLOT_WINDOW: {slot_start_ts} >= {slot_end_ts}")
        with self._lock:
            query_window: tuple[int, int] | None = None
            if query_start_ts is not None and query_end_ts is not None:
                if query_start_ts >= query_end_ts:
                    raise ValueError(
                        f"INVALID_QUERY_WINDOW: {query_start_ts} >= {query_end_ts}"
                    )
                query_window = (
                    max(slot_start_ts, query_start_ts),
                    min(slot_end_ts, query_end_ts),
                )
                if query_window[0] >= query_window[1]:
                    return []

            # Contamination holds are always adjudicated against the SLOT's own full
            # window first, so a narrower query can never dodge an earlier hold.
            stones = [
                (max(stone.start_ts, slot_start_ts), min(stone.end_ts, slot_end_ts))
                for stone in self._tombstones.get(tanker_id, ())
                if half_open_windows_overlap(
                    stone.start_ts, stone.end_ts, slot_start_ts, slot_end_ts
                )
            ]
            blocked_full = _merge_half_open(stones)
            if not blocked_full:
                # No active hold on this slot: the whole slot (clipped to the query)
                # is bookable.
                if query_window is None:
                    return [BookableWindow(slot_start_ts, slot_end_ts)]
                return [BookableWindow(query_window[0], query_window[1])]

            # A tanker with an active hold is quarantined for the whole slot by
            # default. Only reinspection-certified clean windows re-open time, and
            # only inside an actual hold; a partial rinse never re-opens the slot.
            certified_full = _merge_half_open(
                [
                    (max(clearance.start_ts, slot_start_ts), min(clearance.end_ts, slot_end_ts))
                    for clearance in self._clearances.get(tanker_id, ())
                    if half_open_windows_overlap(
                        clearance.start_ts,
                        clearance.end_ts,
                        slot_start_ts,
                        slot_end_ts,
                    )
                ]
            )
            free_full = _intersect_half_open(blocked_full, certified_full)
            if query_window is None:
                return [BookableWindow(start, end) for start, end in free_full]
            clipped = _intersect_half_open(free_full, [query_window])
            return [BookableWindow(start, end) for start, end in clipped]

    # ------------------------------------------------------------- serialization
    def serialize_tombstones(self) -> str:
        with self._lock:
            flat = [
                stone.to_dict()
                for tanker_id in sorted(self._tombstones.keys())
                for stone in self._tombstones[tanker_id]
            ]
            return json.dumps(flat, separators=(",", ":"), ensure_ascii=False)

    def serialize_clearances(self) -> str:
        with self._lock:
            flat = [
                clearance.to_dict()
                for tanker_id in sorted(self._clearances.keys())
                for clearance in self._clearances[tanker_id]
            ]
            return json.dumps(flat, separators=(",", ":"), ensure_ascii=False)

    def active_tombstones(self) -> list[RevocationTombstone]:
        with self._lock:
            return [
                stone
                for tanker_id in sorted(self._tombstones.keys())
                for stone in self._tombstones[tanker_id]
            ]

    # ----------------------------------------------------------------- snapshots
    def capture_snapshot(self, epoch_id: str) -> RevokerSnapshot:
        with self._lock:
            frozen_tomb = {k: tuple(v) for k, v in sorted(self._tombstones.items()) if v}
            total = sum(len(v) for v in frozen_tomb.values())
            frozen_clear = {k: tuple(v) for k, v in sorted(self._clearances.items()) if v}
            clearance_total = sum(len(v) for v in frozen_clear.values())
            snap = RevokerSnapshot(
                epoch_id=epoch_id,
                tombstones_by_tanker=frozen_tomb,
                total_count=total,
                clearances_by_tanker=frozen_clear,
                clearance_count=clearance_total,
            )
            self._snapshots[epoch_id] = snap
            self._active_epoch = epoch_id
            return snap

    def restore_snapshot(self, epoch_id: str) -> RevokerSnapshot:
        with self._lock:
            snap = self._snapshots.get(epoch_id)
            if snap is None:
                raise KeyError(f"REVOKER_SNAPSHOT_NOT_FOUND: {epoch_id}")
            self._tombstones = {k: list(v) for k, v in snap.tombstones_by_tanker.items()}
            self._clearances = {k: list(v) for k, v in snap.clearances_by_tanker.items()}
            self._seen_report_ids = {
                clearance.report_id: clearance.clearance_id
                for bucket in self._clearances.values()
                for clearance in bucket
            }
            self._active_epoch = epoch_id
            return snap

    def restore_from_state(
        self,
        epoch_id: str,
        *,
        tombstone_json: str,
        clearance_json: str,
    ) -> RevokerSnapshot:
        tomb_items = json.loads(tombstone_json)
        clear_items = json.loads(clearance_json)
        with self._lock:
            rebuilt_tomb: dict[str, list[RevocationTombstone]] = {}
            for item in tomb_items:
                stone = RevocationTombstone(
                    tombstone_id=str(item["tombstone_id"]),
                    alert_id=str(item["alert_id"]),
                    tanker_id=str(item["tanker_id"]),
                    purity_tier=str(item["purity_tier"]),
                    start_ts=int(item["start_ts"]),
                    end_ts=int(item["end_ts"]),
                    max_ion_ppt=float(item["max_ion_ppt"]),
                    total_ions_ppt=float(item["total_ions_ppt"]),
                    reason_code=str(item["reason_code"]),
                    epoch_id=str(item["epoch_id"]),
                )
                rebuilt_tomb.setdefault(stone.tanker_id, []).append(stone)

            rebuilt_clear: dict[str, list[ReinspectionClearance]] = {}
            for item in clear_items:
                clearance = ReinspectionClearance(
                    clearance_id=str(item["clearance_id"]),
                    report_id=str(item["report_id"]),
                    tanker_id=str(item["tanker_id"]),
                    purity_tier=str(item["purity_tier"]),
                    start_ts=int(item["start_ts"]),
                    end_ts=int(item["end_ts"]),
                    wash_cycle_count=int(item.get("wash_cycle_count", 0)),
                    lab_batch_id=str(item.get("lab_batch_id", "")),
                    reason_code=str(item.get("reason_code", "WASH_REINSPECTION_PASS")),
                    epoch_id=str(item["epoch_id"]),
                )
                rebuilt_clear.setdefault(clearance.tanker_id, []).append(clearance)

            self._tombstones = rebuilt_tomb
            self._clearances = rebuilt_clear
            self._seen_report_ids = {
                clearance.report_id: clearance.clearance_id
                for bucket in self._clearances.values()
                for clearance in bucket
            }
            self._active_epoch = epoch_id
            return self.capture_snapshot(epoch_id)
