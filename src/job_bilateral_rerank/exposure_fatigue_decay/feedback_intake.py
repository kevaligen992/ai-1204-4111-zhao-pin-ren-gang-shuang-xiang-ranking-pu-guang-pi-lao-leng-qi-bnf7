"""Late-feedback intake: out-of-order click adjudication, receipt issuance,
document ownership verification, idempotent concurrent accounting, and
synchronized cooldown / employer spillover clearance.

The entry is deliberately transactional: ownership verification, event insert,
before/after replay, ruling, receipt persistence and clearance evidence all
happen in one SQLite WAL transaction so that the delivered receipt and the
cooldown result can never diverge (回执与结果保持一致).
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import threading
import time
from typing import Any

from job_bilateral_rerank.core.bilateral_db import BilateralDatabase
from job_bilateral_rerank.exposure_fatigue_decay.contracts import (
    ExposureEventRecord,
    FatiguePolicy,
    JobFatigueAdjustment,
)
from job_bilateral_rerank.exposure_fatigue_decay.cooldown_decay_tracker import (
    POSITIVE_EVENT_TYPES,
    VALID_EVENT_TYPES,
    CooldownDecayTracker,
)
from job_bilateral_rerank.exposure_fatigue_decay.feedback_contracts import (
    DECISION_LATE_APPLIED,
    DECISION_LATE_RELEASED,
    DECISION_LATE_RETAINED,
    DECISION_NON_POSITIVE,
    DECISION_ON_TIME_POSITIVE,
    FeedbackIntakeError,
    FeedbackIntakePolicy,
    FeedbackReceipt,
    FeedbackSubmission,
    OwnershipCheck,
)


class LateFeedbackAdjudicator:
    """Pure ruling logic for a late/out-of-order feedback report.

    The ruling is event-time replay based: the report is positioned by its
    ``event_ts`` inside the complete event stream and the fatigue/cooldown state
    is recomputed. The returned code and basis are persisted as the accounting
    record (留依据).
    """

    def adjudicate(
        self,
        *,
        submission: FeedbackSubmission,
        existing_events: list[ExposureEventRecord],
        before: JobFatigueAdjustment,
        after: JobFatigueAdjustment,
        anchor_ts: float,
        intake_policy: FeedbackIntakePolicy,
        ingested_ts: float,
        ownership: OwnershipCheck,
        prior_job_event_count: int,
        prior_max_event_id: int | None,
        arrival_late: bool,
    ) -> tuple[str, bool, bool, bool, float, int, float | None, str, dict[str, Any]]:
        """Return (code, late, arrival_late, event_time_inverted, lateness_seconds,
        newer_count, prior_newer_max_ts, reason, basis)."""
        tol = intake_policy.lateness_tolerance_seconds
        newer_job_events = [
            ev
            for ev in existing_events
            if ev.job_id == submission.job_id and ev.event_ts > submission.event_ts + tol
        ]
        event_time_inverted = bool(newer_job_events)
        prior_newer_max_ts = max((ev.event_ts for ev in newer_job_events), default=None)
        lateness_seconds = (
            max(ev.event_ts - submission.event_ts for ev in newer_job_events)
            if event_time_inverted
            else 0.0
        )
        # Top-level "late" covers both arrival-order disorder (the click is accounted
        # after skips already in the ledger, the network-delay scenario) and strict
        # event-time inversion (older event_ts than stored events).
        late = bool(arrival_late or event_time_inverted)

        basis: dict[str, Any] = {
            "rule": "dual_axis_event_time_replay",
            "rule_version": intake_policy.rule_version,
            "event_ts": submission.event_ts,
            "ingested_ts": ingested_ts,
            "anchor_ts": anchor_ts,
            "lateness_tolerance_seconds": tol,
            "arrival_late": arrival_late,
            "event_time_inverted": event_time_inverted,
            "prior_job_event_count": prior_job_event_count,
            "prior_max_event_id": prior_max_event_id,
            "stored_events_for_job": sum(
                1 for ev in existing_events if ev.job_id == submission.job_id
            ),
            "prior_newer_event_ts": [
                round(ev.event_ts, 6) for ev in sorted(newer_job_events, key=lambda e: e.event_ts)
            ],
            "cooldown_before": before.to_dict(),
            "cooldown_after": after.to_dict(),
            "replay_ordering": "ORDER BY event_ts ASC, event_id ASC",
            "ownership": ownership.to_dict(),
        }

        if submission.event_type not in POSITIVE_EVENT_TYPES:
            code = DECISION_NON_POSITIVE
            reason = (
                f"非正向事件({submission.event_type})按事件时刻入账并参与重放，"
                "不触发冷却解除裁定。"
            )
        elif not late:
            code = DECISION_ON_TIME_POSITIVE
            reason = (
                "正向反馈是该岗位首条入账交互（无更早到达的同岗位事件），按事件时刻归位后重放；"
                "点击恢复逻辑直接生效。"
            )
        elif before.in_cooldown and not after.in_cooldown:
            code = DECISION_LATE_RELEASED
            reason = (
                "迟到正向点击在后续跳过已入库、冷却结果已可能下发后到达；按 event_ts 插入正确"
                "位置并对完整事件流重放，裁定冷却解除——既不按入库时刻强制清零，也不抹除"
                "任何事件时间上的新疲劳；同步以该正向时刻为雇主连带衰减恢复锚点，清理同雇主"
                "兄弟岗位的前置溢出负载，并落裁定与清理依据。"
            )
        elif after.in_cooldown:
            code = DECISION_LATE_RETAINED
            reason = (
                "迟到正向反馈虽按事件时刻归位，但事件时间上晚于该反馈的未点击跳过仍达到"
                "冷却阈值；回放一致口径下冷却保留，拒绝按入库时刻立即解封以免冲掉新疲劳。"
            )
        else:
            code = DECISION_LATE_APPLIED
            reason = (
                "迟到正向反馈已按事件时刻并入完整事件流重放；当前无冷却锁，"
                "疲劳乘数与雇主溢出锚点已更新。"
            )

        return (
            code,
            late,
            arrival_late,
            event_time_inverted,
            lateness_seconds,
            len(newer_job_events),
            prior_newer_max_ts,
            reason,
            basis,
        )


class FeedbackIntakeService:
    """Atomic feedback accounting with receipts, ownership checks, and clearance."""

    def __init__(
        self,
        db: BilateralDatabase,
        policy: FatiguePolicy | None = None,
        intake_policy: FeedbackIntakePolicy | None = None,
    ) -> None:
        self.db = db
        self.policy = policy or FatiguePolicy()
        self.intake_policy = intake_policy or FeedbackIntakePolicy()
        self.tracker = CooldownDecayTracker(db, self.policy)
        self.adjudicator = LateFeedbackAdjudicator()
        # Serializes read-decide-write inside one process; the UNIQUE idempotency
        # constraint plus WAL write lock covers cross-thread/cross-process races.
        self._lock = threading.RLock()

    # ------------------------------------------------------------------ public
    def policy_ruling(self) -> dict[str, Any]:
        """Return the system's adjudicated late-feedback recording standard (口径).

        This is the authoritative rule description persisted in every decision log
        via ``rule_version`` and the ``basis.rule`` field.
        """
        return {
            "rule_version": self.intake_policy.rule_version,
            "name": "dual_axis_event_time_replay",
            "principle": (
                "event_ts is the sole ordering basis for fatigue decay and cooldown "
                "replay (replay-consistent); ingested_ts is entry evidence and the "
                "evaluation anchor when supplied. Late positive feedback is inserted "
                "at its event-time position and the full stream is replayed; the replay "
                "result is the delivered cooldown result. Cooldown is never force-cleared "
                "by ingestion time, so newer fatigue is preserved."
            ),
            "lateness_tolerance_seconds": self.intake_policy.lateness_tolerance_seconds,
            "accept_unreferenced_feedback": self.intake_policy.accept_unreferenced_feedback,
            "enforce_employer_clearance": self.intake_policy.enforce_employer_clearance,
            "decision_codes": [
                "ON_TIME_POSITIVE_RESET",
                "LATE_POSITIVE_REPLAY_RELEASED",
                "LATE_POSITIVE_REPLAY_RETAINED",
                "LATE_POSITIVE_REPLAY_APPLIED",
                "NON_POSITIVE_EVENT_RECORDED",
                "IDEMPOTENT_REPLAY",
            ],
            "evidence_tables": ["feedback_receipts", "feedback_decision_log", "fatigue_clearances"],
        }

    def submit(self, submission: FeedbackSubmission | ExposureEventRecord) -> FeedbackReceipt:
        """Account one feedback report and return its receipt + cooldown result.

        Accepts either a rich :class:`FeedbackSubmission` or the legacy
        :class:`ExposureEventRecord` (coerced with no explicit idempotency key).
        """
        if isinstance(submission, ExposureEventRecord):
            submission = FeedbackSubmission(
                candidate_id=submission.candidate_id,
                job_id=submission.job_id,
                employer_id=submission.employer_id,
                event_type=submission.event_type,
                event_ts=float(submission.event_ts),
                slate_id=submission.slate_id,
            )
        key = submission.resolved_idempotency_key()

        existing = self.get_receipt(idempotency_key=key)
        if existing is not None:
            return existing.with_replay()

        try:
            with self._lock:
                return self._submit_locked(submission, key)
        except sqlite3.IntegrityError:
            # Concurrent retry/accounting won the unique-key race; return the
            # already-issued receipt instead of inserting a duplicate event.
            winner = self.get_receipt(idempotency_key=key)
            if winner is not None:
                return winner.with_replay()
            raise

    def submit_event(
        self,
        event: ExposureEventRecord,
        *,
        idempotency_key: str = "",
        received_ts: float | None = None,
        evaluate_ts: float | None = None,
    ) -> FeedbackReceipt:
        """Convenience entry for callers holding an ``ExposureEventRecord``."""
        submission = FeedbackSubmission(
            candidate_id=event.candidate_id,
            job_id=event.job_id,
            employer_id=event.employer_id,
            event_type=event.event_type,
            event_ts=float(event.event_ts),
            slate_id=event.slate_id,
            idempotency_key=idempotency_key,
            received_ts=received_ts,
            evaluate_ts=evaluate_ts,
        )
        return self.submit(submission)

    def get_receipt(
        self,
        *,
        receipt_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> FeedbackReceipt | None:
        """Load a persisted receipt by receipt id or idempotency key."""
        if not receipt_id and not idempotency_key:
            raise FeedbackIntakeError(
                "Provide receipt_id or idempotency_key to look up a receipt",
                code="missing_receipt_lookup",
            )
        with self.db.transaction() as conn:
            if receipt_id and idempotency_key:
                row = conn.execute(
                    "SELECT receipt_json FROM feedback_receipts WHERE receipt_id = ? OR idempotency_key = ?",
                    (receipt_id, idempotency_key),
                ).fetchone()
            elif receipt_id:
                row = conn.execute(
                    "SELECT receipt_json FROM feedback_receipts WHERE receipt_id = ?",
                    (receipt_id,),
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT receipt_json FROM feedback_receipts WHERE idempotency_key = ?",
                    (idempotency_key,),
                ).fetchone()
        if row is None:
            return None
        return FeedbackReceipt.from_dict(json.loads(str(row["receipt_json"])))

    def list_decision_log(self, receipt_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        """Return append-only adjudication evidence rows (newest first unless filtered)."""
        with self.db.transaction() as conn:
            if receipt_id:
                rows = conn.execute(
                    """
                    SELECT decision_id, receipt_id, idempotency_key, candidate_id, job_id,
                           employer_id, event_type, event_ts, ingested_ts, late_flag,
                           decision_code, rule_version, basis_json, created_ts
                    FROM feedback_decision_log WHERE receipt_id = ?
                    ORDER BY decision_id ASC LIMIT ?
                    """,
                    (receipt_id, max(1, int(limit))),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT decision_id, receipt_id, idempotency_key, candidate_id, job_id,
                           employer_id, event_type, event_ts, ingested_ts, late_flag,
                           decision_code, rule_version, basis_json, created_ts
                    FROM feedback_decision_log ORDER BY decision_id DESC LIMIT ?
                    """,
                    (max(1, int(limit)),),
                ).fetchall()
        return [self._decision_row_to_dict(row) for row in rows]

    def list_clearances(self, candidate_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        """Return synchronized cooldown/employer clearance ledger rows."""
        with self.db.transaction() as conn:
            if candidate_id:
                rows = conn.execute(
                    """
                    SELECT clearance_id, receipt_id, candidate_id, job_id, employer_id, scope,
                           anchor_event_ts, cleared_at_ts, before_state_json, after_state_json,
                           reason_code, created_ts
                    FROM fatigue_clearances WHERE candidate_id = ?
                    ORDER BY clearance_id DESC LIMIT ?
                    """,
                    (candidate_id, max(1, int(limit))),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT clearance_id, receipt_id, candidate_id, job_id, employer_id, scope,
                           anchor_event_ts, cleared_at_ts, before_state_json, after_state_json,
                           reason_code, created_ts
                    FROM fatigue_clearances ORDER BY clearance_id DESC LIMIT ?
                    """,
                    (max(1, int(limit)),),
                ).fetchall()
        return [
            {
                "clearance_id": int(row["clearance_id"]),
                "receipt_id": str(row["receipt_id"]),
                "candidate_id": str(row["candidate_id"]),
                "job_id": str(row["job_id"]),
                "employer_id": str(row["employer_id"]),
                "scope": str(row["scope"]),
                "anchor_event_ts": float(row["anchor_event_ts"]),
                "cleared_at_ts": float(row["cleared_at_ts"]),
                "before_state": json.loads(str(row["before_state_json"])),
                "after_state": json.loads(str(row["after_state_json"])),
                "reason_code": str(row["reason_code"]),
                "created_ts": float(row["created_ts"]),
            }
            for row in rows
        ]

    def verify_receipt_consistency(self, receipt_id: str) -> dict[str, Any]:
        """Replay the event stream at the receipt anchor and compare to its cooldown result."""
        receipt = self.get_receipt(receipt_id=receipt_id)
        if receipt is None:
            raise FeedbackIntakeError(
                f"Receipt '{receipt_id}' not found", code="receipt_not_found", http_status=404
            )
        events = self.tracker.fetch_candidate_events(receipt.candidate_id, receipt.anchor_ts)
        adjustment = self.tracker.evaluate_job_fatigue(
            candidate_id=receipt.candidate_id,
            job_id=receipt.job_id,
            employer_id=receipt.employer_id,
            now_ts=receipt.anchor_ts,
            candidate_events=events,
        ).to_dict()
        mismatches: list[str] = []
        if bool(adjustment["in_cooldown"]) != bool(receipt.cooldown_result.get("in_cooldown")):
            mismatches.append("in_cooldown")
        if abs(
            float(adjustment["fatigue_multiplier"])
            - float(receipt.cooldown_result["fatigue_multiplier"])
        ) > 1e-5:
            mismatches.append("fatigue_multiplier")
        if abs(
            float(adjustment["cooldown_remaining_hours"])
            - float(receipt.cooldown_result.get("cooldown_remaining_hours", 0.0))
        ) > 1e-3:
            mismatches.append("cooldown_remaining_hours")
        return {
            "receipt_id": receipt_id,
            "consistent": not mismatches and receipt.consistent,
            "mismatches": mismatches,
            "recomputed_cooldown": adjustment,
            "issued_cooldown": receipt.cooldown_result,
        }

    # ------------------------------------------------------------- internals
    @staticmethod
    def _decision_row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "decision_id": int(row["decision_id"]),
            "receipt_id": str(row["receipt_id"]),
            "idempotency_key": str(row["idempotency_key"]),
            "candidate_id": str(row["candidate_id"]),
            "job_id": str(row["job_id"]),
            "employer_id": str(row["employer_id"]),
            "event_type": str(row["event_type"]),
            "event_ts": float(row["event_ts"]),
            "ingested_ts": float(row["ingested_ts"]),
            "late": bool(int(row["late_flag"])),
            "decision_code": str(row["decision_code"]),
            "rule_version": str(row["rule_version"]),
            "basis": json.loads(str(row["basis_json"])),
            "created_ts": float(row["created_ts"]),
        }

    def _verify_ownership(self, conn: sqlite3.Connection, submission: FeedbackSubmission) -> OwnershipCheck:
        """Verify the referenced recommendation receipt (单据) exists and belongs to the reporter."""
        slate_id = submission.slate_id.strip()
        if not slate_id:
            if not self.intake_policy.accept_unreferenced_feedback:
                raise FeedbackIntakeError(
                    "Feedback must reference the issued recommendation receipt (slate_id)",
                    code="receipt_document_required",
                )
            return OwnershipCheck(
                verified=False,
                status="not_referenced",
                slate_id="",
                details={"reason": "no_slate_id_supplied_legacy_bare_event"},
            )

        issuance = conn.execute(
            "SELECT slate_id, candidate_id FROM slate_issuances WHERE slate_id = ?",
            (slate_id,),
        ).fetchone()
        if issuance is None:
            raise FeedbackIntakeError(
                f"Recommendation receipt '{slate_id}' does not exist; feedback rejected",
                code="receipt_not_found",
                http_status=404,
            )

        slate_candidate = str(issuance["candidate_id"])
        if slate_candidate != submission.candidate_id:
            # Forgery / cross-account report: the document was issued to another candidate.
            raise FeedbackIntakeError(
                "Receipt ownership mismatch: receipt "
                f"'{slate_id}' was issued to candidate '{slate_candidate}', "
                f"but feedback claims candidate '{submission.candidate_id}'.",
                code="receipt_ownership_mismatch",
                http_status=400,
            )

        slot_rows = conn.execute(
            """
            SELECT rank_position, job_id, employer_id
            FROM slate_slot_audits WHERE slate_id = ? ORDER BY rank_position ASC
            """,
            (slate_id,),
        ).fetchall()
        slot_by_job = {str(row["job_id"]): row for row in slot_rows}
        slot = slot_by_job.get(submission.job_id)
        if slot is None:
            raise FeedbackIntakeError(
                f"Job '{submission.job_id}' is not a delivered slot on receipt '{slate_id}'; "
                "feedback rejected as document/job mismatch.",
                code="receipt_job_not_on_slate",
                http_status=400,
            )
        slot_employer = str(slot["employer_id"])
        if slot_employer != submission.employer_id:
            raise FeedbackIntakeError(
                f"Employer '{submission.employer_id}' does not match slot employer "
                f"'{slot_employer}' on receipt '{slate_id}'.",
                code="receipt_employer_mismatch",
                http_status=400,
            )

        return OwnershipCheck(
            verified=True,
            status="verified",
            slate_id=slate_id,
            candidate_match=True,
            job_match=True,
            employer_match=True,
            matched_rank_position=int(slot["rank_position"]),
            details={
                "slate_candidate_id": slate_candidate,
                "matched_rank_position": int(slot["rank_position"]),
                "slot_job_ids": [str(row["job_id"]) for row in slot_rows],
            },
        )

    def _submit_locked(self, submission: FeedbackSubmission, key: str) -> FeedbackReceipt:
        if submission.event_type not in VALID_EVENT_TYPES:
            raise FeedbackIntakeError(
                f"Unsupported exposure event_type: {submission.event_type}",
                code="invalid_event_type",
            )

        created_ts = time.time()
        ingested_ts = float(submission.received_ts or created_ts)

        with self.db.transaction() as conn:
            # Race re-check inside the write transaction.
            duplicate = conn.execute(
                "SELECT receipt_json FROM feedback_receipts WHERE idempotency_key = ?",
                (key,),
            ).fetchone()
            if duplicate is not None:
                return FeedbackReceipt.from_dict(
                    json.loads(str(duplicate["receipt_json"]))
                ).with_replay()

            ownership = self._verify_ownership(conn, submission)

            prior_job_row = conn.execute(
                """
                SELECT COUNT(*) AS cnt, COALESCE(MAX(event_id), 0) AS max_event_id
                FROM exposure_impressions
                WHERE candidate_id = ? AND job_id = ?
                """,
                (submission.candidate_id, submission.job_id),
            ).fetchone()
            prior_job_event_count = int(prior_job_row["cnt"]) if prior_job_row else 0
            prior_max_event_id = int(prior_job_row["max_event_id"]) if prior_job_row else None
            # Arrival-order lateness: this report is accounted after interactions for
            # the same job are already on the ledger (e.g. skips ingested while the
            # delayed click was in flight).
            arrival_late = prior_job_event_count > 0

            existing_events = self.tracker.fetch_candidate_events_conn(conn, submission.candidate_id)

            # Deterministic adjudication anchor: explicit processing clock wins;
            # otherwise the end of the known event stream (the incoming event and
            # every already-stored event) so replay is well-defined for tests and
            # out-of-order reports alike.
            stream_max_ts = max(
                [submission.event_ts] + [ev.event_ts for ev in existing_events],
                default=submission.event_ts,
            )
            anchor_ts = float(submission.evaluate_ts or submission.received_ts or stream_max_ts)

            visible_before = [ev for ev in existing_events if ev.event_ts <= anchor_ts]
            before = self.tracker.evaluate_job_fatigue(
                candidate_id=submission.candidate_id,
                job_id=submission.job_id,
                employer_id=submission.employer_id,
                now_ts=anchor_ts,
                candidate_events=visible_before,
            )

            cursor = conn.execute(
                """
                INSERT INTO exposure_impressions
                    (candidate_id, job_id, employer_id, event_type, event_ts, slate_id)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    submission.candidate_id,
                    submission.job_id,
                    submission.employer_id,
                    submission.event_type,
                    float(submission.event_ts),
                    submission.slate_id,
                ),
            )
            event_id = int(cursor.lastrowid)

            post_events = self.tracker.fetch_candidate_events_conn(conn, submission.candidate_id)
            visible_after = [ev for ev in post_events if ev.event_ts <= anchor_ts]
            after = self.tracker.evaluate_job_fatigue(
                candidate_id=submission.candidate_id,
                job_id=submission.job_id,
                employer_id=submission.employer_id,
                now_ts=anchor_ts,
                candidate_events=visible_after,
            )

            (
                decision_code,
                late,
                arrival_late_flag,
                event_time_inverted,
                lateness_seconds,
                newer_count,
                newer_max_ts,
                reason,
                basis,
            ) = self.adjudicator.adjudicate(
                submission=submission,
                existing_events=existing_events,
                before=before,
                after=after,
                anchor_ts=anchor_ts,
                intake_policy=self.intake_policy,
                ingested_ts=ingested_ts,
                ownership=ownership,
                prior_job_event_count=prior_job_event_count,
                prior_max_event_id=prior_max_event_id,
                arrival_late=arrival_late,
            )

            employer_clearance, clearance_rows = self._build_clearances(
                submission=submission,
                ingested_ts=ingested_ts,
                anchor_ts=anchor_ts,
                before=before,
                after=after,
                pre_events=existing_events,
                post_events=post_events,
                decision_code=decision_code,
            )

            receipt_id = "rcpt_" + hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]
            for row in clearance_rows:
                row["receipt_id"] = receipt_id

            # The receipt embeds the exact ``after`` adjustment snapshot produced
            # in this transaction, so receipt/result consistency is sealed by
            # construction; verify_receipt_consistency() replays it later.
            receipt = FeedbackReceipt(
                receipt_id=receipt_id,
                idempotency_key=key,
                event_id=event_id,
                inserted_count=1,
                replayed=False,
                candidate_id=submission.candidate_id,
                job_id=submission.job_id,
                employer_id=submission.employer_id,
                event_type=submission.event_type,
                event_ts=float(submission.event_ts),
                ingested_ts=ingested_ts,
                anchor_ts=anchor_ts,
                slate_id=submission.slate_id,
                receipt_verified=ownership.verified,
                ownership=ownership.to_dict(),
                late=late,
                lateness_seconds=lateness_seconds,
                arrival_late=arrival_late_flag,
                event_time_inverted=event_time_inverted,
                decision={
                    "code": decision_code,
                    "rule_version": self.intake_policy.rule_version,
                    "late": late,
                    "arrival_late": arrival_late_flag,
                    "event_time_inverted": event_time_inverted,
                    "lateness_seconds": round(lateness_seconds, 6),
                    "prior_job_event_count": prior_job_event_count,
                    "prior_max_event_id": prior_max_event_id,
                    "prior_newer_event_count": newer_count,
                    "prior_newer_max_ts": newer_max_ts,
                    "anchor_ts": anchor_ts,
                    "reason": reason,
                    "replay_consistent": True,
                    "basis": basis,
                },
                cooldown_before=before.to_dict(),
                cooldown_result=after.to_dict(),
                employer_clearance=employer_clearance,
                clearances=tuple(clearance_rows),
                consistent=True,
                created_ts=created_ts,
            )
            receipt_payload = json.dumps(receipt.to_dict(), ensure_ascii=False, sort_keys=True)

            conn.execute(
                """
                INSERT INTO feedback_receipts (
                    receipt_id, idempotency_key, event_id, candidate_id, job_id, employer_id,
                    event_type, event_ts, ingested_ts, anchor_ts, slate_id, receipt_verified,
                    ownership_status, late_flag, lateness_seconds, decision_code,
                    decision_reason, rule_version, replay_consistent, cooldown_before_json,
                    cooldown_after_json, employer_clearance_json, clearances_json,
                    receipt_json, replayed, created_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt_id,
                    key,
                    event_id,
                    receipt.candidate_id,
                    receipt.job_id,
                    receipt.employer_id,
                    receipt.event_type,
                    receipt.event_ts,
                    receipt.ingested_ts,
                    receipt.anchor_ts,
                    receipt.slate_id,
                    1 if receipt.receipt_verified else 0,
                    ownership.status,
                    1 if receipt.late else 0,
                    receipt.lateness_seconds,
                    decision_code,
                    reason,
                    self.intake_policy.rule_version,
                    1,
                    json.dumps(before.to_dict(), ensure_ascii=False, sort_keys=True),
                    json.dumps(after.to_dict(), ensure_ascii=False, sort_keys=True),
                    json.dumps(employer_clearance, ensure_ascii=False, sort_keys=True),
                    json.dumps(clearance_rows, ensure_ascii=False, sort_keys=True),
                    receipt_payload,
                    0,
                    created_ts,
                ),
            )

            conn.execute(
                """
                INSERT INTO feedback_decision_log (
                    receipt_id, idempotency_key, candidate_id, job_id, employer_id, event_type,
                    event_ts, ingested_ts, late_flag, decision_code, rule_version,
                    basis_json, created_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt_id,
                    key,
                    receipt.candidate_id,
                    receipt.job_id,
                    receipt.employer_id,
                    receipt.event_type,
                    receipt.event_ts,
                    receipt.ingested_ts,
                    1 if receipt.late else 0,
                    decision_code,
                    self.intake_policy.rule_version,
                    json.dumps(basis, ensure_ascii=False, sort_keys=True),
                    created_ts,
                ),
            )

            for clearance in clearance_rows:
                conn.execute(
                    """
                    INSERT INTO fatigue_clearances (
                        receipt_id, candidate_id, job_id, employer_id, scope, anchor_event_ts,
                        cleared_at_ts, before_state_json, after_state_json, reason_code, created_ts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        clearance["receipt_id"],
                        clearance["candidate_id"],
                        clearance["job_id"],
                        clearance["employer_id"],
                        clearance["scope"],
                        float(clearance["anchor_event_ts"]),
                        float(clearance["cleared_at_ts"]),
                        json.dumps(clearance["before_state"], ensure_ascii=False, sort_keys=True),
                        json.dumps(clearance["after_state"], ensure_ascii=False, sort_keys=True),
                        clearance["reason_code"],
                        created_ts,
                    ),
                )

        return receipt

    def _decayed_load_of_events(
        self, events: list[ExposureEventRecord], now_ts: float
    ) -> float:
        load = 0.0
        for ev in events:
            age_hours = max(0.0, (now_ts - ev.event_ts) / 3600.0)
            load += math.exp(-self.policy.decay_lambda_per_hour * age_hours)
        return load

    def _build_clearances(
        self,
        *,
        submission: FeedbackSubmission,
        ingested_ts: float,
        anchor_ts: float,
        before: JobFatigueAdjustment,
        after: JobFatigueAdjustment,
        pre_events: list[ExposureEventRecord],
        post_events: list[ExposureEventRecord],
        decision_code: str,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Construct synchronized job-cooldown and employer-spillover clearance records."""
        rows: list[dict[str, Any]] = []

        job_released = bool(before.in_cooldown and not after.in_cooldown)
        if job_released:
            rows.append(
                {
                    "receipt_id": "",
                    "candidate_id": submission.candidate_id,
                    "job_id": submission.job_id,
                    "employer_id": submission.employer_id,
                    "scope": "job_cooldown",
                    "anchor_event_ts": float(submission.event_ts),
                    "cleared_at_ts": ingested_ts,
                    "before_state": {
                        "in_cooldown": True,
                        "cooldown_remaining_hours": round(before.cooldown_remaining_hours, 4),
                        "fatigue_multiplier": round(before.fatigue_multiplier, 6),
                    },
                    "after_state": after.to_dict(),
                    "reason_code": decision_code,
                }
            )

        employer_clearance: dict[str, Any] = {
            "cleared": False,
            "scope": "employer_spillover",
            "employer_id": submission.employer_id,
            "anchor_event_ts": None,
            "cleared_load": 0.0,
            "cleared_sibling_event_count": 0,
            "active_employer_load_before": 0.0,
            "active_employer_load_after": 0.0,
            "recorded": False,
            "reason_code": decision_code,
        }

        if self.intake_policy.enforce_employer_clearance and submission.event_type in POSITIVE_EVENT_TYPES:
            pre_load, _pre_counted, _pre_cleared = self.tracker.employer_spillover_load(
                candidate_events=pre_events,
                employer_id=submission.employer_id,
                exclude_job_id=submission.job_id,
                now_ts=anchor_ts,
            )
            post_load, _post_counted, post_cleared = self.tracker.employer_spillover_load(
                candidate_events=post_events,
                employer_id=submission.employer_id,
                exclude_job_id=submission.job_id,
                now_ts=anchor_ts,
            )
            employer_anchor = self.tracker.employer_positive_anchor_ts(
                post_events, submission.employer_id
            )
            cleared_load = self._decayed_load_of_events(post_cleared, anchor_ts)
            employer_clearance.update(
                {
                    "anchor_event_ts": round(employer_anchor, 6) if employer_anchor >= 0.0 else None,
                    "cleared_load": round(cleared_load, 6),
                    "cleared_sibling_event_count": len(post_cleared),
                    "cleared_sibling_jobs": sorted({ev.job_id for ev in post_cleared}),
                    "active_employer_load_before": round(pre_load, 6),
                    "active_employer_load_after": round(post_load, 6),
                }
            )
            if post_cleared:
                employer_clearance["cleared"] = True
                employer_clearance["recorded"] = True
                rows.append(
                    {
                        "receipt_id": "",
                        "candidate_id": submission.candidate_id,
                        "job_id": submission.job_id,
                        "employer_id": submission.employer_id,
                        "scope": "employer_spillover",
                        "anchor_event_ts": float(
                            employer_anchor if employer_anchor >= 0.0 else submission.event_ts
                        ),
                        "cleared_at_ts": ingested_ts,
                        "before_state": {
                            "active_employer_load": round(pre_load, 6),
                            "employer_recovery_anchor_ts": (
                                round(before.employer_recovery_anchor_ts, 6)
                                if before.employer_recovery_anchor_ts >= 0.0
                                else None
                            ),
                        },
                        "after_state": {
                            "active_employer_load": round(post_load, 6),
                            "cleared_load": round(cleared_load, 6),
                            "cleared_sibling_event_count": len(post_cleared),
                            "employer_recovery_anchor_ts": (
                                round(after.employer_recovery_anchor_ts, 6)
                                if after.employer_recovery_anchor_ts >= 0.0
                                else None
                            ),
                        },
                        "reason_code": decision_code,
                    }
                )

        return employer_clearance, rows
