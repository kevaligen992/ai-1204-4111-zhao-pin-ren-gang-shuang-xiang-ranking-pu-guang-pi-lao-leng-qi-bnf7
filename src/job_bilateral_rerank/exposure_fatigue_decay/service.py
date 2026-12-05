"""Public service facade for M4 exposure fatigue decay and cooldown windows."""

from __future__ import annotations

from typing import Any, Iterable

from job_bilateral_rerank.core.bilateral_db import BilateralDatabase
from job_bilateral_rerank.exposure_fatigue_decay.contracts import (
    CandidateFatigueSummary,
    ExposureEventRecord,
    FatiguePolicy,
    JobFatigueAdjustment,
)
from job_bilateral_rerank.exposure_fatigue_decay.feedback_contracts import (
    FeedbackIntakePolicy,
    FeedbackReceipt,
    FeedbackSubmission,
)
from job_bilateral_rerank.exposure_fatigue_decay.feedback_intake import FeedbackIntakeService
from job_bilateral_rerank.exposure_fatigue_decay.cooldown_decay_tracker import CooldownDecayTracker


class ExposureFatigueDecayService:
    """Records exposure events into SQLite WAL and returns per-job fatigue multipliers."""

    def __init__(
        self,
        db: BilateralDatabase,
        policy: FatiguePolicy,
        feedback_policy: FeedbackIntakePolicy | None = None,
    ) -> None:
        self.db = db
        self.policy = policy
        self._tracker = CooldownDecayTracker(db, policy)
        self.feedback_intake = FeedbackIntakeService(db, policy, feedback_policy)

    @classmethod
    def from_config(cls, db: BilateralDatabase, config: dict[str, Any]) -> "ExposureFatigueDecayService":
        fatigue_cfg = config.get("fatigue", config)
        feedback_cfg = config.get("feedback", {})
        return cls(
            db=db,
            policy=FatiguePolicy.from_dict(fatigue_cfg),
            feedback_policy=FeedbackIntakePolicy.from_dict(feedback_cfg),
        )

    def record_event(self, event: ExposureEventRecord) -> int:
        """Persist a single exposure interaction (raw event log, no receipt)."""
        return self._tracker.record_events((event,))

    def record_batch(self, events: Iterable[ExposureEventRecord]) -> int:
        """Persist a batch of exposure interactions atomically."""
        return self._tracker.record_events(events)

    # ------------------------------------------------- late-feedback entry
    def submit_feedback(self, submission: FeedbackSubmission) -> FeedbackReceipt:
        """Account a feedback report with ownership check, idempotency, ruling and receipt."""
        return self.feedback_intake.submit(submission)

    def submit_feedback_event(
        self,
        event: ExposureEventRecord,
        *,
        idempotency_key: str = "",
        received_ts: float | None = None,
        evaluate_ts: float | None = None,
    ) -> FeedbackReceipt:
        """Account an ``ExposureEventRecord`` through the late-feedback intake."""
        return self.feedback_intake.submit_event(
            event,
            idempotency_key=idempotency_key,
            received_ts=received_ts,
            evaluate_ts=evaluate_ts,
        )

    def get_feedback_receipt(
        self,
        *,
        receipt_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> FeedbackReceipt | None:
        """Fetch a persisted feedback receipt by id or idempotency key."""
        return self.feedback_intake.get_receipt(
            receipt_id=receipt_id,
            idempotency_key=idempotency_key,
        )

    def list_feedback_decisions(self, receipt_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        """List append-only late-feedback adjudication evidence."""
        return self.feedback_intake.list_decision_log(receipt_id=receipt_id, limit=limit)

    def list_fatigue_clearances(self, candidate_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        """List synchronized cooldown/employer clearance ledger rows."""
        return self.feedback_intake.list_clearances(candidate_id=candidate_id, limit=limit)

    def verify_feedback_receipt(self, receipt_id: str) -> dict[str, Any]:
        """Replay and verify that a receipt's cooldown result matches the event log."""
        return self.feedback_intake.verify_receipt_consistency(receipt_id)

    def feedback_policy_ruling(self) -> dict[str, Any]:
        """Return the adjudicated late-feedback recording standard and evidence layout."""
        return self.feedback_intake.policy_ruling()

    # Descriptive aliases for the rich feedback entry.
    def record_feedback_receipt(self, submission: FeedbackSubmission) -> FeedbackReceipt:
        return self.submit_feedback(submission)

    def record_feedback(self, submission: FeedbackSubmission) -> FeedbackReceipt:
        return self.submit_feedback(submission)

    def intake_feedback(self, submission: FeedbackSubmission) -> FeedbackReceipt:
        return self.submit_feedback(submission)

    def evaluate_candidates_jobs(
        self,
        candidate_id: str,
        job_employers: Iterable[tuple[str, str]],
        now_ts: float,
    ) -> dict[str, JobFatigueAdjustment]:
        """Compute fatigue adjustments for a list of (job_id, employer_id) pairs."""
        history = self._tracker.fetch_candidate_events(candidate_id, now_ts)
        results: dict[str, JobFatigueAdjustment] = {}
        for job_id, employer_id in job_employers:
            results[job_id] = self._tracker.evaluate_job_fatigue(
                candidate_id=candidate_id,
                job_id=job_id,
                employer_id=employer_id,
                now_ts=now_ts,
                candidate_events=history,
            )
        return results

    def get_candidate_summary(self, candidate_id: str, now_ts: float) -> CandidateFatigueSummary:
        """Return aggregate impression and cooldown counts for one candidate."""
        return self._tracker.summarize_candidate(candidate_id, now_ts)

    def count_slate_impressions(self, slate_id: str) -> int:
        """Count recorded impression events tied to a specific issued slate."""
        with self.db.transaction() as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS cnt
                FROM exposure_impressions
                WHERE slate_id = ? AND event_type = 'impression'
                """,
                (slate_id,),
            ).fetchone()
            return int(row["cnt"]) if row else 0
