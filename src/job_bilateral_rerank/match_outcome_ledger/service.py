"""Public service facade for M7 slate issuance ledger and cross-module reconciliation."""

from __future__ import annotations

import json
from typing import Any, Iterable

from job_bilateral_rerank.core.bilateral_db import BilateralDatabase, load_policy_config
from job_bilateral_rerank.employer_quota_booster.service import EmployerQuotaBoosterService
from job_bilateral_rerank.exposure_fatigue_decay.contracts import ExposureEventRecord
from job_bilateral_rerank.exposure_fatigue_decay.feedback_contracts import (
    FeedbackReceipt,
    FeedbackSubmission,
)
from job_bilateral_rerank.exposure_fatigue_decay.service import ExposureFatigueDecayService
from job_bilateral_rerank.fairness_slot_rerank.service import FairnessSlotRerankService
from job_bilateral_rerank.match_outcome_ledger.contracts import (
    ReconciliationAuditReport,
    RerankWorkflowRequest,
    SlateIssuanceOutcome,
)
from job_bilateral_rerank.match_outcome_ledger.reconciliation_orchestrator import (
    ReconciliationOrchestrator,
)
from job_bilateral_rerank.mutual_interest_scorer.service import MutualInterestScorerService
from job_bilateral_rerank.salary_city_guard.service import SalaryCityGuardService
from job_bilateral_rerank.skill_graph_aligner.contracts import HistoricalApplicationRecord
from job_bilateral_rerank.skill_graph_aligner.service import SkillGraphAlignerService


class MatchOutcomeLedgerService:
    """Coordinates end-to-end bilateral reranking, exposure state updates, and reconciliation."""

    def __init__(
        self,
        db: BilateralDatabase,
        policy_config: dict[str, Any],
    ) -> None:
        self.db = db
        self.policy_config = policy_config
        self.skill_service = SkillGraphAlignerService.from_config(policy_config)
        self.bilateral_service = MutualInterestScorerService.from_config(policy_config)
        self.guard_service = SalaryCityGuardService.from_config(policy_config)
        self.fatigue_service = ExposureFatigueDecayService.from_config(db, policy_config)
        self.quota_service = EmployerQuotaBoosterService.from_config(db, policy_config)
        self.rerank_service = FairnessSlotRerankService.from_config(policy_config)
        self._orchestrator = ReconciliationOrchestrator(
            db=db,
            skill_service=self.skill_service,
            bilateral_service=self.bilateral_service,
            guard_service=self.guard_service,
            fatigue_service=self.fatigue_service,
            quota_service=self.quota_service,
            rerank_service=self.rerank_service,
        )

    @classmethod
    def from_paths(
        cls,
        db_path: str,
        policy_path: str | None = None,
    ) -> "MatchOutcomeLedgerService":
        db = BilateralDatabase(db_path)
        config = load_policy_config(policy_path)
        return cls(db=db, policy_config=config)

    def recommend_and_commit(
        self,
        request: RerankWorkflowRequest,
        application_history: Iterable[HistoricalApplicationRecord] = (),
    ) -> SlateIssuanceOutcome:
        """Run full 6-module reranking pipeline and optionally persist WAL state transitions."""
        return self._orchestrator.execute_and_record(
            request=request,
            application_history=application_history,
        )

    def record_feedback_event(self, event: ExposureEventRecord) -> int:
        """Record candidate click, apply, or skip feedback into M4 fatigue tracker.

        Legacy raw entry: inserts the event only and returns the inserted row count.
        For the receipt/cooldown contract with ownership verification and idempotent
        adjudication use :meth:`submit_feedback`.
        """
        return self.fatigue_service.record_event(event)

    def submit_feedback(self, submission: FeedbackSubmission) -> FeedbackReceipt:
        """Rich feedback entry: verify receipt ownership, account idempotently under
        concurrency, adjudicate out-of-order arrival, and return the receipt with the
        consistent cooldown result and synchronized employer clearance evidence."""
        return self.fatigue_service.submit_feedback(submission)

    def submit_feedback_event(
        self,
        event: ExposureEventRecord,
        *,
        idempotency_key: str = "",
        received_ts: float | None = None,
        evaluate_ts: float | None = None,
    ) -> FeedbackReceipt:
        """Rich feedback entry for callers holding an ``ExposureEventRecord``."""
        return self.fatigue_service.submit_feedback_event(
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
        """Fetch a persisted feedback receipt (retry reconciliation)."""
        return self.fatigue_service.get_feedback_receipt(
            receipt_id=receipt_id,
            idempotency_key=idempotency_key,
        )

    def verify_feedback_receipt(self, receipt_id: str) -> dict[str, Any]:
        """Replay the event log and verify receipt/cooldown result consistency."""
        return self.fatigue_service.verify_feedback_receipt(receipt_id)

    def list_feedback_decisions(self, receipt_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        """Return append-only late-feedback adjudication evidence (裁定依据)."""
        return self.fatigue_service.list_feedback_decisions(receipt_id=receipt_id, limit=limit)

    def list_fatigue_clearances(self, candidate_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        """Return synchronized job-cooldown / employer-spillover clearance ledger."""
        return self.fatigue_service.list_fatigue_clearances(candidate_id=candidate_id, limit=limit)

    def feedback_policy_ruling(self) -> dict[str, Any]:
        """Return the system's late-feedback adjudication standard (记录口径) and evidence layout."""
        return self.fatigue_service.feedback_policy_ruling()

    # Descriptive aliases for the rich feedback entry.
    def record_feedback_receipt(self, submission: FeedbackSubmission) -> FeedbackReceipt:
        return self.submit_feedback(submission)

    def record_feedback(self, submission: FeedbackSubmission) -> FeedbackReceipt:
        return self.submit_feedback(submission)

    def intake_feedback(self, submission: FeedbackSubmission) -> FeedbackReceipt:
        return self.submit_feedback(submission)

    def reconcile_ledger(self) -> ReconciliationAuditReport:
        """Run conservation and integrity reconciliation across M4, M5, and M7."""
        return self._orchestrator.reconcile()

    def list_slate_history(self, limit: int = 20) -> list[dict[str, Any]]:
        """Retrieve recent committed slate issuance records from SQLite WAL."""
        with self.db.transaction() as conn:
            rows = conn.execute(
                """
                SELECT slate_id, candidate_id, issued_ts, requested_k, returned_k,
                       eligible_count, coldstart_slots_used, ood_flagged_count, metrics_json
                FROM slate_issuances
                ORDER BY issued_ts DESC, slate_id DESC
                LIMIT ?
                """,
                (max(1, int(limit)),),
            ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            result.append(
                {
                    "slate_id": str(row["slate_id"]),
                    "candidate_id": str(row["candidate_id"]),
                    "issued_ts": float(row["issued_ts"]),
                    "requested_k": int(row["requested_k"]),
                    "returned_k": int(row["returned_k"]),
                    "eligible_count": int(row["eligible_count"]),
                    "coldstart_slots_used": int(row["coldstart_slots_used"]),
                    "ood_flagged_count": int(row["ood_flagged_count"]),
                    "metrics": json.loads(str(row["metrics_json"])),
                }
            )
        return result
