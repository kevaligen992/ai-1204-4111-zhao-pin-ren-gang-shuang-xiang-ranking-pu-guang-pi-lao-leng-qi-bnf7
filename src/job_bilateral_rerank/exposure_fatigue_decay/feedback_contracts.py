"""Contracts for the M4 late-feedback intake entry.

The feedback entry accepts out-of-order delivery clicks/applies, verifies the
referenced recommendation receipt (slate document) ownership, accounts events
idempotently under concurrency, and returns a :class:`FeedbackReceipt` whose
embedded cooldown result is computed in the same atomic transaction.

Adjudication ruling (``late_feedback_event_time_replay_v1``)
-------------------------------------------------------------
Two time axes are kept distinct:

* ``event_ts`` — when the candidate actually acted. It is the *sole* ordering
  basis for fatigue decay and cooldown replay, so replaying the event stream in
  event-time order always reproduces the adjudicated state (回放一致).
* ``ingested_ts`` — when the report entered the system. It is the evaluation
  anchor for the current cooldown window and the basis for lateness evidence.

A late positive feedback is never force-cleared by ingestion time (that would
wash away newer fatigue and break replay). It is inserted at its event-time
position and the full stream is replayed; the replay result *is* the delivered
cooldown result. When the ruling releases a job cooldown, the same positive
event becomes an employer-wide recovery anchor that synchronously clears
pre-feedback employer spillover decay for sibling jobs of the same employer.
Every ruling is persisted to ``feedback_decision_log`` / ``fatigue_clearances``
with its basis (留依据).
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass, field
from typing import Any

from job_bilateral_rerank.core.bilateral_db import BilateralDomainError


RULE_VERSION = "late_feedback_event_time_replay_v1"

# Decision codes persisted on every receipt / decision-log row.
DECISION_IDEMPOTENT_REPLAY = "IDEMPOTENT_REPLAY"
DECISION_NON_POSITIVE = "NON_POSITIVE_EVENT_RECORDED"
DECISION_ON_TIME_POSITIVE = "ON_TIME_POSITIVE_RESET"
DECISION_LATE_RELEASED = "LATE_POSITIVE_REPLAY_RELEASED"
DECISION_LATE_RETAINED = "LATE_POSITIVE_REPLAY_RETAINED"
DECISION_LATE_APPLIED = "LATE_POSITIVE_REPLAY_APPLIED"

POSITIVE_EVENT_TYPES = frozenset({"click", "apply"})

# Request field aliases accepted by the JSON/CLI entry points.
_SLATE_DOC_ALIASES = ("slate_id", "receipt_id", "recommendation_receipt_id", "slate_receipt_id")
_KEY_ALIASES = (
    "idempotency_key",
    "idempotency_token",
    "request_id",
    "client_request_id",
    "dedup_key",
    "dedup_id",
    "feedback_id",
    "client_event_id",
)
_RECEIVED_ALIASES = ("received_ts", "ingested_ts", "received_at", "ingested_at")
_ANCHOR_ALIASES = ("evaluate_ts", "evaluation_ts", "now_ts", "anchor_ts", "as_of_ts", "cooldown_ts")


class FeedbackIntakeError(BilateralDomainError):
    """Domain rejection of a feedback report (forgery, unknown receipt, bad payload)."""

    def __init__(self, message: str, code: str = "feedback_rejected", http_status: int = 400) -> None:
        super().__init__(message)
        self.code = code
        self.http_status = http_status


@dataclass(frozen=True)
class FeedbackIntakePolicy:
    """Tunables for the late-feedback adjudication entry."""

    rule_version: str = RULE_VERSION
    lateness_tolerance_seconds: float = 1.0
    # When a report references a recommendation document, ownership is always
    # verified; this flag only controls whether reports WITHOUT a document are
    # accepted (legacy bare-event entry).
    accept_unreferenced_feedback: bool = True
    enforce_employer_clearance: bool = True

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> "FeedbackIntakePolicy":
        raw = raw or {}
        return cls(
            rule_version=str(raw.get("rule_version", RULE_VERSION)),
            lateness_tolerance_seconds=max(0.0, float(raw.get("lateness_tolerance_seconds", 1.0))),
            accept_unreferenced_feedback=bool(raw.get("accept_unreferenced_feedback", True)),
            enforce_employer_clearance=bool(raw.get("enforce_employer_clearance", True)),
        )


@dataclass(frozen=True)
class FeedbackSubmission:
    """One feedback report entering the M4 intake (a delivery click/apply or other event)."""

    candidate_id: str
    job_id: str
    employer_id: str
    event_type: str = "click"
    event_ts: float = 0.0
    slate_id: str = ""
    idempotency_key: str = ""
    received_ts: float | None = None
    evaluate_ts: float | None = None
    feedback_id: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "FeedbackSubmission":
        if not isinstance(raw, dict):
            raise FeedbackIntakeError("Feedback payload must be a JSON object")
        candidate_id = str(raw["candidate_id"]) if raw.get("candidate_id") is not None else ""
        job_id = str(raw["job_id"]) if raw.get("job_id") is not None else ""
        employer_id = str(raw["employer_id"]) if raw.get("employer_id") is not None else ""
        if not candidate_id or not job_id or not employer_id:
            raise FeedbackIntakeError(
                "Feedback requires 'candidate_id', 'job_id', and 'employer_id'",
                code="missing_feedback_identity",
            )

        slate_id = ""
        for alias in _SLATE_DOC_ALIASES:
            value = raw.get(alias)
            if value not in (None, ""):
                slate_id = str(value)
                break

        idempotency_key = ""
        for alias in _KEY_ALIASES:
            value = raw.get(alias)
            if value not in (None, ""):
                idempotency_key = str(value)
                break
        feedback_id = str(raw.get("feedback_id") or idempotency_key or "")

        event_ts = raw.get("event_ts")
        event_ts_value = float(event_ts) if event_ts is not None else time.time()

        received_ts = None
        for alias in _RECEIVED_ALIASES:
            if raw.get(alias) is not None:
                received_ts = float(raw[alias])
                break

        evaluate_ts = None
        for alias in _ANCHOR_ALIASES:
            if raw.get(alias) is not None:
                evaluate_ts = float(raw[alias])
                break

        metadata = raw.get("metadata")
        if metadata is None:
            metadata = {}
        if not isinstance(metadata, dict):
            raise FeedbackIntakeError("'metadata' must be an object", code="invalid_feedback_payload")

        return cls(
            candidate_id=candidate_id,
            job_id=job_id,
            employer_id=employer_id,
            event_type=str(raw.get("event_type", "click")).strip().lower(),
            event_ts=event_ts_value,
            slate_id=slate_id,
            idempotency_key=idempotency_key,
            received_ts=received_ts,
            evaluate_ts=evaluate_ts,
            feedback_id=feedback_id,
            metadata=dict(metadata),
        )

    def natural_idempotency_key(self) -> str:
        """Deterministic dedup key for the exact same report (retries without a key)."""
        seed = "|".join(
            (
                self.candidate_id,
                self.job_id,
                self.employer_id,
                self.event_type.strip().lower(),
                f"{float(self.event_ts):.6f}",
                self.slate_id,
            )
        )
        return "fb_nat_" + hashlib.sha256(seed.encode("utf-8")).hexdigest()[:24]

    def resolved_idempotency_key(self) -> str:
        """Stable storage key: namespaced client key, otherwise content-derived natural key."""
        key = self.idempotency_key.strip()
        if key:
            return "fbcli_" + hashlib.sha256(key.encode("utf-8")).hexdigest()[:24]
        return self.natural_idempotency_key()


@dataclass(frozen=True)
class OwnershipCheck:
    """Result of verifying that a referenced recommendation receipt belongs to the reporter."""

    verified: bool
    status: str  # verified | not_referenced
    slate_id: str
    candidate_match: bool = False
    job_match: bool = False
    employer_match: bool = False
    matched_rank_position: int | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "verified": self.verified,
            "status": self.status,
            "slate_id": self.slate_id,
            "candidate_match": self.candidate_match,
            "job_match": self.job_match,
            "employer_match": self.employer_match,
            "matched_rank_position": self.matched_rank_position,
            "details": self.details,
        }


@dataclass(frozen=True)
class AdjudicationDecision:
    """The system's late-feedback ruling plus the evidence basis behind it."""

    code: str
    rule_version: str
    late: bool
    lateness_seconds: float
    prior_newer_event_count: int
    prior_newer_max_ts: float | None
    anchor_ts: float
    reason: str
    basis: dict[str, Any] = field(default_factory=dict)
    replay_consistent: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "rule_version": self.rule_version,
            "late": self.late,
            "lateness_seconds": round(self.lateness_seconds, 6),
            "prior_newer_event_count": self.prior_newer_event_count,
            "prior_newer_max_ts": self.prior_newer_max_ts,
            "anchor_ts": self.anchor_ts,
            "reason": self.reason,
            "replay_consistent": self.replay_consistent,
            "basis": self.basis,
        }


@dataclass(frozen=True)
class FeedbackReceipt:
    """Acknowledgement receipt delivered to the caller together with the cooldown result."""

    receipt_id: str
    idempotency_key: str
    event_id: int | None
    inserted_count: int
    replayed: bool
    candidate_id: str
    job_id: str
    employer_id: str
    event_type: str
    event_ts: float
    ingested_ts: float
    anchor_ts: float
    slate_id: str
    receipt_verified: bool
    ownership: dict[str, Any]
    late: bool
    lateness_seconds: float
    decision: dict[str, Any]
    cooldown_before: dict[str, Any] | None
    cooldown_result: dict[str, Any]
    employer_clearance: dict[str, Any]
    clearances: tuple[dict[str, Any], ...]
    consistent: bool
    created_ts: float
    arrival_late: bool = False
    event_time_inverted: bool = False

    @property
    def decision_code(self) -> str:
        return str(self.decision.get("code", ""))

    @property
    def in_cooldown(self) -> bool:
        return bool(self.cooldown_result.get("in_cooldown", False))

    @property
    def cooldown_remaining_hours(self) -> float:
        return float(self.cooldown_result.get("cooldown_remaining_hours", 0.0))

    @property
    def fatigue_multiplier(self) -> float:
        return float(self.cooldown_result.get("fatigue_multiplier", 1.0))

    def with_replay(self) -> "FeedbackReceipt":
        """Return the same receipt marked as an idempotent retry replay."""
        import dataclasses

        return dataclasses.replace(self, replayed=True)

    def __getitem__(self, key: str) -> Any:
        """Dict-style access compatibility (e.g. ``receipt["receipt_id"]``)."""
        return self.to_dict()[key]

    def get(self, key: str, default: Any = None) -> Any:
        """Mapping-style ``get`` compatibility."""
        return self.to_dict().get(key, default)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "FeedbackReceipt":
        return cls(
            receipt_id=str(raw["receipt_id"]),
            idempotency_key=str(raw["idempotency_key"]),
            event_id=raw.get("event_id"),
            inserted_count=int(raw.get("inserted_count", 0)),
            replayed=bool(raw.get("replayed", False)),
            candidate_id=str(raw["candidate_id"]),
            job_id=str(raw["job_id"]),
            employer_id=str(raw["employer_id"]),
            event_type=str(raw["event_type"]),
            event_ts=float(raw["event_ts"]),
            ingested_ts=float(raw["ingested_ts"]),
            anchor_ts=float(raw["anchor_ts"]),
            slate_id=str(raw.get("slate_id", "")),
            receipt_verified=bool(raw.get("receipt_verified", False)),
            ownership=dict(raw.get("ownership") or {}),
            late=bool(raw.get("late", False)),
            lateness_seconds=float(raw.get("lateness_seconds", 0.0)),
            decision=dict(raw.get("decision") or {}),
            cooldown_before=raw.get("cooldown_before"),
            cooldown_result=dict(raw.get("cooldown_result") or {}),
            employer_clearance=dict(raw.get("employer_clearance") or {}),
            clearances=tuple(raw.get("clearances") or ()),
            consistent=bool(raw.get("consistent", True)),
            created_ts=float(raw.get("created_ts", raw["ingested_ts"])),
            arrival_late=bool(raw.get("arrival_late", raw.get("decision", {}).get("arrival_late", False))),
            event_time_inverted=bool(
                raw.get("event_time_inverted", raw.get("decision", {}).get("event_time_inverted", False))
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            # Canonical receipt identity / accounting
            "receipt_id": self.receipt_id,
            "idempotency_key": self.idempotency_key,
            "event_id": self.event_id,
            "written": self.inserted_count,
            "inserted_count": self.inserted_count,
            "replayed": self.replayed,
            "idempotent_replay": self.replayed,
            # Report identity
            "candidate_id": self.candidate_id,
            "job_id": self.job_id,
            "employer_id": self.employer_id,
            "event_type": self.event_type,
            "event_ts": self.event_ts,
            "ingested_ts": self.ingested_ts,
            "anchor_ts": self.anchor_ts,
            # Recommendation document ownership verification
            "slate_id": self.slate_id,
            "receipt_verified": self.receipt_verified,
            "ownership": self.ownership,
            # Out-of-order adjudication (dual axis: arrival order + event-time order)
            "late": self.late,
            "arrival_late": self.arrival_late,
            "event_time_inverted": self.event_time_inverted,
            "lateness_seconds": round(self.lateness_seconds, 6),
            "decision": self.decision,
            "decision_code": self.decision_code,
            "adjudication": self.decision,
            "policy_rule_version": self.decision.get("rule_version", RULE_VERSION),
            "replay_consistent": bool(self.decision.get("replay_consistent", True)),
            # Cooldown result (same snapshot used to issue the receipt)
            "cooldown_before": self.cooldown_before,
            "cooldown_result": self.cooldown_result,
            "cooldown": self.cooldown_result,
            "cooldown_status": self.cooldown_result,
            "in_cooldown": self.in_cooldown,
            "cooldown_remaining_hours": round(self.cooldown_remaining_hours, 4),
            "fatigue_multiplier": round(self.fatigue_multiplier, 6),
            # Synchronized employer collateral clearance
            "employer_clearance": self.employer_clearance,
            "clearances": list(self.clearances),
            # Receipt/result consistency seal
            "consistent": self.consistent,
            "created_ts": self.created_ts,
        }
