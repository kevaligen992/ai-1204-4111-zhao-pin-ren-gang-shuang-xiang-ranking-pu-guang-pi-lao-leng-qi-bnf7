"""SQLite WAL storage, atomic JSON snapshots, and policy loader."""

from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import tempfile
from pathlib import Path
from typing import Any, Iterator


class BilateralDomainError(Exception):
    """Base exception for bilateral reranking domain failures."""


class PolicyConfigError(BilateralDomainError):
    """Raised when policy configuration cannot be loaded or validated."""


class QuotaConservationError(BilateralDomainError):
    """Raised when cold-start exposure quota conservation invariants fail."""


SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS exposure_impressions (
        event_id INTEGER PRIMARY KEY AUTOINCREMENT,
        candidate_id TEXT NOT NULL,
        job_id TEXT NOT NULL,
        employer_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        event_ts REAL NOT NULL,
        slate_id TEXT NOT NULL DEFAULT ''
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_exposure_cand_job_ts
    ON exposure_impressions (candidate_id, job_id, event_ts)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_exposure_cand_emp_ts
    ON exposure_impressions (candidate_id, employer_id, event_ts)
    """,
    """
    CREATE TABLE IF NOT EXISTS employer_coldstart_quotas (
        job_id TEXT PRIMARY KEY,
        employer_id TEXT NOT NULL,
        target_slots INTEGER NOT NULL,
        delivered_slots INTEGER NOT NULL DEFAULT 0,
        priority_weight TEXT NOT NULL DEFAULT '1.0',
        deadline_ts REAL NOT NULL,
        active INTEGER NOT NULL DEFAULT 1,
        updated_ts REAL NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS quota_allocation_runs (
        run_id TEXT PRIMARY KEY,
        total_budget INTEGER NOT NULL,
        allocated_sum INTEGER NOT NULL,
        created_ts REAL NOT NULL,
        allocations_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS slate_issuances (
        slate_id TEXT PRIMARY KEY,
        candidate_id TEXT NOT NULL,
        issued_ts REAL NOT NULL,
        requested_k INTEGER NOT NULL,
        returned_k INTEGER NOT NULL,
        eligible_count INTEGER NOT NULL,
        coldstart_slots_used INTEGER NOT NULL,
        ood_flagged_count INTEGER NOT NULL,
        metrics_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS slate_slot_audits (
        audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
        slate_id TEXT NOT NULL,
        rank_position INTEGER NOT NULL,
        job_id TEXT NOT NULL,
        employer_id TEXT NOT NULL,
        bilateral_prob REAL NOT NULL,
        fatigue_multiplier REAL NOT NULL,
        quota_boosted INTEGER NOT NULL,
        rrf_score REAL NOT NULL,
        FOREIGN KEY (slate_id) REFERENCES slate_issuances(slate_id)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_slate_audits_slate
    ON slate_slot_audits (slate_id, rank_position)
    """,
    # M4 late-feedback intake: idempotent recommendation receipts (反馈回执) with the
    # adjudicated cooldown snapshot embedded so receipt and result are issued atomically.
    """
    CREATE TABLE IF NOT EXISTS feedback_receipts (
        receipt_id TEXT PRIMARY KEY,
        idempotency_key TEXT NOT NULL UNIQUE,
        event_id INTEGER,
        candidate_id TEXT NOT NULL,
        job_id TEXT NOT NULL,
        employer_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        event_ts REAL NOT NULL,
        ingested_ts REAL NOT NULL,
        anchor_ts REAL NOT NULL,
        slate_id TEXT NOT NULL DEFAULT '',
        receipt_verified INTEGER NOT NULL DEFAULT 0,
        ownership_status TEXT NOT NULL DEFAULT 'not_referenced',
        late_flag INTEGER NOT NULL DEFAULT 0,
        lateness_seconds REAL NOT NULL DEFAULT 0.0,
        decision_code TEXT NOT NULL,
        decision_reason TEXT NOT NULL DEFAULT '',
        rule_version TEXT NOT NULL DEFAULT '',
        replay_consistent INTEGER NOT NULL DEFAULT 1,
        cooldown_before_json TEXT NOT NULL DEFAULT '{}',
        cooldown_after_json TEXT NOT NULL DEFAULT '{}',
        employer_clearance_json TEXT NOT NULL DEFAULT '{}',
        clearances_json TEXT NOT NULL DEFAULT '[]',
        receipt_json TEXT NOT NULL DEFAULT '{}',
        replayed INTEGER NOT NULL DEFAULT 0,
        created_ts REAL NOT NULL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_feedback_receipts_cand_job
    ON feedback_receipts (candidate_id, job_id, created_ts)
    """,
    # Append-only adjudication evidence (迟到反馈记录口径依据): every intake ruling and
    # its dual-timestamp basis is preserved for replay and audit.
    """
    CREATE TABLE IF NOT EXISTS feedback_decision_log (
        decision_id INTEGER PRIMARY KEY AUTOINCREMENT,
        receipt_id TEXT NOT NULL,
        idempotency_key TEXT NOT NULL,
        candidate_id TEXT NOT NULL,
        job_id TEXT NOT NULL,
        employer_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        event_ts REAL NOT NULL,
        ingested_ts REAL NOT NULL,
        late_flag INTEGER NOT NULL DEFAULT 0,
        decision_code TEXT NOT NULL,
        rule_version TEXT NOT NULL,
        basis_json TEXT NOT NULL DEFAULT '{}',
        created_ts REAL NOT NULL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_feedback_decision_log_receipt
    ON feedback_decision_log (receipt_id)
    """,
    # Cooldown / employer-collateral clearance ledger: records each synchronized release
    # so "清冷却时同步清雇主连带衰减" is observable and replayable.
    """
    CREATE TABLE IF NOT EXISTS fatigue_clearances (
        clearance_id INTEGER PRIMARY KEY AUTOINCREMENT,
        receipt_id TEXT NOT NULL,
        candidate_id TEXT NOT NULL,
        job_id TEXT NOT NULL,
        employer_id TEXT NOT NULL,
        scope TEXT NOT NULL,
        anchor_event_ts REAL NOT NULL,
        cleared_at_ts REAL NOT NULL,
        before_state_json TEXT NOT NULL DEFAULT '{}',
        after_state_json TEXT NOT NULL DEFAULT '{}',
        reason_code TEXT NOT NULL,
        created_ts REAL NOT NULL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_fatigue_clearances_cand_emp
    ON fatigue_clearances (candidate_id, employer_id, created_ts)
    """,
)


class BilateralDatabase:
    """Thread-safe SQLite WAL repository wrapper for state propagation across modules."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=15.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    @contextlib.contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        conn = self.connect()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self.transaction() as conn:
            for stmt in SCHEMA_STATEMENTS:
                conn.execute(stmt)

    def journal_mode(self) -> str:
        with self.transaction() as conn:
            row = conn.execute("PRAGMA journal_mode").fetchone()
            return str(row[0]).lower() if row else ""

    def table_counts(self) -> dict[str, int]:
        tables = (
            "exposure_impressions",
            "employer_coldstart_quotas",
            "quota_allocation_runs",
            "slate_issuances",
            "slate_slot_audits",
            "feedback_receipts",
            "feedback_decision_log",
            "fatigue_clearances",
        )
        counts: dict[str, int] = {}
        with self.transaction() as conn:
            for table in tables:
                row = conn.execute(f"SELECT COUNT(*) AS cnt FROM {table}").fetchone()
                counts[table] = int(row["cnt"]) if row else 0
        return counts


def atomic_write_json(target_path: str | Path, payload: Any) -> Path:
    """Atomically persist JSON payload via temp file and os.replace."""
    destination = Path(target_path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".tmp_", suffix=".json", dir=str(destination.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, destination)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
    return destination


def load_policy_config(policy_path: str | Path | None = None) -> dict[str, Any]:
    """Load and validate JSON policy configuration from path or project default."""
    if policy_path is None:
        env_path = os.environ.get("BILATERAL_POLICY_PATH")
        if env_path:
            resolved = Path(env_path)
        else:
            resolved = Path(__file__).resolve().parents[3] / "configs" / "bilateral_policy.json"
    else:
        resolved = Path(policy_path)
    if not resolved.is_file():
        raise PolicyConfigError(f"Policy config file not found: {resolved}")
    try:
        data = json.loads(resolved.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise PolicyConfigError(f"Failed to parse policy JSON {resolved}: {exc}") from exc
    required_sections = ("taxonomy", "calibration", "eligibility", "fatigue", "quota", "rerank")
    missing = [key for key in required_sections if key not in data]
    if missing:
        raise PolicyConfigError(f"Policy config missing required sections: {', '.join(missing)}")
    return data
