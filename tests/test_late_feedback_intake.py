"""TRAP-51: late/out-of-order delivery-click intake with recommendation receipts,
document ownership verification, idempotent concurrent accounting, event-time
replay adjudication, and synchronized employer spillover clearance.

The scenario under test (see docs/DEPTH.md TRAP-51):

* A recommendation slate receipt is issued to a candidate and contains the job.
* Repeated skips for the same job are ingested first and push it into cooldown;
  the delayed delivery click (network latency) is accounted afterwards.
* The system adjudicates the late report on a dual time axis (event_ts for
  replay truth, ingested_ts for entry evidence), issues a receipt whose
  cooldown snapshot is computed in the same transaction, verifies the receipt
  document ownership, dedupes retries/concurrency, and clears employer-linked
  spillover decay together with the job cooldown.
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
from pathlib import Path

from job_bilateral_rerank.api import handle_request
from job_bilateral_rerank.cli import main as cli_main
from job_bilateral_rerank.core.bilateral_db import BilateralDatabase, load_policy_config
from job_bilateral_rerank.exposure_fatigue_decay.contracts import ExposureEventRecord
from job_bilateral_rerank.exposure_fatigue_decay.feedback_contracts import (
    FeedbackIntakeError,
    FeedbackSubmission,
)
from job_bilateral_rerank.match_outcome_ledger.service import MatchOutcomeLedgerService

PROJECT_ROOT = Path(__file__).resolve().parents[1]
POLICY_PATH = PROJECT_ROOT / "configs" / "bilateral_policy.json"

T0 = 1_764_820_800.0
CAND = "cand_trap51"
JOB_MAIN = "job_t51_main"
JOB_SIB = "job_t51_sib"
EMP = "emp_t51"
SLATE = "slate_t51_receipt"


class Trap51Harness(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._tmpdir.name) / "trap51.sqlite3")
        self.db = BilateralDatabase(self.db_path)
        self.config = load_policy_config(POLICY_PATH)
        self.service = MatchOutcomeLedgerService(db=self.db, policy_config=self.config)
        self._seed_receipt_document()

    def tearDown(self) -> None:
        self._tmpdir.cleanup()

    def _seed_receipt_document(self, slate_id: str = SLATE, candidate_id: str = CAND) -> None:
        """Insert an issued recommendation receipt (slate + slot audits) directly."""
        with self.db.transaction() as conn:
            conn.execute(
                """
                INSERT INTO slate_issuances (
                    slate_id, candidate_id, issued_ts, requested_k, returned_k,
                    eligible_count, coldstart_slots_used, ood_flagged_count, metrics_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (slate_id, candidate_id, T0, 2, 2, 2, 0, 0, "{}"),
            )
            conn.executemany(
                """
                INSERT INTO slate_slot_audits (
                    slate_id, rank_position, job_id, employer_id,
                    bilateral_prob, fatigue_multiplier, quota_boosted, rrf_score
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (slate_id, 1, JOB_MAIN, EMP, 0.8, 1.0, 0, 0.9),
                    (slate_id, 2, JOB_SIB, EMP, 0.7, 1.0, 0, 0.8),
                ],
            )

    def _seed_cooldown_streak(self) -> None:
        """impression + 2 skips on the main job (3 unclicked -> cooldown) plus a
        sibling-job employer spillover impression."""
        self.service.fatigue_service.record_batch(
            [
                ExposureEventRecord(CAND, JOB_MAIN, EMP, "impression", T0 + 0.0, SLATE),
                ExposureEventRecord(CAND, JOB_MAIN, EMP, "skip", T0 + 600.0, SLATE),
                ExposureEventRecord(CAND, JOB_MAIN, EMP, "skip", T0 + 1200.0, SLATE),
                ExposureEventRecord(CAND, JOB_SIB, EMP, "impression", T0 + 500.0, SLATE),
            ]
        )

    def _late_click_submission(self, key: str = "trap51-late-click", **overrides) -> FeedbackSubmission:
        params = dict(
            candidate_id=CAND,
            job_id=JOB_MAIN,
            employer_id=EMP,
            event_type="click",
            event_ts=T0 + 1500.0,  # event-time after the triggering skips (T0+1200)
            slate_id=SLATE,
            idempotency_key=key,
            received_ts=T0 + 1800.0,
            evaluate_ts=T0 + 1800.0,
        )
        params.update(overrides)
        return FeedbackSubmission(**params)

    def _before_cooldown(self):
        return self.service.fatigue_service.evaluate_candidates_jobs(
            CAND, [(JOB_MAIN, EMP)], T0 + 1800.0
        )[JOB_MAIN]


class TestTrap51LateFeedbackAdjudication(Trap51Harness):
    def test_trap51_late_click_replays_and_releases_cooldown_with_receipt(self) -> None:
        self._seed_cooldown_streak()
        before = self._before_cooldown()
        self.assertTrue(before.in_cooldown)
        self.assertAlmostEqual(before.fatigue_multiplier, self.service.fatigue_service.policy.min_multiplier, places=6)

        receipt = self.service.submit_feedback(self._late_click_submission())

        # --- Receipt identity / adjudication basis ---
        self.assertTrue(receipt.receipt_id.startswith("rcpt_"))
        self.assertEqual(receipt.decision_code, "LATE_POSITIVE_REPLAY_RELEASED")
        self.assertTrue(receipt.late)
        self.assertTrue(receipt.arrival_late)
        self.assertFalse(receipt.event_time_inverted)  # click event time is the newest
        self.assertTrue(receipt.decision["replay_consistent"])
        self.assertEqual(receipt.decision["rule_version"], "late_feedback_event_time_replay_v1")
        self.assertEqual(receipt.decision["prior_job_event_count"], 3)  # main-job impression+2 skips

        # --- Cooldown result delivered inside the receipt matches recomputation ---
        self.assertFalse(receipt.in_cooldown)
        self.assertEqual(receipt.cooldown_remaining_hours, 0.0)
        self.assertGreater(receipt.fatigue_multiplier, before.fatigue_multiplier)
        self.assertTrue(receipt.consistent)
        fresh = self.service.fatigue_service.evaluate_candidates_jobs(
            CAND, [(JOB_MAIN, EMP)], T0 + 1800.0
        )[JOB_MAIN]
        self.assertFalse(fresh.in_cooldown)
        self.assertAlmostEqual(fresh.fatigue_multiplier, receipt.fatigue_multiplier, places=5)
        verification = self.service.verify_feedback_receipt(receipt.receipt_id)
        self.assertTrue(verification["consistent"], verification["mismatches"])

        # --- Ownership was verified against the issued receipt document ---
        self.assertTrue(receipt.receipt_verified)
        self.assertEqual(receipt.ownership["status"], "verified")
        self.assertEqual(receipt.ownership["matched_rank_position"], 1)
        self.assertTrue(receipt.ownership["candidate_match"])
        self.assertTrue(receipt.ownership["job_match"])
        self.assertTrue(receipt.ownership["employer_match"])

        # --- Evidence (留依据) persisted: decision log + clearance ledger ---
        decisions = self.service.list_feedback_decisions(receipt.receipt_id)
        self.assertEqual(len(decisions), 1)
        self.assertEqual(decisions[0]["decision_code"], "LATE_POSITIVE_REPLAY_RELEASED")
        self.assertIn("cooldown_before", decisions[0]["basis"])
        self.assertIn("cooldown_after", decisions[0]["basis"])
        self.assertTrue(decisions[0]["basis"]["arrival_late"])

        clearances = self.service.list_fatigue_clearances(CAND)
        scopes = {row["scope"] for row in clearances}
        self.assertIn("job_cooldown", scopes)
        self.assertIn("employer_spillover", scopes)
        job_clear = next(row for row in clearances if row["scope"] == "job_cooldown")
        self.assertTrue(job_clear["before_state"]["in_cooldown"])
        self.assertFalse(job_clear["after_state"]["in_cooldown"])

        # --- Synchronized employer-linked decay clearance ---
        ec = receipt.employer_clearance
        self.assertTrue(ec["cleared"])
        self.assertTrue(ec["recorded"])
        self.assertGreaterEqual(ec["cleared_sibling_event_count"], 1)
        self.assertIn(JOB_SIB, ec["cleared_sibling_jobs"])
        self.assertAlmostEqual(ec["active_employer_load_after"], 0.0, places=6)

        sibling = self.service.fatigue_service.evaluate_candidates_jobs(
            CAND, [(JOB_SIB, EMP)], T0 + 1800.0
        )[JOB_SIB]
        self.assertAlmostEqual(sibling.employer_recovery_anchor_ts, T0 + 1500.0, places=3)
        self.assertGreater(sibling.employer_spillover_cleared_load, 0.0)

        # --- Receipt is reloadable and its dict carries both naming conventions ---
        reloaded = self.service.get_feedback_receipt(receipt_id=receipt.receipt_id)
        self.assertIsNotNone(reloaded)
        self.assertEqual(reloaded.receipt_id, receipt.receipt_id)
        payload = receipt.to_dict()
        self.assertEqual(payload["cooldown"]["in_cooldown"], payload["cooldown_result"]["in_cooldown"])
        self.assertEqual(payload["decision"]["code"], payload["decision_code"])
        json.dumps(payload, ensure_ascii=False)

    def test_trap51_event_time_inversion_after_click_keeps_cooldown_for_replay(self) -> None:
        """G2: click event time precedes three later skips. Strict event-time replay
        must keep the cooldown (new fatigue is real), and the ruling is recorded."""
        # Arrival order: impression + click are NOT yet there; store the whole
        # negative stream first (impression @0, skips @200/300/400).
        self.service.fatigue_service.record_batch(
            [
                ExposureEventRecord(CAND, JOB_MAIN, EMP, "impression", T0 + 0.0),
                ExposureEventRecord(CAND, JOB_MAIN, EMP, "skip", T0 + 200.0),
                ExposureEventRecord(CAND, JOB_MAIN, EMP, "skip", T0 + 300.0),
                ExposureEventRecord(CAND, JOB_MAIN, EMP, "skip", T0 + 400.0),
            ]
        )
        receipt = self.service.submit_feedback(
            self._late_click_submission(
                key="trap51-inverted",
                event_ts=T0 + 100.0,  # earlier than the three skips
                evaluate_ts=T0 + 400.0,
                received_ts=T0 + 400.0,
                slate_id="",  # bare event for this focused replay test
            )
        )
        self.assertEqual(receipt.decision_code, "LATE_POSITIVE_REPLAY_RETAINED")
        self.assertTrue(receipt.event_time_inverted)
        self.assertTrue(receipt.late)
        self.assertTrue(receipt.in_cooldown)
        self.assertAlmostEqual(receipt.fatigue_multiplier, self.service.fatigue_service.policy.min_multiplier, places=6)
        # No job-cooldown release clearance was written (lock truthfully retained).
        job_clearances = [
            row for row in self.service.list_fatigue_clearances(CAND) if row["scope"] == "job_cooldown"
        ]
        self.assertEqual(job_clearances, [])

        # Replay-consistency oracle: a fresh ledger receiving the same event set in
        # strict event-time order must compute the identical cooldown snapshot.
        other_db = BilateralDatabase(Path(self._tmpdir.name) / "replay.sqlite3")
        other_service = MatchOutcomeLedgerService(db=other_db, policy_config=self.config)
        other_service.fatigue_service.record_batch(
            [
                ExposureEventRecord(CAND, JOB_MAIN, EMP, "impression", T0 + 0.0),
                ExposureEventRecord(CAND, JOB_MAIN, EMP, "click", T0 + 100.0),
                ExposureEventRecord(CAND, JOB_MAIN, EMP, "skip", T0 + 200.0),
                ExposureEventRecord(CAND, JOB_MAIN, EMP, "skip", T0 + 300.0),
                ExposureEventRecord(CAND, JOB_MAIN, EMP, "skip", T0 + 400.0),
            ]
        )
        oracle = other_service.fatigue_service.evaluate_candidates_jobs(
            CAND, [(JOB_MAIN, EMP)], T0 + 400.0
        )[JOB_MAIN]
        self.assertTrue(oracle.in_cooldown)
        self.assertAlmostEqual(oracle.fatigue_multiplier, receipt.cooldown_result["fatigue_multiplier"], places=5)
        self.assertAlmostEqual(
            oracle.cooldown_remaining_hours,
            receipt.cooldown_result["cooldown_remaining_hours"],
            places=3,
        )


class TestTrap51OwnershipVerification(Trap51Harness):
    def test_trap51_forged_receipt_ownership_rejected(self) -> None:
        self._seed_cooldown_streak()
        forged = self._late_click_submission(
            key="forge-candidate",
            candidate_id="cand_attacker",
        )
        with self.assertRaises(FeedbackIntakeError) as ctx:
            self.service.submit_feedback(forged)
        self.assertEqual(ctx.exception.code, "receipt_ownership_mismatch")
        self.assertEqual(ctx.exception.http_status, 400)
        # Nothing was accounted: no receipt, no click event from the attacker.
        self.assertIsNone(self.service.get_feedback_receipt(idempotency_key=forged.resolved_idempotency_key()))
        counts = self.db.table_counts()
        self.assertEqual(counts["feedback_receipts"], 0)
        with self.db.transaction() as conn:
            attacker_row = conn.execute(
                "SELECT COUNT(*) AS c FROM exposure_impressions WHERE candidate_id = ?",
                ("cand_attacker",),
            ).fetchone()
            self.assertEqual(int(attacker_row["c"]), 0)

    def test_trap51_unknown_receipt_document_rejected_404(self) -> None:
        submission = self._late_click_submission(key="unknown-doc", slate_id="slate_never_issued")
        with self.assertRaises(FeedbackIntakeError) as ctx:
            self.service.submit_feedback(submission)
        self.assertEqual(ctx.exception.code, "receipt_not_found")
        self.assertEqual(ctx.exception.http_status, 404)

    def test_trap51_job_not_on_receipt_rejected(self) -> None:
        submission = self._late_click_submission(key="wrong-job", job_id="job_not_on_slate")
        with self.assertRaises(FeedbackIntakeError) as ctx:
            self.service.submit_feedback(submission)
        self.assertEqual(ctx.exception.code, "receipt_job_not_on_slate")

    def test_trap51_employer_mismatch_rejected(self) -> None:
        submission = self._late_click_submission(key="wrong-emp", employer_id="emp_other")
        with self.assertRaises(FeedbackIntakeError) as ctx:
            self.service.submit_feedback(submission)
        self.assertEqual(ctx.exception.code, "receipt_employer_mismatch")

    def test_trap51_bare_event_without_document_remains_accepted(self) -> None:
        # Backward-compatible legacy entry (the existing e2e click has no slate).
        receipt = self.service.submit_feedback(
            FeedbackSubmission(
                candidate_id=CAND,
                job_id="job_bare",
                employer_id=EMP,
                event_type="click",
                event_ts=T0 + 100.0,
                evaluate_ts=T0 + 200.0,
            )
        )
        self.assertFalse(receipt.receipt_verified)
        self.assertEqual(receipt.ownership["status"], "not_referenced")
        self.assertEqual(receipt.decision_code, "ON_TIME_POSITIVE_RESET")
        self.assertEqual(receipt.inserted_count, 1)

    def test_trap51_accepts_legacy_exposure_record_via_alias(self) -> None:
        # The rich entry also accepts the legacy ExposureEventRecord and exposes
        # dict-style access on the receipt.
        event = ExposureEventRecord(
            CAND, "job_legacy_record", EMP, "click", T0 + 100.0, ""
        )
        receipt = self.service.record_feedback(event)
        self.assertEqual(receipt["candidate_id"], CAND)
        self.assertEqual(receipt["event_type"], "click")
        self.assertTrue(receipt.get("consistent"))
        self.assertEqual(receipt.decision_code, "ON_TIME_POSITIVE_RESET")


class TestTrap51IdempotencyAndConcurrency(Trap51Harness):
    def test_trap51_retry_same_key_returns_same_receipt_without_duplicate_event(self) -> None:
        self._seed_cooldown_streak()
        submission = self._late_click_submission(key="idempotent-key-1")
        first = self.service.submit_feedback(submission)
        second = self.service.submit_feedback(submission)
        self.assertFalse(first.replayed)
        self.assertTrue(second.replayed)
        self.assertEqual(first.receipt_id, second.receipt_id)
        self.assertEqual(first.event_id, second.event_id)

        counts = self.db.table_counts()
        self.assertEqual(counts["feedback_receipts"], 1)
        self.assertEqual(counts["feedback_decision_log"], 1)
        with self.db.transaction() as conn:
            event_count = conn.execute(
                "SELECT COUNT(*) AS c FROM exposure_impressions WHERE candidate_id=? AND job_id=? AND event_type='click'",
                (CAND, JOB_MAIN),
            ).fetchone()["c"]
        self.assertEqual(int(event_count), 1)

        # Lookup by the (namespaced) idempotency key returns the stored receipt.
        loaded = self.service.get_feedback_receipt(idempotency_key=first.idempotency_key)
        self.assertIsNotNone(loaded)
        self.assertEqual(loaded.receipt_id, first.receipt_id)

    def test_trap51_natural_key_dedupes_keyless_retries(self) -> None:
        submission = FeedbackSubmission(
            candidate_id=CAND,
            job_id=JOB_MAIN,
            employer_id=EMP,
            event_type="click",
            event_ts=T0 + 1500.0,
            slate_id=SLATE,
            evaluate_ts=T0 + 1800.0,
        )
        first = self.service.submit_feedback(submission)
        second = self.service.submit_feedback(submission)
        self.assertEqual(first.receipt_id, second.receipt_id)
        self.assertTrue(second.replayed)
        self.assertEqual(self.db.table_counts()["feedback_receipts"], 1)

    def test_trap51_concurrent_same_key_accounts_once(self) -> None:
        self._seed_cooldown_streak()
        barrier = threading.Barrier(8)
        outcomes: list[tuple[int, str, bool] | str] = []
        lock = threading.Lock()

        def worker(index: int) -> None:
            barrier.wait()
            try:
                receipt = self.service.submit_feedback(
                    self._late_click_submission(key="concurrent-same-key")
                )
                with lock:
                    outcomes.append((index, receipt.receipt_id, receipt.replayed))
            except Exception as exc:  # pragma: no cover - failure path reported below
                with lock:
                    outcomes.append(f"error:{index}:{exc!r}")

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)

        self.assertEqual(len(outcomes), 8)
        self.assertTrue(all(isinstance(item, tuple) for item in outcomes), outcomes)
        receipt_ids = {item[1] for item in outcomes}
        self.assertEqual(receipt_ids, {outcomes[0][1]})
        replayed_flags = [item[2] for item in outcomes]
        self.assertEqual(replayed_flags.count(False), 1)
        self.assertEqual(replayed_flags.count(True), 7)
        self.assertEqual(self.db.table_counts()["feedback_receipts"], 1)
        with self.db.transaction() as conn:
            clicks = conn.execute(
                "SELECT COUNT(*) AS c FROM exposure_impressions WHERE candidate_id=? AND job_id=? AND event_type='click'",
                (CAND, JOB_MAIN),
            ).fetchone()["c"]
        self.assertEqual(int(clicks), 1)

    def test_trap51_concurrent_distinct_reports_all_persist(self) -> None:
        barrier = threading.Barrier(6)
        errors: list[str] = []

        def worker(index: int) -> None:
            barrier.wait()
            try:
                self.service.submit_feedback(
                    FeedbackSubmission(
                        candidate_id=CAND,
                        job_id=JOB_MAIN,
                        employer_id=EMP,
                        event_type="click",
                        event_ts=T0 + 1000.0 + index,
                        idempotency_key=f"distinct-key-{index}",
                        evaluate_ts=T0 + 5000.0,
                    )
                )
            except Exception as exc:  # pragma: no cover
                errors.append(repr(exc))

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(errors, [])
        self.assertEqual(self.db.table_counts()["feedback_receipts"], 6)
        with self.db.transaction() as conn:
            clicks = conn.execute(
                "SELECT COUNT(*) AS c FROM exposure_impressions WHERE candidate_id=? AND event_type='click'",
                (CAND,),
            ).fetchone()["c"]
        self.assertEqual(int(clicks), 6)


class TestTrap51HttpAndCli(Trap51Harness):
    def _post(self, path: str, payload: dict):
        return handle_request(self.service, "POST", path, json.dumps(payload).encode("utf-8"))

    def test_trap51_http_feedback_endpoint_delivers_receipt_and_cooldown(self) -> None:
        self._seed_cooldown_streak()
        status, body = self._post(
            "/api/feedback",
            {
                "candidate_id": CAND,
                "job_id": JOB_MAIN,
                "employer_id": EMP,
                "event_type": "click",
                "event_ts": T0 + 1500.0,
                "receipt_id": SLATE,  # alias for the recommendation document
                "idempotency_key": "http-trap51-click",
                "received_ts": T0 + 1800.0,
                "now_ts": T0 + 1800.0,  # alias for evaluation anchor
            },
        )
        self.assertEqual(status, 200, body)
        self.assertIn("receipt", body)
        self.assertEqual(body["decision_code"], "LATE_POSITIVE_REPLAY_RELEASED")
        self.assertTrue(body["late"])
        self.assertFalse(body["in_cooldown"])
        self.assertIn("cooldown_result", body)
        self.assertEqual(body["cooldown_result"]["in_cooldown"], False)
        self.assertTrue(body["consistent"])
        self.assertTrue(body["employer_clearance"]["cleared"])

        # Receipt lookup endpoint with replay verification
        key = body["idempotency_key"]
        status, fetched = handle_request(
            self.service, "GET", f"/api/feedback/receipt?idempotency_key={key}"
        )
        self.assertEqual(status, 200)
        self.assertEqual(fetched["receipt_id"], body["receipt_id"])
        self.assertTrue(fetched["replay_verification"]["consistent"])

        status, missing = handle_request(self.service, "GET", "/api/feedback/receipt?receipt_id=rcpt_missing")
        self.assertEqual(status, 404)
        self.assertEqual(missing["error"], "receipt_not_found")

        status, no_param = handle_request(self.service, "GET", "/api/feedback/receipt")
        self.assertEqual(status, 400)

        routes_status, routes = handle_request(self.service, "GET", "/routes")
        self.assertEqual(routes_status, 200)
        paths = {route["path"] for route in routes["routes"]}
        self.assertIn("/api/feedback", paths)
        self.assertIn("/api/feedback/receipt", paths)

    def test_trap51_http_forgery_maps_to_400_and_unknown_document_to_404(self) -> None:
        self._seed_cooldown_streak()
        status, body = self._post(
            "/api/feedback",
            {
                "candidate_id": "cand_evil",
                "job_id": JOB_MAIN,
                "employer_id": EMP,
                "event_type": "click",
                "event_ts": T0 + 1600.0,
                "slate_id": SLATE,
                "idempotency_key": "http-forge",
                "evaluate_ts": T0 + 1800.0,
            },
        )
        self.assertEqual(status, 400)
        self.assertEqual(body["error"], "receipt_ownership_mismatch")

        status, body = self._post(
            "/api/feedback",
            {
                "candidate_id": CAND,
                "job_id": JOB_MAIN,
                "employer_id": EMP,
                "event_type": "click",
                "event_ts": T0 + 1600.0,
                "slate_id": "slate_ghost",
                "idempotency_key": "http-ghost",
                "evaluate_ts": T0 + 1800.0,
            },
        )
        self.assertEqual(status, 404)
        self.assertEqual(body["error"], "receipt_not_found")

    def test_trap51_legacy_exposure_endpoint_returns_receipt_while_batch_stays_raw(self) -> None:
        # Single-event legacy entry is enriched but keeps the historical 'written' key.
        status, body = self._post(
            "/api/exposure/record",
            {
                "candidate_id": CAND,
                "job_id": "job_legacy_click",
                "employer_id": EMP,
                "event_type": "click",
                "event_ts": T0 + 100.0,
                "evaluate_ts": T0 + 200.0,
            },
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["written"], 1)
        self.assertIn("receipt", body)
        self.assertIn("cooldown_result", body)
        self.assertIn("candidate_summary", body)
        self.assertEqual(body["receipt"]["event_type"], "click")

        # Batch bulk write remains the raw atomic ingestion contract.
        status, batch = self._post(
            "/api/exposure/record",
            {
                "events": [
                    {
                        "candidate_id": CAND,
                        "job_id": "job_batch_1",
                        "employer_id": EMP,
                        "event_type": "impression",
                        "event_ts": T0 + 300.0,
                    },
                    {
                        "candidate_id": CAND,
                        "job_id": "job_batch_2",
                        "employer_id": EMP,
                        "event_type": "skip",
                        "event_ts": T0 + 400.0,
                    },
                ]
            },
        )
        self.assertEqual(status, 200)
        self.assertEqual(batch, {"written": 2})

    def test_trap51_cli_feedback_and_receipt_commands(self) -> None:
        self._seed_cooldown_streak()
        import contextlib
        import io

        buf = io.StringIO()
        argv = [
            "--db", self.db_path,
            "--policy", str(POLICY_PATH),
            "feedback",
            "--candidate-id", CAND,
            "--job-id", JOB_MAIN,
            "--employer-id", EMP,
            "--event-type", "click",
            "--event-ts", str(T0 + 1500.0),
            "--slate-id", SLATE,
            "--idempotency-key", "cli-trap51",
            "--received-ts", str(T0 + 1800.0),
            "--evaluate-ts", str(T0 + 1800.0),
        ]
        with contextlib.redirect_stdout(buf):
            code = cli_main(argv)
        self.assertEqual(code, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload["decision_code"], "LATE_POSITIVE_REPLAY_RELEASED")
        self.assertFalse(payload["in_cooldown"])
        self.assertTrue(payload["replay_verification"]["consistent"])
        receipt_id = payload["receipt_id"]

        buf2 = io.StringIO()
        with contextlib.redirect_stdout(buf2):
            code2 = cli_main(
                [
                    "--db", self.db_path,
                    "--policy", str(POLICY_PATH),
                    "feedback-receipt",
                    "--receipt-id", receipt_id,
                ]
            )
        self.assertEqual(code2, 0)
        fetched = json.loads(buf2.getvalue())
        self.assertEqual(fetched["receipt_id"], receipt_id)
        self.assertTrue(fetched["replay_verification"]["consistent"])

        buf3 = io.StringIO()
        with contextlib.redirect_stdout(buf3):
            code3 = cli_main(
                ["--db", self.db_path, "feedback-receipt", "--receipt-id", "rcpt_nope"]
            )
        self.assertEqual(code3, 2)
        missing = json.loads(buf3.getvalue())
        self.assertEqual(missing["error"], "receipt_not_found")


if __name__ == "__main__":
    unittest.main()
