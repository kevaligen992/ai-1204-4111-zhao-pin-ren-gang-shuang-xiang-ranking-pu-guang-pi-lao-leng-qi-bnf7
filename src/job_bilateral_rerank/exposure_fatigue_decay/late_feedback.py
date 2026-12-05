"""Alias module for the TRAP-51 late/out-of-order feedback adjudication entry.

Canonical symbols are implemented in ``feedback_contracts`` / ``feedback_intake``
and re-exported here under the ``late_feedback`` name.
"""

from __future__ import annotations

from job_bilateral_rerank.exposure_fatigue_decay.feedback import (
    FeedbackIntakeError,
    FeedbackIntakePolicy,
    FeedbackIntakeService,
    FeedbackReceipt,
    FeedbackSubmission,
    LateFeedbackAdjudicator,
    LateFeedbackService,
    RULE_VERSION,
)

# Extra naming aliases for the adjudicator/ledger entry.
LateFeedbackAdjudicatorService = FeedbackIntakeService
LateFeedbackLedger = FeedbackIntakeService

__all__ = [
    "RULE_VERSION",
    "FeedbackIntakeError",
    "FeedbackIntakePolicy",
    "FeedbackIntakeService",
    "FeedbackReceipt",
    "FeedbackSubmission",
    "LateFeedbackAdjudicator",
    "LateFeedbackAdjudicatorService",
    "LateFeedbackLedger",
    "LateFeedbackService",
]
