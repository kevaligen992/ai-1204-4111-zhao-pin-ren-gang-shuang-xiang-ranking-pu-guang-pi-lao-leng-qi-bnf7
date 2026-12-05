"""Convenient public alias module for the M4 late-feedback intake (TRAP-51).

The canonical implementation lives in
:mod:`job_bilateral_rerank.exposure_fatigue_decay.feedback_contracts` and
:mod:`job_bilateral_rerank.exposure_fatigue_decay.feedback_intake`; this module
re-exports the full public surface for callers that import the feedback entry
under the short ``feedback`` name.
"""

from __future__ import annotations

from job_bilateral_rerank.exposure_fatigue_decay.feedback_contracts import (
    RULE_VERSION,
    AdjudicationDecision,
    FeedbackIntakeError,
    FeedbackIntakePolicy,
    FeedbackReceipt,
    FeedbackSubmission,
    OwnershipCheck,
)
from job_bilateral_rerank.exposure_fatigue_decay.feedback_intake import (
    FeedbackIntakeService,
    LateFeedbackAdjudicator,
)

# Descriptive aliases.
FeedbackLedger = FeedbackIntakeService
LateFeedbackService = FeedbackIntakeService
LateFeedbackIntakeService = FeedbackIntakeService

__all__ = [
    "RULE_VERSION",
    "AdjudicationDecision",
    "FeedbackIntakeError",
    "FeedbackIntakePolicy",
    "FeedbackIntakeService",
    "FeedbackLedger",
    "FeedbackReceipt",
    "FeedbackSubmission",
    "LateFeedbackAdjudicator",
    "LateFeedbackIntakeService",
    "LateFeedbackService",
    "OwnershipCheck",
]
