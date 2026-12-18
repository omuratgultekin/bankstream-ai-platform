"""Descriptive population stability index for unlabeled monitoring."""
import numpy as np

SCORE_EDGES = np.linspace(0, 1, 11)
AMOUNT_EDGES = np.array([0, 2, 4, 6, 8, 12, np.inf])


def reference_distribution(scores, amounts):
    return {
        "risk_score": np.histogram(scores, bins=SCORE_EDGES)[0].tolist(),
        "log_amount": np.histogram(np.log1p(amounts), bins=AMOUNT_EDGES)[0].tolist(),
    }


def population_stability(reference_counts, current_counts):
    reference = np.asarray(reference_counts, dtype=float)
    current = np.asarray(current_counts, dtype=float)
    if reference.shape != current.shape or reference.sum() <= 0 or current.sum() <= 0:
        raise ValueError("Non-empty matching histograms required")
    # Add a small pseudocount to keep empty bins finite.
    reference = (reference + 0.5) / (reference.sum() + 0.5 * len(reference))
    current = (current + 0.5) / (current.sum() + 0.5 * len(current))
    return float(np.sum((current - reference) * np.log(current / reference)))
