"""Accuracy and recall for a classifier. Works for keyword rules and for a language model."""
from collections import Counter


def evaluate(expected: list[str], predicted: list[str]) -> dict:
    if len(expected) != len(predicted) or not expected:
        raise ValueError("expected and predicted must have the same length and must not be empty")
    total, hit = Counter(expected), Counter(e for e, p in zip(expected, predicted) if e == p)
    return {"n": len(expected), "accuracy": round(sum(hit.values()) / len(expected), 3),
            "recall": {label: round(hit[label] / n, 2) for label, n in sorted(total.items())},
            "errors": [(i, e, p) for i, (e, p) in enumerate(zip(expected, predicted)) if e != p]}
