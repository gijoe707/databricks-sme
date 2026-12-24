import pytest
from kirana.evaluate import evaluate
from kirana.tickets import LABELS, TICKETS, keyword_baseline


def test_every_label_has_six_examples():
    assert sorted(LABELS) == sorted({label for _, label in TICKETS})
    assert all(sum(t[1] == label for t in TICKETS) == 6 for label in LABELS)


def test_evaluate():
    r = evaluate(["a", "a", "b"], ["a", "b", "b"])
    assert r["accuracy"] == 0.667 and r["recall"] == {"a": 0.5, "b": 1.0} and r["errors"] == [(1, "a", "b")]
    with pytest.raises(ValueError):
        evaluate([], [])


def test_baseline_is_beatable():
    assert evaluate([t[1] for t in TICKETS], [keyword_baseline(t[0]) for t in TICKETS])["accuracy"] < 1
