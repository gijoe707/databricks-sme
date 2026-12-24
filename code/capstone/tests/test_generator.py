import json
from datetime import date
from kirana import generator as g


def test_same_day_gives_same_files(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    assert g.write_day(str(a), date(2026, 11, 2)) == g.write_day(str(b), date(2026, 11, 2))
    for f in a.rglob("*.*"):
        assert f.read_bytes() == (b / f.relative_to(a)).read_bytes()


def test_second_run_adds_no_files(tmp_path):
    for _ in range(2):
        g.write_day(str(tmp_path), date(2026, 11, 1))
    assert len(list((tmp_path / "orders").iterdir())) == 1


def test_numbers_are_consistent():
    rows, e = g.orders(date(2026, 11, 3))
    assert e["bronze"] == e["silver"] + e["quarantine"] + 5 == len(rows)


def test_days_do_not_share_order_ids():
    ids = [{r["order_id"] for r in g.orders(date(2026, 11, d))[0] if r["order_id"]} for d in (1, 2, 3)]
    assert not (ids[0] & ids[1] or ids[1] & ids[2])


def test_nobody_moves_after_deletion():
    deleted = set()
    for d in range(1, 8):
        for r in g.customer_changes(date(2026, 11, d)):
            assert not (r["op"] == "UPDATE" and r["customer_id"] in deleted)
            if r["op"] == "DELETE":
                deleted.add(r["customer_id"])
    assert len(deleted) == 12
