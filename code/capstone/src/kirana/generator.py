"""Creates one day of KiranaKart source files. The same day always gives the same bytes."""
import csv, io, json, random
from datetime import date, datetime, timedelta
from pathlib import Path

CITIES = {1: "Bengaluru", 2: "Mumbai", 3: "Delhi", 4: "Hyderabad"}
PRODUCTS = [(101, "Milk 1L", "Dairy", 62), (104, "Brown Bread", "Bakery", 55), (105, "Eggs 12", "Bakery", 96),
            (106, "Bananas 1kg", "Fruit", 58), (108, "Rice 5kg", "Staples", 420), (111, "Cola 2L", "Beverages", 95)]
FIRST_DAY = date(2026, 11, 1)
N_CUSTOMERS, N_ORDERS = 200, 500


def _ts(day: date, rnd: random.Random) -> datetime:
    return datetime(day.year, day.month, day.day, 6) + timedelta(seconds=rnd.randrange(16 * 3600))


def customer_changes(day: date) -> list[dict]:
    """Day 1: a full load. Later days: 10 moves, 2 deletions, one repeated event, and a random order."""
    if day == FIRST_DAY:
        rnd = random.Random(1)
        return [{"customer_id": c, "name": f"Customer {c}", "email": f"c{c}@example.com",
                 "city": rnd.choice(list(CITIES.values())), "op": "INSERT",
                 "change_ts": "2026-11-01T00:00:00Z"} for c in range(1, N_CUSTOMERS + 1)]
    n = (day - FIRST_DAY).days
    rnd = random.Random(f"cdc-{day}")
    out = []
    movers = rnd.sample(range(1, 151), 10)                      # customers 1 to 150 may move
    for i, c in enumerate(movers):
        out.append({"customer_id": c, "name": f"Customer {c}", "email": f"c{c}@example.com",
                    "city": rnd.choice(list(CITIES.values())), "op": "UPDATE",
                    "change_ts": f"{day}T{7 + i:02d}:00:00Z"})
    for c in (200 - 2 * n, 199 - 2 * n):                        # customers from the end are deleted
        out.append({"customer_id": c, "name": None, "email": None, "city": None, "op": "DELETE",
                    "change_ts": f"{day}T20:00:00Z"})
    out.append(dict(out[0]))                                    # repeated delivery
    rnd.shuffle(out)                                            # out of order
    return out


def orders(day: date) -> tuple[list[dict], dict]:
    """500 good orders, 5 repeated ones and 6 bad ones, plus the numbers that a correct pipeline must produce."""
    rnd = random.Random(f"orders-{day}")
    n = (day - FIRST_DAY).days
    good = []
    for i in range(N_ORDERS):
        placed = _ts(day, rnd)
        items = [{"product_id": p[0], "quantity": rnd.randint(1, 3), "unit_price": p[3]}
                 for p in rnd.sample(PRODUCTS, rnd.randint(1, 3))]
        cancelled = rnd.random() < 0.04
        good.append({
            "order_id": n * 10_000 + i + 1, "customer_id": rnd.randint(1, 180), "store_id": rnd.choice([1, 1, 2, 3, 4]),
            "status": "CANCELLED" if cancelled else "DELIVERED",
            "order_ts": placed.isoformat() + "Z",
            "delivered_ts": None if cancelled else (placed + timedelta(minutes=rnd.randint(9, 45))).isoformat() + "Z",
            "total_amount": str(sum(x["quantity"] * x["unit_price"] for x in items)), "items": items})
    repeated = [dict(o) for o in rnd.sample(good, 5)]
    bad = []
    for i, change in enumerate([{"order_id": None}, {"order_id": None}, {"total_amount": "-50"},
                                {"total_amount": "abc"}, {"total_amount": None}, {"status": "LOST"}]):
        row = {**good[i], "order_id": n * 10_000 + 9_001 + i, **change}
        bad.append(row)
    rows = good + repeated + bad
    rnd.shuffle(rows)
    expected = {"day": str(day), "bronze": len(rows), "silver": len(good), "quarantine": len(bad),
                "revenue": sum(int(o["total_amount"]) for o in good if o["status"] == "DELIVERED")}
    return rows, expected


def app_events(day: date) -> list[dict]:
    """Search, add to cart and pay. 2% are sent twice."""
    rnd = random.Random(f"events-{day}")
    out, event_id = [], (day - FIRST_DAY).days * 100_000
    for _ in range(1000):
        t, c = _ts(day, rnd), rnd.randint(1, 180)
        for step, chance in (("search", 1.0), ("add_to_cart", 0.6), ("checkout", 0.7)):
            if rnd.random() > chance:
                break
            event_id += 1
            t += timedelta(seconds=rnd.randint(5, 90))
            out.append({"event_id": event_id, "customer_id": c, "event_type": step, "event_ts": t.isoformat() + "Z"})
    out += rnd.sample(out, len(out) // 50)
    return out


def write_day(landing: str, day: date) -> dict:
    """File names depend only on the day, so a second run replaces the files instead of adding new ones."""
    root, (rows, expected) = Path(landing), orders(day)
    events = app_events(day)
    expected["events"] = len({e["event_id"] for e in events})
    for name, data in (("orders", rows), ("customer_changes", customer_changes(day)), ("app_events", events)):
        (root / name).mkdir(parents=True, exist_ok=True)
        (root / name / f"{day}.json").write_text("\n".join(json.dumps(r) for r in data), encoding="utf-8")
    (root / "expected").mkdir(parents=True, exist_ok=True)
    (root / "expected" / f"{day}.json").write_text(json.dumps(expected), encoding="utf-8")
    buf = io.StringIO(newline="")
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(["product_id", "name", "category", "unit_price"])
    w.writerows(PRODUCTS)
    (root / "products").mkdir(parents=True, exist_ok=True)
    (root / "products" / "products.csv").write_text(buf.getvalue(), encoding="utf-8")
    return expected
