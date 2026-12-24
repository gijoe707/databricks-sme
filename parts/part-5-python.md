# Part 5: Python practice, OOP and 60 problems

**How to use this part.** First read the OOP lesson (about 60 minutes). Do it before Day 8, because problems 16 to 35 use it. Then do two problems a day, as in the calendar. Limits: 10 minutes for problems 1 to 15, 20 minutes for 16 to 35, 25 minutes for the rest.

All solutions were run with Python 3 and, for problems 51 to 60, with a local Spark session. The outputs are from those runs.

**What interviewers look at in code**, in this order: Did you clarify the input? Is it correct for empty and strange input? Is it readable? Do you know the complexity? Can you test it? Cleverness is not on the list.

## Object-oriented Python in one hour

### Classes, instances and encapsulation

A **class** groups data with the behaviour that belongs to it. Use one if several functions share the same data, or if you must protect a rule ("a price is never negative"). If there is only one function and no state, a function is better.

*Python · Tested*

```python
class StockItem:
    warehouse = "BLR-1"                       # class attribute: shared by all instances

    def __init__(self, sku: str, qty: int):
        self.sku = sku                        # instance attribute
        self._qty = qty                       # one underscore: internal, please do not touch
    @property
    def qty(self) -> int:                     # read access like an attribute
        return self._qty
    def remove(self, n: int) -> None:         # the only way to reduce stock, so the rule is always checked
        if not 0 < n <= self._qty:
            raise ValueError(f"cannot remove {n} of {self._qty}")
        self._qty -= n

milk = StockItem("MILK", 10)
milk.remove(3)
print(milk.qty, milk.warehouse)
try:
    milk.qty = 99
except AttributeError as e:
    print("AttributeError:", e)
```

**Output (from an actual run)**

```text
7 BLR-1
AttributeError: property 'qty' of 'StockItem' object has no setter
```

Python has no `private`. One underscore is an agreement. Two underscores (`__qty`) change the name to `_StockItem__qty`, to avoid collisions in subclasses. That is not a security feature.

### Methods of three kinds

| Kind | First parameter | Use |
|---|---|---|
| Instance method | `self` | Works with the object |
| `@classmethod` | `cls` | Alternative constructor: `Order.from_json(text)` |
| `@staticmethod` | none | Helper that belongs to the topic. Often a module function is better |

### Inheritance, composition and polymorphism

**Inheritance** means "is a". **Composition** means "has a". Prefer composition: a pipeline *has* a reader and a writer. It is not a special kind of reader.

**Polymorphism** means that different classes answer the same call, so the caller does not need `if type == ...`.

*Python · Tested*

```python
from abc import ABC, abstractmethod
from typing import Protocol

class Reader(ABC):                            # nominal: subclasses must inherit from it
    @abstractmethod
    def read(self) -> list[dict]: ...

class ListReader(Reader):
    def __init__(self, rows): self.rows = rows
    def read(self): return list(self.rows)

class Writer(Protocol):                       # structural: any object with a matching write() fits
    def write(self, rows: list[dict]) -> int: ...

class MemoryWriter:                           # does not inherit from anything
    def __init__(self): self.saved = []
    def write(self, rows): self.saved.extend(rows); return len(rows)

class Pipeline:                               # composition: the parts are passed in
    def __init__(self, reader: Reader, writer: Writer): self.reader, self.writer = reader, writer
    def run(self) -> int: return self.writer.write(self.reader.read())

print(Pipeline(ListReader([{"id": 1}, {"id": 2}]), MemoryWriter()).run(), "rows")
try:
    Reader()
except TypeError as e:
    print("TypeError:", str(e)[:60])
```

**Output (from an actual run)**

```text
2 rows
TypeError: Can't instantiate abstract class Reader without an implement
```

| | Abstract base class | Protocol |
|---|---|---|
| Relation | Explicit inheritance | Only the methods must fit |
| Checked | At creation of the object | By a type checker such as mypy |
| Shared code | Yes | Usually not |
| Use | A framework with common behaviour | Decoupling from classes that you do not control |

### Dataclasses and special methods

`@dataclass` writes `__init__`, `__repr__` and `__eq__` for you. With `frozen=True`, the object is immutable, and can be a dictionary key.

**Special methods** connect your class to the language: `__len__` for `len(x)`, `__iter__` for loops, `__getitem__` for `x[i]`, `__eq__` and `__hash__` for comparison and sets, `__enter__` and `__exit__` for `with`, `__call__` for `x()`.

> Rule: if two objects are equal, their hashes must be equal. If you define `__eq__` without `__hash__`, Python makes the object unhashable.

### Method resolution order

With multiple inheritance, Python searches the classes in a fixed order, the **MRO**. `super()` means "the next class in this order", not "my parent". Problem 22 shows an example.

### SOLID in one sentence each

| Principle | Meaning | Data engineering example |
|---|---|---|
| Single responsibility | One reason to change | Reading, checking and writing are separate classes |
| Open/closed | Extend without modifying | A new file format is a new class, not another `elif` |
| Liskov substitution | A subclass keeps the promises of its parent | A `Reader` that returns `None` instead of a list breaks callers |
| Interface segregation | Small interfaces | `Reader` and `Writer`, not one `Storage` with 15 methods |
| Dependency inversion | Depend on abstractions, passed in from outside | A pipeline receives a writer, so tests can pass a fake |

### Patterns you should be able to name

| Pattern | Problem it solves | Problem number |
|---|---|---|
| Factory, registry | Create an object by name or configuration | 26 |
| Strategy | Exchange an algorithm | 27 |
| Observer | Notify many listeners | 28 |
| Builder | Create a complex object step by step | 29 |
| Template method | Fixed process with variable steps | 34 |
| Singleton | Exactly one instance; usually avoid | 25 |
| Circuit breaker | Stop calling a service that is down | 35 |

In an interview, name the *problem* first, then the pattern: "The formats will grow, so I register them by name; that is a factory."

## Core Python: problems 1 to 15

### Python 1. Group and count

**Problem.** Given a list of `(city, amount)`, return per city the number of orders and the total, sorted by total, highest first.

**Example.** `[("BLR", 100), ("MUM", 300), ("BLR", 50)]` → `[("MUM", 1, 300), ("BLR", 2, 150)]`

**Hint.** `defaultdict` with a small list as accumulator.

*Python · Tested*

```python
from collections import defaultdict

def by_city(rows):
    acc = defaultdict(lambda: [0, 0])
    for city, amount in rows:
        acc[city][0] += 1
        acc[city][1] += amount
    return sorted(((c, n, total) for c, (n, total) in acc.items()), key=lambda r: (-r[2], r[0]))

assert by_city([]) == []
print(by_city([("BLR", 100), ("MUM", 300), ("BLR", 50)]))
```

**Output (from an actual run)**

```text
[('MUM', 1, 300), ('BLR', 2, 150)]
```

**Complexity.** O(n + k log k) time for k cities, and O(k) memory.

**Common mistakes.** `defaultdict([0, 0])` fails, because it needs a function. Reading a missing key in a `defaultdict` creates it. Use `.get` if you only want to look.

**Follow-up.** *"The input does not fit in memory."* The solution already works with any iterator, because it keeps only the totals. This is the same idea as partial aggregation in Spark.

### Python 2. Flatten nested data

**Problem.** Flatten nested lists and tuples of any depth. Strings must not be split into letters.

**Example.** `[1, [2, (3, ["ab"])], []]` → `[1, 2, 3, "ab"]`

**Hint.** Recursion with `yield from`.

*Python · Tested*

```python
def flatten(x):
    if isinstance(x, (list, tuple)):
        for item in x:
            yield from flatten(item)
    else:
        yield x

print(list(flatten([1, [2, (3, ["ab"])], []])))
assert list(flatten("abc")) == ["abc"]
```

**Output (from an actual run)**

```text
[1, 2, 3, 'ab']
```

**Complexity.** O(n) elements, and memory proportional to the depth.

**Common mistakes.** Checking for "is iterable" sends strings into endless recursion, since each letter is again a string. Very deep data exceeds the recursion limit (1,000 by default).

**Follow-up.** *"Without recursion?"* Use a stack of iterators.

### Python 3. Process in batches

**Problem.** Write a generator that divides any iterable into lists of at most `n` elements.

**Example.** `batches(range(7), 3)` → `[0,1,2] [3,4,5] [6]`

**Hint.** `itertools.islice` on one iterator.

*Python · Tested*

```python
from itertools import islice

def batches(iterable, n):
    if n < 1:
        raise ValueError("n must be at least 1")
    it = iter(iterable)
    while batch := list(islice(it, n)):
        yield batch

print(*batches(range(7), 3))
assert list(batches([], 3)) == []
```

**Output (from an actual run)**

```text
[0, 1, 2] [3, 4, 5] [6]
```

**Complexity.** O(n) time, and memory for only one batch.

**Common mistakes.** Slicing `data[i:i+n]` needs a list and fails for generators. Without `iter(iterable)`, a list would begin again at the start in each round, and the loop would never end. The check for `n` runs only when the first element is requested, because this is a generator.

**Follow-up.** *"Is this in the standard library?"* Yes, `itertools.batched` since Python 3.12. It returns tuples.

### Python 4. The mutable default

**Problem.** Explain the output of the first function, and correct it.

**Example.** `add_bad(1)` then `add_bad(2)` returns `[1, 2]`

**Hint.** When is the default value created?

*Python · Tested*

```python
def add_bad(x, items=[]):            # the list is created once, when the function is defined
    items.append(x)
    return items

def add(x, items=None):
    items = [] if items is None else list(items)     # also protects the caller's list
    items.append(x)
    return items

print("bad :", add_bad(1), add_bad(2))
mine = [9]
print("good:", add(1), add(2), add(3, mine), "caller still has", mine)
```

**Output (from an actual run)**

```text
bad : [1, 2] [1, 2]
good: [1] [2] [9, 3] caller still has [9]
```

**Complexity.** O(k) for the copy.

**Common mistakes.** `items or []` also replaces an *empty* list that the caller passed on purpose. The first line prints `[1, 2] [1, 2]`, since both results are the same object.

**Follow-up.** *"Does the same happen in dataclasses?"* A dataclass refuses a list as default and requires `field(default_factory=list)`. A normal class attribute has the same problem.

### Python 5. List or generator?

**Problem.** Sum the squares of one million numbers. Measure the peak memory of a list and of a generator.

**Example.** Both give the same sum.

**Hint.** `tracemalloc` measures allocations.

*Python · Tested*

```python
import tracemalloc

def peak(fn):
    tracemalloc.start()
    result = fn()
    _, p = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return result, p

n = 1_000_000
s1, m1 = peak(lambda: sum([i * i for i in range(n)]))
s2, m2 = peak(lambda: sum(i * i for i in range(n)))
assert s1 == s2
print(f"list: {m1 / 1e6:.0f} MB, generator: {m2 / 1e3:.1f} KB")
```

**Output (from an actual run)**

```text
list: 40 MB, generator: 0.8 KB
```

**Complexity.** Both O(n) in time. Memory O(n) against O(1).

**Common mistakes.** A generator can be read only once. The second `sum(gen)` returns 0, without an error. Generators are not always faster; a list is often a little quicker if it fits.

**Follow-up.** *"Where do you see this in Spark?"* `mapPartitions` receives an iterator. If you call `list(it)`, you load the whole partition into the memory of the Python worker.

### Python 6. A timing decorator

**Problem.** Write a decorator `@timed` that records the duration of each call, keeps the name and documentation of the function, and works also if the function raises an error.

**Example.** `load.calls` contains one entry per call.

**Hint.** `functools.wraps` and `try/finally`.

*Python · Tested*

```python
import functools, time

def timed(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        start = time.perf_counter()
        try:
            return fn(*args, **kwargs)
        finally:
            wrapper.calls.append(time.perf_counter() - start)
    wrapper.calls = []
    return wrapper

@timed
def load(n):
    """Load n rows."""
    if n < 0:
        raise ValueError("n")
    return n * 2

print(load(4), load.__name__, "|", load.__doc__)
try: load(-1)
except ValueError: pass
print("recorded calls:", len(load.calls))
```

**Output (from an actual run)**

```text
8 load | Load n rows.
recorded calls: 2
```

**Complexity.** O(1) per call. The list grows with every call, so keep only totals in a long-running service.

**Common mistakes.** Forgetting `return` makes every function return `None`. Without `wraps`, logs show the name `wrapper`. `time.time()` can jump if the clock is adjusted; use `perf_counter`.

**Follow-up.** *"Add a parameter: `@timed(name='x')`."* You need one more level: a function that receives the parameters and returns the decorator (problem 7).

### Python 7. Retry with backoff

**Problem.** Write `@retry(times, base_delay, on)` that repeats a function for certain errors, with exponentially growing waiting time and random jitter. The last error must reach the caller.

**Example.** A function that fails twice succeeds at the third attempt.

**Hint.** Make `sleep` replaceable, so that the test does not wait.

*Python · Tested*

```python
import functools, random, time

def retry(times=3, base_delay=0.5, on=(ConnectionError, TimeoutError), sleep=time.sleep):
    def decorate(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            for attempt in range(1, times + 1):
                try:
                    return fn(*args, **kwargs)
                except on:
                    if attempt == times:
                        raise
                    delay = base_delay * 2 ** (attempt - 1)
                    sleep(delay * random.uniform(0.5, 1.5))
        return wrapper
    return decorate

waits, attempts = [], []
@retry(times=4, base_delay=1, sleep=waits.append)
def call_api():
    attempts.append(1)
    if len(attempts) < 3:
        raise ConnectionError("temporary")
    return "ok"

print(call_api(), "after", len(attempts), "attempts;", len(waits), "waits, growing:", waits[1] > waits[0] * 0.6)
```

**Output (from an actual run)**

```text
ok after 3 attempts; 2 waits, growing: True
```

**Complexity.** At most `times` calls. The total waiting time is about `base_delay × 2^(times−1)`.

**Common mistakes.** Catching `Exception` repeats programming errors as well. Repeating a non-idempotent write creates duplicates. Without jitter, 500 clients retry at the same moment and overload the service again.

**Follow-up.** *"The service is down for an hour."* Retries do not help. Add an upper limit for the total time and a circuit breaker (problem 35).

### Python 8. A context manager

**Problem.** Write a context manager that changes settings temporarily and restores them in every case, also for settings that did not exist before.

**Example.** Inside the block, `shuffle` is 8; afterwards, it is 200 again.

**Hint.** `contextlib.contextmanager` with `try/finally`.

*Python · Tested*

```python
from contextlib import contextmanager

_MISSING = object()

@contextmanager
def temporary(conf: dict, **changes):
    old = {k: conf.get(k, _MISSING) for k in changes}
    conf.update(changes)
    try:
        yield conf
    finally:
        for k, v in old.items():
            if v is _MISSING:
                conf.pop(k, None)
            else:
                conf[k] = v

conf = {"shuffle": 200}
try:
    with temporary(conf, shuffle=8, debug=True):
        print("inside :", conf)
        raise RuntimeError("job failed")
except RuntimeError:
    print("outside:", conf)
```

**Output (from an actual run)**

```text
inside : {'shuffle': 8, 'debug': True}
outside: {'shuffle': 200}
```

**Complexity.** O(number of changes).

**Common mistakes.** Without `finally`, an error leaves the changed settings behind. Using `None` as a sign for "missing" is wrong if `None` is a possible value.

**Follow-up.** *"Write it as a class."* `__enter__` changes and returns; `__exit__(exc_type, exc, tb)` restores and returns `False`, so that the error continues.

### Python 9. Errors that help

**Problem.** Parse rows of the form `"order_id,amount"`. Return the good rows and a list of errors with line number and reason. Do not stop at the first error.

**Example.** `["1,20", "x,5", "3"]` → one good row, two errors.

**Hint.** An own exception with `raise ... from`.

*Python · Tested*

```python
class RowError(ValueError):
    def __init__(self, line_no: int, reason: str):
        super().__init__(f"line {line_no}: {reason}")
        self.line_no, self.reason = line_no, reason

def parse_row(line_no: int, text: str) -> tuple[int, float]:
    parts = text.split(",")
    if len(parts) != 2:
        raise RowError(line_no, f"expected 2 fields, got {len(parts)}")
    try:
        return int(parts[0]), float(parts[1])
    except ValueError as e:
        raise RowError(line_no, str(e)) from e          # keeps the original cause

def parse(lines):
    good, bad = [], []
    for i, text in enumerate(lines, start=1):
        try:
            good.append(parse_row(i, text))
        except RowError as e:
            bad.append(e)
    return good, bad

good, bad = parse(["1,20", "x,5", "3"])
print(good); print(*bad, sep="\n")
```

**Output (from an actual run)**

```text
[(1, 20.0)]
line 2: invalid literal for int() with base 10: 'x'
line 3: expected 2 fields, got 1
```

**Complexity.** O(total length of the text).

**Common mistakes.** `except: pass` hides everything, including Ctrl+C. Returning `None` for errors moves the problem to a place where nobody understands it.

**Follow-up.** *"When should the whole file be rejected?"* Define a limit, for example more than 5% bad rows. A few bad rows are dirt, many are a wrong format.

### Python 10. Typed helper functions

**Problem.** Write `unique_by(items, key)` that keeps the first element per key in the original order, with correct type hints for any type.

**Example.** Unique by first letter: `["ab", "ac", "bc"]` → `["ab", "bc"]`

**Hint.** Type parameters connect input and output.

*Python · Tested*

```python
from collections.abc import Callable, Hashable, Iterable, Iterator
from typing import TypeVar

T = TypeVar("T")

def unique_by(items: Iterable[T], key: Callable[[T], Hashable]) -> Iterator[T]:
    seen: set[Hashable] = set()
    for item in items:
        k = key(item)
        if k not in seen:
            seen.add(k)
            yield item

print(list(unique_by(["ab", "ac", "bc"], key=lambda s: s[0])))
print(list(unique_by([{"id": 1, "v": "a"}, {"id": 1, "v": "b"}], key=lambda r: r["id"])))
```

**Output (from an actual run)**

```text
['ab', 'bc']
[{'id': 1, 'v': 'a'}]
```

**Complexity.** O(n) time and O(k) memory for k different keys.

**Common mistakes.** Type hints are not checked while the program runs. Use mypy or pyright in CI. A list as key raises `TypeError`, because it is not hashable.

**Follow-up.** *"Keep the last element instead of the first?"* `{key(x): x for x in items}.values()`, but then the order is that of the first occurrence of each key.

### Python 11. Remember results

**Problem.** Write a cache decorator with a time limit. A result older than `ttl` seconds is calculated again.

**Example.** With `ttl=10`, calls at seconds 0, 5 and 12 execute the function twice.

**Hint.** Pass the clock as a parameter.

*Python · Tested*

```python
import functools, time

def ttl_cache(ttl, clock=time.monotonic):
    def decorate(fn):
        store = {}
        @functools.wraps(fn)
        def wrapper(*args):
            now = clock()
            hit = store.get(args)
            if hit and now - hit[0] < ttl:
                return hit[1]
            value = fn(*args)
            store[args] = (now, value)
            return value
        return wrapper
    return decorate

now, calls = [0], []
@ttl_cache(ttl=10, clock=lambda: now[0])
def exchange_rate(currency):
    calls.append(currency)
    return 83.0
for t in (0, 5, 12):
    now[0] = t; exchange_rate("USD")
print("function executed", len(calls), "times")
```

**Output (from an actual run)**

```text
function executed 2 times
```

**Complexity.** O(1) per call on average. The memory grows with the number of different arguments.

**Common mistakes.** Caching a mutable result: a caller changes it, and everybody sees the change. No size limit. For simple cases, use `functools.lru_cache(maxsize=…)`.

**Follow-up.** *"Is it safe with threads?"* Two threads may calculate the same value at the same time. This is harmless here, but costs twice. Use a lock per key if the call is expensive.

### Python 12. Parallel downloads with threads

**Problem.** Load many files in parallel. Return the results in the original order. One error must not lose the others.

**Example.** Files a, bad, c → results for a and c, and an error for bad.

**Hint.** `ThreadPoolExecutor`; waiting for the network releases the GIL.

*Python · Tested*

```python
from concurrent.futures import ThreadPoolExecutor
import time

def fetch(name):
    time.sleep(0.05)                                # stands in for network time
    if name == "bad":
        raise IOError("404")
    return f"{name}: 100 rows"

def fetch_all(names, workers=8):
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(fetch, n) for n in names]
    return [(n, None, str(f.exception())) if f.exception() else (n, f.result(), None) for n, f in zip(names, futures)]

start = time.perf_counter()
for r in fetch_all(["a", "bad", "c"] + [f"f{i}" for i in range(13)])[:3]:
    print(r)
print("faster than one after another:", time.perf_counter() - start < 16 * 0.05)
```

**Output (from an actual run)**

```text
('a', 'a: 100 rows', None)
('bad', None, '404')
('c', 'c: 100 rows', None)
faster than one after another: True
```

**Complexity.** About n / workers × waiting time.

**Common mistakes.** `pool.map` raises the first error when you read the results, and the rest is lost. Threads do not accelerate pure Python calculations, because of the GIL. Use processes for these.

**Follow-up.** *"Threads, processes or asyncio?"* Threads for blocking I/O with ordinary libraries. asyncio for thousands of connections with async libraries. Processes for CPU work. In Databricks: Spark, if there is a lot of data.

### Python 13. Limited concurrency with asyncio

**Problem.** Call an API for many IDs with at most `limit` calls at the same time.

**Example.** 10 calls with limit 3: the maximum measured is 3.

**Hint.** `asyncio.Semaphore`.

*Python · Tested*

```python
import asyncio

active = peak = 0
async def call(i):
    global active, peak
    active += 1; peak = max(peak, active)
    await asyncio.sleep(0.01)
    active -= 1
    return i * 10

async def gather_limited(ids, limit):
    sem = asyncio.Semaphore(limit)
    async def guarded(i):
        async with sem:
            return await call(i)
    return await asyncio.gather(*(guarded(i) for i in ids), return_exceptions=True)

print(asyncio.run(gather_limited(range(10), 3)), "peak:", peak)
```

**Output (from an actual run)**

```text
[0, 10, 20, 30, 40, 50, 60, 70, 80, 90] peak: 3
```

**Complexity.** About n / limit × duration of one call.

**Common mistakes.** Calling `time.sleep` or `requests.get` inside `async` code blocks everything. In a notebook, a loop is already running, so use `await gather_limited(...)` and not `asyncio.run`. A million tasks at once need a lot of memory; use a queue with workers.

**Follow-up.** *"Why is `active += 1` safe without a lock?"* asyncio switches only at `await`. With threads, this would be a race condition.

### Python 14. Merge nested configuration

**Problem.** Merge two nested dictionaries. Values of the second win, nested dictionaries are merged, and neither input is changed.

**Example.** `{"a": {"x": 1, "y": 2}}` and `{"a": {"y": 9}}` → `{"a": {"x": 1, "y": 9}}`

**Hint.** Recursion if both values are dictionaries. Think about copies.

*Python · Tested*

```python
from copy import deepcopy

def merge(base: dict, override: dict) -> dict:
    out = deepcopy(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = merge(out[k], v)
        else:
            out[k] = deepcopy(v)
    return out

base = {"job": {"retries": 2, "tags": ["etl"]}, "env": "dev"}
prod = merge(base, {"job": {"retries": 5}, "env": "prod"})
prod["job"]["tags"].append("prod")
print(prod); print(base)
print("shallow:", {**base, "job": {"retries": 5}})
```

**Output (from an actual run)**

```text
{'job': {'retries': 5, 'tags': ['etl', 'prod']}, 'env': 'prod'}
{'job': {'retries': 2, 'tags': ['etl']}, 'env': 'dev'}
shallow: {'job': {'retries': 5}, 'env': 'dev'}
```

**Complexity.** O(size of both). `deepcopy` in every level costs more than necessary for very large configurations.

**Common mistakes.** `{**a, **b}` replaces the entire nested dictionary, so `tags` is lost, as the last line shows. A shallow copy shares inner lists with the original.

**Follow-up.** *"How do you delete a key?"* Agree on a special value, or treat `None` as "remove". Document it.

### Python 15. Merge sorted files

**Problem.** Several files are sorted by time. Create one sorted stream without duplicates (same `(ts, id)`), without loading everything.

**Example.** `[(1,'a'),(3,'c')]` and `[(1,'a'),(2,'b')]` → a, b, c

**Hint.** `heapq.merge` and `itertools.groupby`.

*Python · Tested*

```python
import heapq
from itertools import groupby

def merge_sorted(*streams):
    for key, _group in groupby(heapq.merge(*streams)):
        yield key

print(list(merge_sorted([(1, "a"), (3, "c")], [(1, "a"), (2, "b")], [])))
print("groupby needs sorted input:", [(k, len(list(g))) for k, g in groupby("aabba")])
```

**Output (from an actual run)**

```text
[(1, 'a'), (2, 'b'), (3, 'c')]
groupby needs sorted input: [('a', 2), ('b', 2), ('a', 1)]
```

**Complexity.** O(n log k) for k streams, and memory for one element per stream.

**Common mistakes.** `groupby` groups only *neighbouring* equal elements. Unlike in SQL, the letter `a` appears twice in the second line. `heapq.merge` assumes sorted inputs and does not check it.

**Follow-up.** *"Where does Spark do this?"* In the sort-merge join and when merging spill files: exactly this k-way merge.


## Object orientation: problems 16 to 35

### Python 16. A value object for money

**Problem.** Write an immutable class `Money(amount, currency)`. It supports addition, comparison and use as a dictionary key. Different currencies must raise an error.

**Example.** `Money("10.10") + Money("0.20") == Money("10.30")`

**Hint.** Use `Decimal`, and return `NotImplemented` for foreign types.

*Python · Tested*

```python
from decimal import Decimal
from functools import total_ordering

@total_ordering
class Money:
    __slots__ = ("_amount", "_currency")
    def __init__(self, amount, currency="INR"):
        object.__setattr__(self, "_amount", Decimal(str(amount)).quantize(Decimal("0.01")))
        object.__setattr__(self, "_currency", currency)
    def __setattr__(self, *_):
        raise AttributeError("Money is immutable")
    def _same(self, other):
        if self._currency != other._currency:
            raise ValueError(f"cannot combine {self._currency} and {other._currency}")
    def __add__(self, other):
        if not isinstance(other, Money): return NotImplemented
        self._same(other)
        return Money(self._amount + other._amount, self._currency)
    def __eq__(self, other):
        return isinstance(other, Money) and (self._amount, self._currency) == (other._amount, other._currency)
    def __lt__(self, other):
        if not isinstance(other, Money): return NotImplemented
        self._same(other)
        return self._amount < other._amount
    def __hash__(self): return hash((self._amount, self._currency))
    def __repr__(self): return f"Money({self._amount} {self._currency})"

print(Money("10.10") + Money("0.20"), "| float:", 10.10 + 0.20, "|", 0.1 + 0.2 == 0.3)
print(max(Money(5), Money(7)), len({Money(5), Money("5.00")}))
try: Money(1) + Money(1, "USD")
except ValueError as e: print("ValueError:", e)
```

**Output (from an actual run)**

```text
Money(10.30 INR) | float: 10.299999999999999 | False
Money(7.00 INR) 1
ValueError: cannot combine INR and USD
```

**Complexity.** All operations are O(1).

**Common mistakes.** `float` for money. `__eq__` without `__hash__`. Returning `False` instead of `NotImplemented` in `__lt__`, which prevents Python from asking the other object.

**Follow-up.** *"Can it be shorter?"* `@dataclass(frozen=True, order=True)` does most of it. `sum([Money(1), Money(2)])` also needs `__radd__`, because `sum` begins with 0.

### Python 17. Protect a rule with a property

**Problem.** A `Product` has a price and a discount in percent. The price must be positive, the discount between 0 and 60. `final_price` is calculated and cannot be set.

**Example.** Price 200, discount 25 → 150.

**Hint.** Use the setter in `__init__` as well.

*Python · Tested*

```python
class Product:
    def __init__(self, name, price, discount=0):
        self.name = name
        self.price = price                 # goes through the setter, so the rule applies from the start
        self.discount = discount
    @property
    def price(self): return self._price
    @price.setter
    def price(self, value):
        if value <= 0: raise ValueError("price must be positive")
        self._price = value
    @property
    def discount(self): return self._discount
    @discount.setter
    def discount(self, value):
        if not 0 <= value <= 60: raise ValueError("discount must be between 0 and 60")
        self._discount = value
    @property
    def final_price(self): return round(self._price * (100 - self._discount) / 100, 2)

p = Product("Rice", 200, 25)
print(p.final_price)
for action in (lambda: setattr(p, "discount", 80), lambda: Product("X", -1), lambda: setattr(p, "final_price", 1)):
    try: action()
    except (ValueError, AttributeError) as e: print(type(e).__name__)
```

**Output (from an actual run)**

```text
150.0
ValueError
ValueError
AttributeError
```

**Complexity.** O(1).

**Common mistakes.** `self.price = value` inside the setter calls the setter again, without end. Writing getters and setters for every attribute as in Java: start with a plain attribute, and add a property if a rule appears. Callers do not change.

**Follow-up.** *"Ten attributes need the same check."* Write a descriptor class with `__get__`, `__set__` and `__set_name__`, or use a validation library.

### Python 18. Alternative constructors

**Problem.** Create `Order` objects from a JSON text and from a CSV line. Subclasses must receive objects of their own type. Validate the ID with a helper.

**Example.** `ExpressOrder.from_csv("7,120")` is an `ExpressOrder`.

**Hint.** `cls(...)` instead of `Order(...)`.

*Python · Tested*

```python
import json

class Order:
    def __init__(self, order_id: int, amount: float):
        if not self.valid_id(order_id): raise ValueError(f"bad id {order_id}")
        self.order_id, self.amount = order_id, amount
    @staticmethod
    def valid_id(order_id) -> bool: return isinstance(order_id, int) and order_id > 0
    @classmethod
    def from_json(cls, text):
        d = json.loads(text)
        return cls(int(d["order_id"]), float(d["amount"]))
    @classmethod
    def from_csv(cls, line):
        oid, amount = line.split(",")
        return cls(int(oid), float(amount))
    def __repr__(self): return f"{type(self).__name__}({self.order_id}, {self.amount})"

class ExpressOrder(Order):
    pass

print(Order.from_json('{"order_id": "5", "amount": 99.5}'), ExpressOrder.from_csv("7,120"))
```

**Output (from an actual run)**

```text
Order(5, 99.5) ExpressOrder(7, 120.0)
```

**Complexity.** O(length of the text).

**Common mistakes.** Writing `Order(...)` in the class method, so that subclasses get the wrong type. One `__init__` with ten optional parameters for all formats.

**Follow-up.** *"Is the static method necessary?"* No, a function in the module would do. It is here because the rule belongs to orders, and is easy to find.

### Python 19. Composition instead of inheritance

**Problem.** `CsvS3EncryptedWriter`, `JsonS3Writer`, `CsvLocalWriter`: for every combination there is a class. Restructure this so that 3 formats × 3 stores × 2 options do not need 18 classes.

**Example.** `Writer(CsvFormat(), Memory(), [upper])`

**Hint.** Find the independent dimensions. Each becomes one part.

*Python · Tested*

```python
import json

class CsvFormat:
    def encode(self, rows): return "\n".join([",".join(rows[0])] + [",".join(str(v) for v in r.values()) for r in rows])
class JsonFormat:
    def encode(self, rows): return "\n".join(json.dumps(r) for r in rows)
class Memory:
    def __init__(self): self.files = {}
    def save(self, path, text): self.files[path] = text

class Writer:
    def __init__(self, fmt, store, filters=()):
        self.fmt, self.store, self.filters = fmt, store, list(filters)
    def write(self, path, rows):
        text = self.fmt.encode(rows)
        for f in self.filters:
            text = f(text)
        self.store.save(path, text)

store, rows = Memory(), [{"id": 1, "city": "blr"}]
Writer(CsvFormat(), store).write("a.csv", rows)
Writer(JsonFormat(), store, [str.upper]).write("b.json", rows)
print(store.files)
```

**Output (from an actual run)**

```text
{'a.csv': 'id,city\n1,blr', 'b.json': '{"ID": 1, "CITY": "BLR"}'}
```

**Complexity.** Classes grow as formats + stores + filters (3 + 3 + 2) and not as their product.

**Common mistakes.** Inheriting only to reuse code. The test: is every `CsvWriter` really usable wherever the parent class is expected?

**Follow-up.** *"When is inheritance right?"* For a true "is a" with a stable parent class, for example exceptions, or framework classes that are designed for it.

### Python 20. Readers with an abstract base class

**Problem.** Design readers for CSV and JSON Lines with a common base class. The base class counts rows and rejects empty files. New formats must only implement the parsing.

**Example.** Both return a list of dictionaries.

**Hint.** A normal method in the base class calls the abstract one.

*Python · Tested*

```python
import csv, io, json
from abc import ABC, abstractmethod

class FileReader(ABC):
    def read(self, text: str) -> list[dict]:
        rows = [r for r in self.parse(text)]
        if not rows: raise ValueError(f"{type(self).__name__}: no rows")
        self.count = len(rows)
        return rows
    @abstractmethod
    def parse(self, text: str): ...

class CsvReader(FileReader):
    def parse(self, text): return csv.DictReader(io.StringIO(text))
class JsonLinesReader(FileReader):
    def parse(self, text): return (json.loads(line) for line in text.splitlines() if line.strip())

for reader, text in ((CsvReader(), 'id,name\n1,"Rao, Asha"\n'), (JsonLinesReader(), '{"id": 1}\n\n{"id": 2}\n')):
    print(type(reader).__name__, reader.read(text), reader.count)
class Broken(FileReader): pass
try: Broken()
except TypeError as e: print("TypeError:", str(e)[:58])
```

**Output (from an actual run)**

```text
CsvReader [{'id': '1', 'name': 'Rao, Asha'}] 1
JsonLinesReader [{'id': 1}, {'id': 2}] 2
TypeError: Can't instantiate abstract class Broken without an impleme
```

**Complexity.** O(size of the file). Rows are collected in memory. For large files, return an iterator and count while reading.

**Common mistakes.** Parsing CSV with `split(",")`, which breaks at "Rao, Asha". An abstract method that nobody calls.

**Follow-up.** *"Test it without files."* It accepts text, so the test is one line. Separating the opening of files from parsing makes this possible.

### Python 21. Sinks with a protocol

**Problem.** A function writes metrics to any target that has `emit(name, value)`. The targets come from different teams and share no base class. Failure of one target must not stop the others.

**Example.** One list sink, one broken sink.

**Hint.** `typing.Protocol` with `runtime_checkable`.

*Python · Tested*

```python
from typing import Protocol, runtime_checkable

@runtime_checkable
class MetricSink(Protocol):
    def emit(self, name: str, value: float) -> None: ...

class ListSink:
    def __init__(self): self.data = []
    def emit(self, name, value): self.data.append((name, value))
class BrokenSink:
    def emit(self, name, value): raise ConnectionError("metrics server down")

def publish(metrics: dict[str, float], sinks: list[MetricSink]) -> list[str]:
    errors = []
    for sink in sinks:
        if not isinstance(sink, MetricSink): raise TypeError(f"{type(sink).__name__} has no emit()")
        for name, value in metrics.items():
            try: sink.emit(name, value)
            except Exception as e:
                errors.append(f"{type(sink).__name__}: {e}"); break
    return errors

ok = ListSink()
print(publish({"rows": 120, "bad": 3}, [BrokenSink(), ok]), ok.data)
print(isinstance("text", MetricSink))
```

**Output (from an actual run)**

```text
['BrokenSink: metrics server down'] [('rows', 120), ('bad', 3)]
False
```

**Complexity.** O(metrics × sinks).

**Common mistakes.** `isinstance` with a protocol checks only that the method *exists*, not its parameters. Catching every error is acceptable here, because metrics must never stop the data pipeline. For the data itself, it would be wrong.

**Follow-up.** *"ABC or Protocol?"* Protocol, because we do not control the classes of the other teams.

### Python 22. Method resolution order

**Problem.** Predict the order of the calls in a diamond inheritance, then explain `super()`.

**Example.** `Job(Logged, Retried)`, both derive from `Base`.

**Hint.** Print `Job.__mro__`.

*Python · Tested*

```python
class Base:
    def run(self): return ["Base"]
class Logged(Base):
    def run(self): return ["Logged"] + super().run()
class Retried(Base):
    def run(self): return ["Retried"] + super().run()
class Job(Logged, Retried):
    def run(self): return ["Job"] + super().run()

print(Job().run())
print(" -> ".join(c.__name__ for c in Job.__mro__))
```

**Output (from an actual run)**

```text
['Job', 'Logged', 'Retried', 'Base']
Job -> Logged -> Retried -> Base -> object
```

**Complexity.** Not relevant. Python calculates the order once per class (C3 linearisation).

**Common mistakes.** Believing that `super()` in `Logged` calls `Base`. In a `Job` object, the next class after `Logged` is `Retried`. If one class forgets `super()`, the chain ends there, and `Retried` would never run.

**Follow-up.** *"Do you use this in practice?"* Rarely. Small *mixins* are acceptable. For combinations of behaviour, I prefer composition or decorators, because the order is then visible.

### Python 23. Dataclasses in depth

**Problem.** Model a pipeline configuration: name, a list of tables with a safe default, a schedule. It must be immutable, comparable and validated. The derived field `key` is not a parameter.

**Example.** `replace(cfg, schedule="hourly")` creates a changed copy.

**Hint.** `frozen`, `field(default_factory=…)`, `__post_init__`.

*Python · Tested*

```python
from dataclasses import asdict, dataclass, field, replace

@dataclass(frozen=True, slots=True)
class PipelineConfig:
    name: str
    tables: tuple[str, ...] = ()
    schedule: str = "daily"
    key: str = field(init=False, repr=False)
    def __post_init__(self):
        if self.schedule not in {"hourly", "daily"}: raise ValueError(f"unknown schedule {self.schedule!r}")
        object.__setattr__(self, "tables", tuple(self.tables))          # accept a list, store a tuple
        object.__setattr__(self, "key", self.name.lower().replace(" ", "_"))

a = PipelineConfig("Orders Load", ["orders", "items"])
b = replace(a, schedule="hourly")
print(a, b.key, a == PipelineConfig("Orders Load", ("orders", "items")), len({a, b}))
print(asdict(b))
```

**Output (from an actual run)**

```text
PipelineConfig(name='Orders Load', tables=('orders', 'items'), schedule='daily') orders_load True 2
{'name': 'Orders Load', 'tables': ('orders', 'items'), 'schedule': 'hourly', 'key': 'orders_load'}
```

**Complexity.** O(number of fields) for creation, comparison and hash.

**Common mistakes.** `frozen=True` prevents a new assignment, but a *list* inside could still be changed. Therefore the tuple. `tables: list = []` raises an error in a dataclass.

**Follow-up.** *"Dataclass, NamedTuple or Pydantic?"* Dataclass inside the program. Pydantic for external data that must be converted and validated. NamedTuple for small, tuple-like records.

### Python 24. A class that behaves like a collection

**Problem.** Write a `Schema` class: `len(schema)`, iteration, `"id" in schema`, `schema["id"]`, `schema1 - schema2` for missing columns, and a readable representation.

**Example.** `Schema(id="int") - Schema()` → `{"id": "int"}`

**Hint.** Special methods.

*Python · Tested*

```python
class Schema:
    def __init__(self, **columns): self._c = dict(columns)
    def __len__(self): return len(self._c)
    def __iter__(self): return iter(self._c.items())
    def __contains__(self, name): return name in self._c
    def __getitem__(self, name):
        try: return self._c[name]
        except KeyError: raise KeyError(f"no column {name!r}; available: {sorted(self._c)}") from None
    def __sub__(self, other): return {n: t for n, t in self if n not in other}
    def __eq__(self, other): return isinstance(other, Schema) and self._c == other._c
    __hash__ = None
    def __repr__(self): return "Schema(" + ", ".join(f"{n}: {t}" for n, t in self) + ")"

src, tgt = Schema(id="int", city="string", amount="decimal"), Schema(id="int", city="string")
print(src, len(src), "city" in src, src["id"], src - tgt)
try: tgt["amount"]
except KeyError as e: print(e)
```

**Output (from an actual run)**

```text
Schema(id: int, city: string, amount: decimal) 3 True int {'amount': 'decimal'}
"no column 'amount'; available: ['city', 'id']"
```

**Complexity.** Access and `in` O(1), difference O(n).

**Common mistakes.** Without `__contains__`, `in` uses the iteration, which here returns pairs, so `"city" in src` would be false. `__len__` also decides about truth: an empty schema is false in `if schema:`.

**Follow-up.** *"Add type changes to the comparison."* Return three groups: added, removed, changed. That is the core of a schema drift check.

### Python 25. Singleton, and why to avoid it

**Problem.** Ensure that an expensive client is created only once, also with several threads. Then name the disadvantages and a better way.

**Example.** `get_client() is get_client()`

**Hint.** A cached function is often enough.

*Python · Tested*

```python
import threading
from functools import lru_cache

class Client:
    created = 0
    def __init__(self): Client.created += 1

class ClientProvider:
    _instance, _lock = None, threading.Lock()
    @classmethod
    def get(cls):
        if cls._instance is None:                 # quick check without the lock
            with cls._lock:
                if cls._instance is None:         # second check inside the lock
                    cls._instance = Client()
        return cls._instance

threads = [threading.Thread(target=ClientProvider.get) for _ in range(20)]
[t.start() for t in threads]; [t.join() for t in threads]
print("created:", Client.created)

@lru_cache(maxsize=None)
def get_client(): return Client()
print(get_client() is get_client())
```

**Output (from an actual run)**

```text
created: 1
True
```

**Complexity.** O(1).

**Common mistakes.** Global state makes tests depend on each other, and hides dependencies: a function does not show that it needs the client. In Spark, each executor process has its own instance, so "exactly one" is never true for a cluster.

**Follow-up.** *"What is better?"* Create the object once at the start of the program, and pass it to those who need it. That is dependency injection without a framework. A Python module is also created only once.

### Python 26. Connector registry (factory)

**Problem.** Connectors are created from configuration: `{"type": "csv", "path": …}`. Adding a connector must not require any change to existing code.

**Example.** `create({"type": "csv", "path": "a.csv"})`

**Hint.** A decorator that registers the class.

*Python · Tested*

```python
REGISTRY: dict[str, type] = {}

def connector(name):
    def register(cls):
        if name in REGISTRY: raise ValueError(f"{name!r} is already registered by {REGISTRY[name].__name__}")
        REGISTRY[name] = cls
        return cls
    return register

def create(config: dict):
    options = dict(config)                       # do not change the caller's dictionary
    kind = options.pop("type")
    try: cls = REGISTRY[kind]
    except KeyError: raise ValueError(f"unknown type {kind!r}, choose from {sorted(REGISTRY)}") from None
    return cls(**options)

@connector("csv")
class CsvSource:
    def __init__(self, path, sep=","): self.path, self.sep = path, sep
@connector("kafka")
class KafkaSource:
    def __init__(self, topic): self.topic = topic

src = create({"type": "csv", "path": "a.csv", "sep": ";"})
print(type(src).__name__, src.path, src.sep)
try: create({"type": "ftp"})
except ValueError as e: print(e)
```

**Output (from an actual run)**

```text
CsvSource a.csv ;
unknown type 'ftp', choose from ['csv', 'kafka']
```

**Complexity.** O(1) per creation.

**Common mistakes.** A class is registered only when its module is *imported*. A forgotten import gives "unknown type". `eval(config["type"])` instead of a registry is a security hole.

**Follow-up.** *"How do external packages add connectors?"* With entry points in `pyproject.toml`, which are found through `importlib.metadata`.

### Python 27. Strategy: delivery fee

**Problem.** The delivery fee depends on the campaign: normal (₹25, free from ₹500), rain (+₹20), members (always free). The rules change every month.

**Example.** Basket 300: normal 25, rain 45, member 0.

**Hint.** In Python, a strategy can be a function.

*Python · Tested*

```python
from typing import Callable

Fee = Callable[[float], float]

def normal(basket: float) -> float: return 0 if basket >= 500 else 25
def member(basket: float) -> float: return 0
def surcharge(extra: float, base: Fee) -> Fee:              # a strategy built from another
    return lambda basket: base(basket) + extra

class Checkout:
    def __init__(self, fee: Fee): self.fee = fee
    def total(self, basket: float) -> float:
        if basket <= 0: raise ValueError("empty basket")
        return basket + self.fee(basket)

for name, fee in {"normal": normal, "rain": surcharge(20, normal), "member": member}.items():
    print(name, [Checkout(fee).total(b) for b in (300, 600)])
```

**Output (from an actual run)**

```text
normal [325, 600]
rain [345, 620]
member [300, 600]
```

**Complexity.** O(1).

**Common mistakes.** One class with a chain of `if campaign == …`, which must be changed and tested completely each month. Creating a class with one method and no state for each strategy.

**Follow-up.** *"When is a class better?"* If a strategy has several methods, state or configuration, for example a retry policy.

### Python 28. Observer: pipeline events

**Problem.** A pipeline reports events (`started`, `failed`, `finished`). Listeners register for certain events. An error in a listener must not disturb the pipeline.

**Example.** An alert is sent only for `failed`.

**Hint.** A dictionary from event name to a list of functions.

*Python · Tested*

```python
from collections import defaultdict

class EventBus:
    def __init__(self): self._subs, self.errors = defaultdict(list), []
    def on(self, event, fn):
        self._subs[event].append(fn)
        return lambda: self._subs[event].remove(fn)          # call it to unsubscribe
    def emit(self, event, **data):
        for fn in list(self._subs[event]):                   # copy: a listener may unsubscribe itself
            try: fn(**data)
            except Exception as e: self.errors.append((event, repr(e)))

def run(bus, job, work):
    bus.emit("started", job=job)
    try: rows = work()
    except Exception as e:
        bus.emit("failed", job=job, error=str(e)); raise
    bus.emit("finished", job=job, rows=rows)

bus, log = EventBus(), []
bus.on("finished", lambda job, rows: log.append(f"{job}: {rows} rows"))
bus.on("finished", lambda job, rows: 1 / 0)                  # a broken listener
bus.on("failed", lambda job, error: log.append(f"ALERT {job}: {error}"))
run(bus, "orders", lambda: 120)
try: run(bus, "items", lambda: int("x"))
except ValueError: pass
print(log, bus.errors, sep="\n")
```

**Output (from an actual run)**

```text
['orders: 120 rows', "ALERT items: invalid literal for int() with base 10: 'x'"]
[('finished', "ZeroDivisionError('division by zero')")]
```

**Complexity.** O(number of listeners) per event.

**Common mistakes.** Listeners run in the same thread, so a slow one delays the pipeline. Swallowing the error of the *job* itself: `raise` is important. Listeners that are never removed keep objects in memory.

**Follow-up.** *"And between systems?"* The same idea with a message bus such as Event Hubs, where the listeners are independent processes.

### Python 29. Builder for SQL queries

**Problem.** Build a `SELECT` step by step with method chaining. Values must be passed as parameters, never inserted into the text. Each step returns a new object.

**Example.** `Query("orders").where("status = ?", "DELIVERED").limit(10).build()`

**Hint.** An immutable builder with `replace`.

*Python · Tested*

```python
from dataclasses import dataclass, replace

@dataclass(frozen=True)
class Query:
    table: str
    columns: tuple = ("*",)
    conditions: tuple = ()
    params: tuple = ()
    max_rows: int | None = None
    def select(self, *cols): return replace(self, columns=cols)
    def where(self, condition, *params):
        if condition.count("?") != len(params): raise ValueError("number of ? and values differ")
        return replace(self, conditions=self.conditions + (condition,), params=self.params + params)
    def limit(self, n): return replace(self, max_rows=n)
    def build(self):
        sql = f"SELECT {', '.join(self.columns)} FROM {self.table}"
        if self.conditions: sql += " WHERE " + " AND ".join(f"({c})" for c in self.conditions)
        if self.max_rows is not None: sql += f" LIMIT {int(self.max_rows)}"
        return sql, self.params

base = Query("orders").where("status = ?", "DELIVERED")
print(base.where("amount > ? OR vip = ?", 500, True).select("order_id", "amount").limit(10).build())
print(base.build())
```

**Output (from an actual run)**

```text
('SELECT order_id, amount FROM orders WHERE (status = ?) AND (amount > ? OR vip = ?) LIMIT 10', ('DELIVERED', 500, True))
('SELECT * FROM orders WHERE (status = ?)', ('DELIVERED',))
```

**Complexity.** Each step copies the tuples, O(number of conditions).

**Common mistakes.** Without the brackets around each condition, `a AND b OR c` changes its meaning. With a mutable builder, `base` would be changed by the first query. Inserting values with f-strings allows SQL injection. Note that `table` and `columns` cannot be parameters, so they must come from a trusted list.

**Follow-up.** *"In Spark?"* `spark.sql("… WHERE status = :s", args={"s": "DELIVERED"})`.

### Python 30. A validation engine

**Problem.** Write an engine that checks rows against rules. New rules must not change the engine. The result contains the good rows, the rejected rows with *all* reasons, and a count per rule.

**Example.** A row with a missing ID and a negative amount has two reasons.

**Hint.** A rule is a name plus a function that returns true or false.

*Python · Tested*

```python
from collections import Counter
from dataclasses import dataclass, field
from typing import Callable

@dataclass(frozen=True)
class Rule:
    name: str
    check: Callable[[dict], bool]
    severity: str = "reject"                               # "reject" or "warn"

def not_null(col): return Rule(f"{col}_not_null", lambda r: r.get(col) is not None)
def between(col, lo, hi): return Rule(f"{col}_between_{lo}_{hi}", lambda r: r.get(col) is not None and lo <= r[col] <= hi)

@dataclass
class Report:
    good: list = field(default_factory=list)
    rejected: list = field(default_factory=list)
    failures: Counter = field(default_factory=Counter)

def validate(rows, rules) -> Report:
    rep = Report()
    for row in rows:
        failed = []
        for rule in rules:
            try: ok = rule.check(row)
            except Exception: ok = False                   # a rule that cannot be evaluated has failed
            if not ok:
                rep.failures[rule.name] += 1
                if rule.severity == "reject": failed.append(rule.name)
        if failed: rep.rejected.append((row, failed))
        else: rep.good.append(row)
    return rep

rules = [not_null("order_id"), between("amount", 0, 10_000), Rule("upi_only", lambda r: r["method"] == "UPI", "warn")]
rep = validate([{"order_id": 1, "amount": 50, "method": "UPI"}, {"order_id": None, "amount": -5, "method": "UPI"}, {"order_id": 3, "amount": 80}], rules)
print(rep.good, rep.rejected, dict(rep.failures), sep="\n")
```

**Output (from an actual run)**

```text
[{'order_id': 1, 'amount': 50, 'method': 'UPI'}, {'order_id': 3, 'amount': 80}]
[({'order_id': None, 'amount': -5, 'method': 'UPI'}, ['order_id_not_null', 'amount_between_0_10000'])]
{'order_id_not_null': 1, 'amount_between_0_10000': 1, 'upi_only': 1}
```

**Complexity.** O(rows × rules).

**Common mistakes.** Stopping at the first failed rule, so that the source team corrects one problem per day. Treating a missing value as "passed".

**Follow-up.** *"Convert it to Spark."* Each rule becomes a SQL expression, and all are evaluated in one pass: `array_compact(array(when(~expr("…"), "name"), …))`. This is what problem 59 and pipeline expectations do.

### Python 31. A pluggable ingestion framework

**Problem.** Design a small framework: a source yields batches, transformations change them, a sink writes them. A checkpoint makes sure that a restarted run continues after the last successful batch.

**Example.** The run fails at batch 2 and continues there.

**Hint.** Protocols for the parts, and save the checkpoint *after* the write.

*Python · Tested*

```python
from typing import Callable, Iterable, Protocol

class Source(Protocol):
    def batches(self, after: int) -> Iterable[tuple[int, list[dict]]]: ...
class Sink(Protocol):
    def write(self, batch_id: int, rows: list[dict]) -> None: ...

class ListSource:
    def __init__(self, data): self.data = data
    def batches(self, after): return ((i, rows) for i, rows in enumerate(self.data) if i > after)

class IdempotentSink:
    """Replaces a batch with the same ID, so a repeated write does no harm."""
    def __init__(self): self.store = {}
    def write(self, batch_id, rows): self.store[batch_id] = rows

class Ingestion:
    def __init__(self, source: Source, sink: Sink, steps: list[Callable], checkpoint: dict):
        self.source, self.sink, self.steps, self.checkpoint = source, sink, steps, checkpoint
    def run(self) -> int:
        done = 0
        for batch_id, rows in self.source.batches(after=self.checkpoint.get("last", -1)):
            for step in self.steps:
                rows = step(rows)
            self.sink.write(batch_id, rows)
            self.checkpoint["last"] = batch_id               # only after a successful write
            done += 1
        return done

state, fail_once = {}, {"armed": True}
def parse(rows): return [{**r, "amount": float(r["amount"])} for r in rows]
def flaky(rows):
    if rows[0]["id"] == 3 and fail_once.pop("armed", False): raise RuntimeError("network")
    return rows
sink = IdempotentSink()
job = Ingestion(ListSource([[{"id": 1, "amount": "5"}], [{"id": 2, "amount": "7"}], [{"id": 3, "amount": "9"}]]), sink, [parse, flaky], state)
try: job.run()
except RuntimeError as e: print("failed:", e, "| checkpoint:", state)
print("second run processed", job.run(), "batch | total rows:", sum(map(len, sink.store.values())))
```

**Output (from an actual run)**

```text
failed: network | checkpoint: {'last': 1}
second run processed 1 batch | total rows: 3
```

**Complexity.** O(rows × steps), and memory for one batch.

**Common mistakes.** Saving the checkpoint before the write loses data after a crash (at-most-once). Saving it afterwards can repeat a batch (at-least-once). Together with an idempotent sink, the effect is exactly-once. This is how Structured Streaming works.

**Follow-up.** *"Where do you store the checkpoint?"* Durable, and ideally in the same transaction as the data. `txnAppId` and `txnVersion` in Delta do that.

### Python 32. A configuration-driven pipeline

**Problem.** The steps of a pipeline and their dependencies are defined in configuration. Execute them in the right order, pass results on, and report cycles and unknown names clearly.

**Example.** `report` needs `clean`, and `clean` needs `load`.

**Hint.** `graphlib.TopologicalSorter` from the standard library.

*Python · Tested*

```python
from graphlib import CycleError, TopologicalSorter

STEPS = {}
def step(fn): STEPS[fn.__name__] = fn; return fn

@step
def load(inputs, rows): return list(range(rows))
@step
def keep_even(inputs): return [x for x in next(iter(inputs.values())) if x % 2 == 0]
@step
def total(inputs, scale=1): return sum(sum(v) for v in inputs.values()) * scale

def run(config: dict) -> dict:
    for name, c in config.items():
        if c["use"] not in STEPS: raise ValueError(f"{name}: unknown step {c['use']!r}")
        for d in c.get("needs", []):
            if d not in config: raise ValueError(f"{name}: needs unknown task {d!r}")
    try: order = list(TopologicalSorter({n: c.get("needs", []) for n, c in config.items()}).static_order())
    except CycleError as e: raise ValueError(f"cycle: {' -> '.join(e.args[1])}") from e
    results = {}
    for name in order:
        c = config[name]
        results[name] = STEPS[c["use"]]({d: results[d] for d in c.get("needs", [])}, **c.get("args", {}))
    return results

config = {"report": {"use": "total", "needs": ["clean"], "args": {"scale": 10}},
          "clean": {"use": "keep_even", "needs": ["raw"]}, "raw": {"use": "load", "args": {"rows": 7}}}
print(run(config))
try: run({"a": {"use": "keep_even", "needs": ["b"]}, "b": {"use": "keep_even", "needs": ["a"]}})
except ValueError as e: print(e)
```

**Output (from an actual run)**

```text
{'raw': [0, 1, 2, 3, 4, 5, 6], 'clean': [0, 2, 4, 6], 'report': 120}
cycle: a -> b -> a
```

**Complexity.** O(tasks + dependencies) for the order.

**Common mistakes.** Checking the configuration only during the run, so that an error appears after two hours. Building a complete programming language in YAML: if the configuration needs `if` and loops, write Python.

**Follow-up.** *"Execute independent tasks in parallel."* `TopologicalSorter` supports this with `prepare()`, `get_ready()` and `done()`. Combine it with a thread pool.

### Python 33. Refactor a class that does everything

**Problem.** This class loads, checks, calculates, saves and sends an email. Restructure it so that the calculation can be tested without a network or database.

**Example.** `OrderJob().run()` with 80 lines and hidden dependencies.

**Hint.** Separate decisions (pure functions) from effects (I/O).

*Python · Tested*

```python
from dataclasses import dataclass

# Before, shortened:
#   class OrderJob:
#       def run(self):
#           rows = requests.get(URL).json(); rows = [r for r in rows if r["amount"] > 0]
#           total = sum(...); psycopg.connect(DSN).execute("INSERT ..."); smtplib.SMTP(...).send(...)

@dataclass(frozen=True)
class Summary:
    orders: int
    revenue: float
    rejected: int
    @property
    def needs_alert(self): return self.rejected > 0.1 * (self.orders + self.rejected)

def summarise(rows: list[dict]) -> Summary:                  # pure: same input, same output
    good = [r for r in rows if r.get("amount", 0) > 0]
    return Summary(len(good), sum(r["amount"] for r in good), len(rows) - len(good))

class OrderJob:                                              # thin: only connects the parts
    def __init__(self, fetch, save, notify): self.fetch, self.save, self.notify = fetch, save, notify
    def run(self) -> Summary:
        s = summarise(self.fetch())
        self.save(s)
        if s.needs_alert: self.notify(f"{s.rejected} orders rejected")
        return s

saved, mails = [], []
result = OrderJob(lambda: [{"amount": 100}, {"amount": 50}, {"amount": -1}, {}], saved.append, mails.append).run()
print(result, mails)
assert summarise([]).needs_alert is False                    # an edge case, tested in one line
```

**Output (from an actual run)**

```text
Summary(orders=2, revenue=150, rejected=2) ['2 orders rejected']
```

**Complexity.** Unchanged. The gain is in testing and changing.

**Common mistakes.** Splitting into ten classes with one method each. Two or three parts are often enough. Testing by replacing internals with mocks, instead of passing dependencies in.

**Follow-up.** *"Which SOLID principles do you see?"* Single responsibility (calculate, save and notify are separate) and dependency inversion (the job receives functions, not concrete clients).

### Python 34. Template method: a job with a fixed process

**Problem.** Every job must log its start and end, measure the duration, always clean up, and return a result object. Teams only write `execute()`.

**Example.** A failed job also cleans up and reports its status.

**Hint.** The base class controls the process and calls hooks.

*Python · Tested*

```python
from abc import ABC, abstractmethod
from dataclasses import dataclass
import time

@dataclass
class Result:
    job: str
    status: str
    rows: int = 0
    error: str | None = None
    seconds: float = 0.0

class Job(ABC):
    def run(self) -> Result:                                 # final: subclasses do not override it
        start, res = time.perf_counter(), Result(type(self).__name__, "RUNNING")
        try:
            self.setup()
            res.rows = self.execute()
            res.status = "SUCCESS"
        except Exception as e:
            res.status, res.error = "FAILED", f"{type(e).__name__}: {e}"
        finally:
            self.cleanup()
            res.seconds = round(time.perf_counter() - start, 1)
        return res
    def setup(self): pass                                    # optional hooks
    def cleanup(self): pass
    @abstractmethod
    def execute(self) -> int: ...

log = []
class LoadOrders(Job):
    def execute(self): return 120
class LoadItems(Job):
    def setup(self): log.append("open connection")
    def execute(self): raise ConnectionError("timeout")
    def cleanup(self): log.append("close connection")

print(LoadOrders().run()); print(LoadItems().run()); print(log)
```

**Output (from an actual run)**

```text
Result(job='LoadOrders', status='SUCCESS', rows=120, error=None, seconds=0.0)
Result(job='LoadItems', status='FAILED', rows=0, error='ConnectionError: timeout', seconds=0.0)
['open connection', 'close connection']
```

**Complexity.** O(1) in addition to the work.

**Common mistakes.** A base class that swallows errors: the *caller* must look at the status, and a job in Databricks must raise at the end so that the task turns red. If `cleanup` itself fails, it hides the original error.

**Follow-up.** *"Inheritance again?"* Here it fits: the process is fixed, and each job *is a* job. The alternative is a function `run_job(execute, setup, cleanup)`.

### Python 35. Circuit breaker

**Problem.** After `limit` errors in a row, stop calling a service for `pause` seconds. Then allow one test call. If it succeeds, continue normally.

**Example.** States: closed → open → half-open → closed.

**Hint.** Store the number of failures and the time of opening.

*Python · Tested*

```python
class CircuitOpen(Exception): pass

class CircuitBreaker:
    def __init__(self, limit=3, pause=30, clock=None):
        import time
        self.limit, self.pause, self.clock = limit, pause, clock or time.monotonic
        self.failures, self.opened_at = 0, None
    @property
    def state(self):
        if self.opened_at is None: return "closed"
        return "half-open" if self.clock() - self.opened_at >= self.pause else "open"
    def call(self, fn, *args):
        if self.state == "open": raise CircuitOpen("service is paused")
        trial = self.state == "half-open"
        try: result = fn(*args)
        except Exception:
            self.failures += 1
            if trial or self.failures >= self.limit: self.opened_at = self.clock()
            raise
        self.failures, self.opened_at = 0, None
        return result

now, healthy, history = [0], [False], []
cb = CircuitBreaker(limit=2, pause=30, clock=lambda: now[0])
def service():
    if not healthy[0]: raise ConnectionError
    return "ok"
for t, h in [(0, False), (1, False), (2, False), (32, False), (40, True), (63, True)]:
    now[0], healthy[0] = t, h
    try: out = cb.call(service)
    except Exception as e: out = type(e).__name__
    history.append(f"t={t}: {out}, {cb.state}")
print(*history, sep="\n")
```

**Output (from an actual run)**

```text
t=0: ConnectionError, closed
t=1: ConnectionError, open
t=2: CircuitOpen, open
t=32: ConnectionError, open
t=40: CircuitOpen, open
t=63: ok, closed
```

**Complexity.** O(1) per call.

**Common mistakes.** Counting input errors (HTTP 400) as failures of the service. Forgetting threads: in the half-open state, only one call should get through, which needs a lock.

**Follow-up.** *"Combine it with retry."* The breaker sits inside, retry outside, and retry must not repeat `CircuitOpen`. For a pipeline: stop the task and let the next scheduled run try again.

## Data structures and algorithms: problems 36 to 50

Data engineering interviews ask fewer algorithm puzzles than general software interviews, but product companies still use one round for them. These 15 cover the patterns that come up most: hash map, sliding window, intervals, heap, stack, binary search, graph, dynamic programming and union-find. Each one is tied to a data problem where the pattern really appears.

### Python 36. Two items for a gift card

**Problem.** A gift card has a fixed value. Find the positions of two different items whose prices add up to exactly this value. Return `None` if there are none.

**Example.** Prices `[72, 28, 55, 45, 30]` and value 100 give `(0, 1)`.

**Hint.** For each price, you know the partner you need. Remember what you have already seen.

*Python · Tested*

```python
def two_items(prices, value):
    seen = {}                                   # price -> position
    for i, p in enumerate(prices):
        if value - p in seen:                   # check before storing: an item is not its own partner
            return seen[value - p], i
        seen[p] = i
    return None

assert two_items([72, 28, 55, 45, 30], 100) == (0, 1)
assert two_items([50], 100) is None             # one item must not be used twice
assert two_items([50, 50], 100) == (0, 1)
assert two_items([], 100) is None
print(two_items([10, 55, 72, 45], 100))
```

**Output (from an actual run)**

```text
(1, 3)
```

**Complexity.** O(n) time and O(n) memory. The version with two loops is O(n²).

**Common mistakes.** Storing the price before the check, so 50 pairs with itself. Using `float` for money: `0.1 + 0.2 != 0.3`. Work in paise as integers.

**Follow-up.** *"The list is sorted and memory is short."* Use two pointers, one at each end. If the sum is too small, move the left one; if it is too large, move the right one. O(n) time and O(1) memory.

### Python 37. Longest run of different products

**Problem.** A customer views products one after another. Find the length of the longest stretch in which no product repeats.

**Example.** `milk, bread, milk, eggs, tea, bread` gives 4 (`milk, eggs, tea, bread`).

**Hint.** Use a window. If a product repeats *inside* the window, move the start behind its last position.

*Python · Tested*

```python
def longest_distinct(views):
    last, start, best = {}, 0, 0
    for i, v in enumerate(views):
        if last.get(v, -1) >= start:            # repeated inside the current window
            start = last[v] + 1
        last[v] = i
        best = max(best, i - start + 1)
    return best

assert longest_distinct([]) == 0
assert longest_distinct(["a", "a", "a"]) == 1
assert longest_distinct(list("abba")) == 2      # the start must never move backwards
print(longest_distinct(["milk", "bread", "milk", "eggs", "tea", "bread"]))
```

**Output (from an actual run)**

```text
4
```

**Complexity.** O(n) time. Memory is O(k) for k different products.

**Common mistakes.** Writing `if v in last` without comparing with `start`. For `abba`, the start then jumps back from 2 to 1 and the result is 3, which is wrong. That is why this test is in the solution.

**Follow-up.** *"At most two different products in the window."* Keep a counter of the products in the window, and move the start until the counter has at most two keys. The same frame solves many window problems.

### Python 38. Merge overlapping intervals

**Problem.** Riders report the periods in which they were online. Merge overlapping and touching periods, then calculate the total online time.

**Example.** `(9,11), (10,12), (14,15), (12,13)` gives `(9,13), (14,15)` and 5 hours.

**Hint.** Sort by start. Then you only need to compare with the last merged interval.

*Python · Tested*

```python
def merge(intervals):
    out = []
    for start, end in sorted(intervals):
        if out and start <= out[-1][1]:
            out[-1][1] = max(out[-1][1], end)   # max: the new interval may lie completely inside
        else:
            out.append([start, end])
    return [tuple(x) for x in out]

assert merge([]) == []
assert merge([(1, 10), (2, 3)]) == [(1, 10)]    # contained interval
online = merge([(9, 11), (10, 12), (14, 15), (12, 13)])
print(online, "hours:", sum(e - s for s, e in online))
```

**Output (from an actual run)**

```text
[(9, 13), (14, 15)] hours: 5
```

**Complexity.** O(n log n) for the sort. Memory is O(n).

**Common mistakes.** Setting the end to `end` instead of the maximum. Not asking whether touching intervals count as one (`<=` or `<`).

**Follow-up.** *"Do it in SQL."* This is gaps and islands: a running maximum of the earlier end times marks the start of a new island, and a running sum of the marks gives the island number.

### Python 39. Top K search terms

**Problem.** Return the `k` most frequent search terms. If the counts are equal, sort alphabetically.

**Example.** `milk ×3, atta ×2, eggs ×2, tea ×1` with k = 2 gives `milk, atta`.

**Hint.** You do not need to sort everything. A heap of size `k` is enough.

*Python · Tested*

```python
import heapq
from collections import Counter

def top_k(terms, k):
    return heapq.nsmallest(k, Counter(terms).items(), key=lambda x: (-x[1], x[0]))

terms = ["eggs", "milk", "atta", "milk", "tea", "eggs", "atta", "milk"]
assert top_k(terms, 2) == [("milk", 3), ("atta", 2)]
assert top_k([], 3) == [] and len(top_k(terms, 99)) == 4
print(top_k(terms, 3))
```

**Output (from an actual run)**

```text
[('milk', 3), ('atta', 2), ('eggs', 2)]
```

**Complexity.** O(n + m log k) for n events and m different terms. Sorting everything is O(m log m).

**Common mistakes.** `Counter.most_common(k)` returns ties in the order of first appearance. The result then depends on the input order, and a test fails from time to time.

**Follow-up.** *"The terms do not fit in memory."* Partition by a hash of the term, count each partition, take the top k of each partition and combine them. This is correct because each term is in only one partition. Spark does exactly this. If an approximate answer is enough, use Count-Min Sketch or `approx_top_k`.

### Python 40. Group anagrams

**Problem.** Suppliers write the words of a product name in a different order. Group strings that contain the same words, regardless of order and case.

**Example.** `"Amul Milk"`, `"milk amul"` and `"Milk Bread"` form two groups.

**Hint.** Find a *canonical key* that is the same for all members of a group.

*Python · Tested*

```python
from collections import defaultdict

def group_by_key(items, key):
    groups = defaultdict(list)
    for x in items:
        groups[key(x)].append(x)
    return list(groups.values())

words_key = lambda s: tuple(sorted(s.lower().split()))
letters_key = lambda s: "".join(sorted(s.lower()))

assert group_by_key(["tab", "bat", "cat"], letters_key) == [["tab", "bat"], ["cat"]]   # the classic version
print(group_by_key(["Amul Milk", "milk  amul", "Milk Bread"], words_key))
```

**Output (from an actual run)**

```text
[['Amul Milk', 'milk  amul'], ['Milk Bread']]
```

**Complexity.** O(n × w log w) for n strings with w words each.

**Common mistakes.** Using a `set` as the key: `"milk milk"` and `"milk"` become equal. A list as a dictionary key fails, because it is not hashable. Use a tuple.

**Follow-up.** *"And typing errors?"* An exact key no longer works. Use blocking: compare only records that share a cheap key (such as the first three letters), and calculate a similarity within the block. This avoids n² comparisons.

### Python 41. Check brackets in a template

**Problem.** Check whether the brackets `()`, `[]` and `{}` in an SQL template are balanced. Ignore brackets inside single quotes. Return the position of the first error, or -1.

**Example.** `"IN ({ids})"` is correct. `"IN ({ids)}"` has its error at position 8.

**Hint.** The last opened bracket must be closed first. That is a stack.

*Python · Tested*

```python
def bracket_error(text):
    pairs, stack, quoted = {")": "(", "]": "[", "}": "{"}, [], False
    for i, ch in enumerate(text):
        if ch == "'":
            quoted = not quoted
        elif quoted:
            continue
        elif ch in "([{":
            stack.append((ch, i))
        elif ch in pairs:
            if not stack or stack.pop()[0] != pairs[ch]:
                return i
    return stack[-1][1] if stack else -1        # something is still open

assert bracket_error("IN ({ids})") == -1
assert bracket_error("((") == 1 and bracket_error(")") == 0 and bracket_error("") == -1
assert bracket_error("name = ':)' AND (a = 1)") == -1
print(bracket_error("IN ({ids)}"))
```

**Output (from an actual run)**

```text
8
```

**Complexity.** O(n) time and O(n) memory.

**Common mistakes.** Only counting brackets: `)(` and `([)]` then look correct. Not checking the stack at the end.

**Follow-up.** *"Would you check SQL like this?"* No. Use a parser such as `sqlglot`, or `EXPLAIN` against the engine. This check is only useful for the template before variables are inserted.

### Python 42. LRU cache

**Problem.** Build a cache for product look-ups with a fixed capacity. If it is full, remove the entry that was not used for the longest time. `get` and `put` must be O(1).

**Example.** Capacity 2: put A, put B, get A, put C. B is removed.

**Hint.** You need a dictionary and an order. `OrderedDict` has both.

*Python · Tested*

```python
from collections import OrderedDict

class LRUCache:
    def __init__(self, capacity: int):
        if capacity < 1: raise ValueError("capacity must be positive")
        self.capacity, self._data = capacity, OrderedDict()
        self.hits = self.misses = 0
    def get(self, key, default=None):
        if key not in self._data:
            self.misses += 1
            return default
        self._data.move_to_end(key)             # used now
        self.hits += 1
        return self._data[key]
    def put(self, key, value):
        self._data[key] = value
        self._data.move_to_end(key)             # an update also counts as use
        if len(self._data) > self.capacity:
            self._data.popitem(last=False)      # oldest entry

c = LRUCache(2)
c.put("A", 1); c.put("B", 2); c.get("A"); c.put("C", 3)
assert c.get("B") is None and c.get("A") == 1 and c.get("C") == 3
c.put("A", 10); c.put("D", 4)
assert c.get("C") is None and c.get("A") == 10
print(list(c._data), "hits", c.hits, "misses", c.misses)
```

**Output (from an actual run)**

```text
['D', 'A'] hits 4 misses 2
```

**Complexity.** O(1) per operation. Memory is O(capacity).

**Common mistakes.** Removing before inserting when the key already exists, so an update removes another entry. Testing the result with `if value:`, so that a stored 0 looks like a miss.

**Follow-up.** *"Without OrderedDict."* A dictionary from key to node, plus a doubly linked list with two sentinel nodes. *"In Spark?"* Such a cache lives separately in each Python worker, so it saves calls but is not shared. For a small table, use a broadcast join.

### Python 43. The first bad version

**Problem.** A Delta table has versions 0 to n. From some version on, a check fails, and it fails in all later versions. Find the first bad version with as few checks as possible.

**Example.** 1,000 versions, the error came with version 617.

**Hint.** The checks look like `ok ok ok bad bad`. That is sorted, so use binary search.

*Python · Tested*

```python
def first_bad(low, high, is_bad):
    """Smallest v in [low, high] with is_bad(v), or None if the last version is still good."""
    if not is_bad(high):
        return None
    while low < high:
        mid = (low + high) // 2
        if is_bad(mid): high = mid              # mid can be the answer, so keep it
        else: low = mid + 1                     # mid is good, so exclude it
    return low

calls = []
def check(v): calls.append(v); return v >= 617
assert first_bad(0, 999, check) == 617
print("checks needed:", len(calls))
assert first_bad(0, 0, lambda v: True) == 0
assert first_bad(0, 9, lambda v: False) is None
assert all(first_bad(0, 9, lambda v, k=k: v >= k) == k for k in range(10))
```

**Output (from an actual run)**

```text
checks needed: 11
```

**Complexity.** O(log n) checks.

**Common mistakes.** `high = mid - 1` in the wrong branch loses the answer. `low = mid` gives an endless loop when two values are left. Test all positions of a small array, as in the last line.

**Follow-up.** *"How do you use it in practice?"* `is_bad` runs a query with `VERSION AS OF v`. Two conditions apply: the files of the old versions must still exist (`VACUUM`), and the error must remain once it has appeared. If it comes and goes, binary search gives a wrong answer without any warning. `git bisect` works in the same way.

### Python 44. Shortest route on a grid

**Problem.** A city map is a grid. `#` is blocked. Find the smallest number of steps for a rider from `S` to `D`, moving in four directions. Return -1 if there is no route.

**Example.** The grid `city` in the code: 6 steps.

**Hint.** All steps cost the same. Breadth-first search reaches each cell first on a shortest route.

*Python · Tested*

```python
from collections import deque

def shortest(grid):
    pos = {ch: (r, c) for r, row in enumerate(grid) for c, ch in enumerate(row) if ch in "SD"}
    start, goal = pos["S"], pos["D"]
    queue, seen = deque([(start, 0)]), {start}
    while queue:
        (r, c), steps = queue.popleft()
        if (r, c) == goal:
            return steps
        for nr, nc in ((r + 1, c), (r - 1, c), (r, c + 1), (r, c - 1)):
            if 0 <= nr < len(grid) and 0 <= nc < len(grid[nr]) and grid[nr][nc] != "#" and (nr, nc) not in seen:
                seen.add((nr, nc))              # mark when adding, not when removing
                queue.append(((nr, nc), steps + 1))
    return -1

city = ["S.#.",
        ".##.",
        "....",
        "#..D"]
assert shortest(["S#D"]) == -1 and shortest(["SD"]) == 1
print(shortest(city), "steps;", shortest(["S.#D", "..#.", "...."]), "steps around the wall")
```

**Output (from an actual run)**

```text
6 steps; 7 steps around the wall
```

**Complexity.** O(rows × columns) time and memory.

**Common mistakes.** Using depth-first search, which finds *a* route but not the shortest. Marking a cell only when it leaves the queue, so it is added many times. `list.pop(0)` is O(n); use `deque`.

**Follow-up.** *"Roads have different travel times."* Use Dijkstra with a heap. *"Where do you meet BFS in data engineering?"* Lineage: "which tables are affected downstream, and how many steps away?"

### Python 45. Execution order without a library

**Problem.** Given tasks and their dependencies, calculate a valid order. Group the tasks that can run at the same time into waves. If there is a cycle, name the tasks that are blocked. Do not use `graphlib`.

**Example.** `gold` needs `orders` and `customers`, and both need `bronze`: three waves.

**Hint.** Kahn's algorithm: count the open dependencies and repeatedly take the tasks with zero.

*Python · Tested*

```python
from collections import defaultdict

def waves(needs: dict[str, list[str]]) -> list[list[str]]:
    tasks = set(needs) | {d for ds in needs.values() for d in ds}
    open_count = {t: len(set(needs.get(t, []))) for t in tasks}
    dependants = defaultdict(set)
    for t, ds in needs.items():
        for d in ds: dependants[d].add(t)
    ready, result, done = sorted(t for t in tasks if open_count[t] == 0), [], 0
    while ready:
        result.append(ready)
        done += len(ready)
        nxt = []
        for t in ready:
            for u in dependants[t]:
                open_count[u] -= 1
                if open_count[u] == 0: nxt.append(u)
        ready = sorted(nxt)
    if done < len(tasks):
        raise ValueError(f"cycle; blocked: {sorted(t for t in tasks if open_count[t] > 0)}")
    return result

print(waves({"gold": ["orders", "customers"], "orders": ["bronze"], "customers": ["bronze"]}))
try: waves({"a": ["b"], "b": ["a"], "c": ["a"], "d": []})
except ValueError as e: print(e)
assert waves({}) == []
```

**Output (from an actual run)**

```text
[['bronze'], ['customers', 'orders'], ['gold']]
cycle; blocked: ['a', 'b', 'c']
```

**Complexity.** O(tasks + dependencies), plus sorting within a wave for a stable result.

**Common mistakes.** Forgetting tasks that appear only as a dependency. Reporting blocked tasks as "the cycle": `c` is blocked, but it is not part of the cycle.

**Follow-up.** *"What is the shortest possible run time with unlimited compute?"* The critical path: for each task in this order, `finish = duration + max(finish of its dependencies)`. The largest value is the answer. Only optimising a task on this path makes the job faster.

### Python 46. The best period of a promotion

**Problem.** For each day you have the profit compared with a normal day; it can be negative. Find the consecutive period with the highest total. Return the total, the start and the end.

**Example.** `[-2, 3, -1, 4, -6, 2]` gives 6 for days 1 to 3.

**Hint.** Kadane: at each day, either continue the period or start again. Start again if the previous sum is negative.

*Python · Tested*

```python
def best_period(values):
    if not values: raise ValueError("no days")
    best = (values[0], 0, 0)
    total, start = values[0], 0
    for i, v in enumerate(values[1:], 1):
        if total < 0: total, start = v, i       # a negative past only does harm
        else: total += v
        if total > best[0]: best = (total, start, i)
    return best

def slow(values):                               # simple version as a check
    return max(sum(values[i:j + 1]) for i in range(len(values)) for j in range(i, len(values)))

import random
rnd = random.Random(7)
for _ in range(300):
    data = [rnd.randint(-9, 9) for _ in range(rnd.randint(1, 12))]
    assert best_period(data)[0] == slow(data)
assert best_period([-5, -2, -9]) == (-2, 1, 1)  # all negative
print(best_period([-2, 3, -1, 4, -6, 2]))
```

**Output (from an actual run)**

```text
(6, 1, 3)
```

**Complexity.** O(n) time and O(1) memory. The simple version is O(n³) as written here.

**Common mistakes.** Starting with `best = 0`, which gives 0 for a list with only negative values. Comparing with a slow but obviously correct version, as here, finds such errors quickly. Say this in the interview: it is a strong signal.

**Follow-up.** *"And in Spark?"* The order matters over all rows, so a plain aggregate does not work. For many products with short series each, use `applyInPandas` per product.

### Python 47. Maximum in a sliding window

**Problem.** Return the maximum of every window of `k` consecutive measurements, in O(n).

**Example.** Temperatures `[4, 2, 7, 1, 3, 5]` with k = 3 give `[7, 7, 7, 5]`.

**Hint.** A value that is older *and* smaller than a new value can never be a maximum again. Remove it.

*Python · Tested*

```python
from collections import deque

def window_max(values, k):
    if k < 1: raise ValueError("k must be at least 1")
    dq, out = deque(), []                       # positions; their values decrease from left to right
    for i, v in enumerate(values):
        while dq and values[dq[-1]] <= v: dq.pop()
        dq.append(i)
        if dq[0] <= i - k: dq.popleft()         # left the window
        if i >= k - 1: out.append(values[dq[0]])
    return out

import random
rnd = random.Random(1)
for _ in range(300):
    data = [rnd.randint(0, 9) for _ in range(rnd.randint(0, 15))]; k = rnd.randint(1, 6)
    assert window_max(data, k) == [max(data[i:i + k]) for i in range(len(data) - k + 1)]
print(window_max([4, 2, 7, 1, 3, 5], 3))
```

**Output (from an actual run)**

```text
[7, 7, 7, 5]
```

**Complexity.** O(n) time, because each position is added once and removed at most once. Memory is O(k).

**Common mistakes.** Storing values instead of positions: you then cannot tell when a value leaves the window. Calling the solution O(n·k) because of the inner `while` loop. Explain the amortised cost.

**Follow-up.** *"The windows are 10 minutes, not k values."* Compare timestamps instead of positions when removing from the left. For out-of-order events, this no longer works; you need a watermark and state, as on Day 10.

### Python 48. Resolve customer identities

**Problem.** Two records belong to the same person if they share an email address or a phone number, also indirectly. Give each record a group.

**Example.** Record 1 and 2 share an email address, 2 and 3 share a phone number. All three are one person.

**Hint.** Union-find. Connect each record with its identifiers.

*Python · Tested*

```python
class UnionFind:
    def __init__(self): self.parent, self.size = {}, {}
    def find(self, x):
        if x not in self.parent: self.parent[x], self.size[x] = x, 1
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]     # path halving
            x = self.parent[x]
        return x
    def union(self, a, b):
        a, b = self.find(a), self.find(b)
        if a == b: return
        if self.size[a] < self.size[b]: a, b = b, a          # attach the small tree to the large one
        self.parent[b] = a
        self.size[a] += self.size[b]

def resolve(records):
    uf = UnionFind()
    for r in records:
        uf.find(("id", r["id"]))
        for kind in ("email", "phone"):
            if r.get(kind): uf.union(("id", r["id"]), (kind, r[kind].strip().lower()))
    groups = {}
    for r in records: groups.setdefault(uf.find(("id", r["id"])), []).append(r["id"])
    return sorted(sorted(g) for g in groups.values())

rows = [{"id": 1, "email": "asha@x.in"}, {"id": 2, "email": "Asha@x.in ", "phone": "98"},
        {"id": 3, "phone": "98"}, {"id": 4, "phone": None, "email": ""}, {"id": 5, "email": "", "phone": None}]
print(resolve(rows))
```

**Output (from an actual run)**

```text
[[1, 2, 3], [4], [5]]
```

**Complexity.** Almost O(n): O(n α(n)), where α(n) is below 5 for every realistic n.

**Common mistakes.** Empty values as identifiers: all customers without an email address then become one person. Records 4 and 5 test this. Also exclude shared values such as the phone number of a store.

**Follow-up.** *"200 million records."* This is "connected components". In Spark, repeat a join that passes the smallest ID to the neighbours until nothing changes, and write intermediate results to a table to cut the growing plan. Watch for very large groups: they usually mean a bad identifier, not a real person.

### Python 49. Fewest notes for a cash refund

**Problem.** Refund an amount with the smallest number of notes. Each value is available without limit. Return the notes, or `None` if it is impossible.

**Example.** Amount 60 with values 10, 30, 40 gives `[30, 30]`, not `[40, 10, 10]`.

**Hint.** Greedy fails here. Build the best result for all smaller amounts first.

*Python · Tested*

```python
def fewest_notes(amount, values):
    best = [0] + [None] * amount                # best[a] = number of notes for amount a
    used = [None] * (amount + 1)
    for a in range(1, amount + 1):
        for v in values:
            if v <= a and best[a - v] is not None and (best[a] is None or best[a - v] + 1 < best[a]):
                best[a], used[a] = best[a - v] + 1, v
    if best[amount] is None: return None
    notes = []
    while amount: notes.append(used[amount]); amount -= used[amount]
    return sorted(notes, reverse=True)

assert fewest_notes(0, [10]) == [] and fewest_notes(7, [5, 10]) is None
print(fewest_notes(60, [10, 30, 40]), fewest_notes(180, [10, 20, 50, 100, 200]))
```

**Output (from an actual run)**

```text
[30, 30] [100, 50, 20, 10]
```

**Complexity.** O(amount × values) time and O(amount) memory. If all amounts are multiples of 10, divide by 10 first.

**Common mistakes.** Using the greedy method without proof. It works for normal currency systems, but not in general. Using `0` for "impossible", which is also a valid number of notes.

**Follow-up.** *"How do you recognise dynamic programming?"* Two signs: the best solution contains best solutions of smaller problems, and the same small problems appear again and again.

### Python 50. Median of a stream

**Problem.** Delivery times arrive one at a time. After each one, return the median.

**Example.** `12, 30, 18, 25` gives `12, 21, 18, 21.5`.

**Hint.** Two heaps: the smaller half with its largest value on top, and the larger half with its smallest value on top.

*Python · Tested*

```python
import heapq

class RunningMedian:
    def __init__(self): self.low, self.high = [], []         # low is a max-heap with negative values
    def add(self, x):
        heapq.heappush(self.low, -x)
        heapq.heappush(self.high, -heapq.heappop(self.low))  # the largest of low moves to high
        if len(self.high) > len(self.low):
            heapq.heappush(self.low, -heapq.heappop(self.high))
    @property
    def value(self):
        if not self.low: raise ValueError("no data")
        if len(self.low) > len(self.high): return -self.low[0]
        return (-self.low[0] + self.high[0]) / 2

import random, statistics
m, seen, rnd = RunningMedian(), [], random.Random(3)
for _ in range(500):
    x = rnd.randint(0, 60); seen.append(x); m.add(x)
    assert m.value == statistics.median(seen)
m, out = RunningMedian(), []
for x in [12, 30, 18, 25]: m.add(x); out.append(m.value)
print(out)
```

**Output (from an actual run)**

```text
[12, 21.0, 18, 21.5]
```

**Complexity.** O(log n) per value, O(1) for reading, O(n) memory.

**Common mistakes.** Putting the new value directly into one heap without comparing it with the other half. Using it for an endless stream: the memory grows without limit.

**Follow-up.** *"A median per store over billions of rows."* An exact median cannot be combined from partial results, so it is expensive. `approx_percentile` uses a small summary that *can* be merged. For delivery times the 95th percentile is usually more useful than the median anyway.

## PySpark: problems 51 to 60

Each solution is a function that takes DataFrames and returns a DataFrame. It reads and writes nothing. That is why you can test it with a few rows, and this is also the structure recommended for a real project (Day 23). The tests use `assertDataFrameEqual`, which is part of Spark and appears in the Professional exam.

### Python 51. Keep the latest version of each key

**Problem.** A CDC extract contains several versions per key. Keep the newest one. If the time is the same, the higher sequence number wins. The result must be the same in every run.

**Example.** Order 1 appears three times, two of them with the same timestamp.

**Hint.** `row_number` with a complete ordering. `dropDuplicates` does not let you choose the row.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import DataFrame, Window, functions as F
from pyspark.testing import assertDataFrameEqual

def latest(df: DataFrame, keys: list[str], order: list[str]) -> DataFrame:
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order])
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")

rows = [(1, "PLACED", 10, 1), (1, "PACKED", 20, 2), (1, "DELIVERED", 20, 3), (2, "PLACED", None, 1)]
df = spark.createDataFrame(rows, "order_id int, status string, ts int, seq int")
result = latest(df, ["order_id"], ["ts", "seq"])
expected = spark.createDataFrame([(1, "DELIVERED", 20, 3), (2, "PLACED", None, 1)], df.schema)
assertDataFrameEqual(result, expected)
result.orderBy("order_id").show()
```

**Output (from an actual run)**

```text
+--------+---------+----+---+
|order_id|   status|  ts|seq|
+--------+---------+----+---+
|       1|DELIVERED|  20|  3|
|       2|   PLACED|NULL|  1|
+--------+---------+----+---+
```

**Complexity.** One shuffle by key and one sort in each partition: O(n log n).

**Common mistakes.** `orderBy(...).dropDuplicates(...)`: Spark does not guarantee that the first row in the sort order survives. An incomplete ordering, so that a rerun picks a different row.

**Follow-up.** *"Can you avoid the sort?"* Yes, with `max_by(struct(*), struct(ts, seq))`, grouped by key. It can aggregate before the shuffle, so much less data moves if there are many versions per key. The limit: null values in the ordering need extra care.

### Python 52. Top products in each category

**Problem.** Return the best `n` products by revenue in each category. Products with the same revenue must all be included.

**Example.** From the sample data, delivered orders only.

**Hint.** First aggregate, then rank. Decide between `rank`, `dense_rank` and `row_number` and say why.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import Window, functions as F

def top_products(items, orders, products, n):
    revenue = (items.join(orders.where("status = 'DELIVERED'"), "order_id", "left_semi")
        .groupBy("product_id").agg(F.sum(F.col("quantity") * F.col("unit_price")).alias("revenue")))
    w = Window.partitionBy("category").orderBy(F.desc("revenue"))
    return (revenue.join(F.broadcast(products.select("product_id", "name", "category")), "product_id")
        .withColumn("place", F.rank().over(w)).where(F.col("place") <= n)
        .select("category", "place", "name", "revenue"))

t = spark.table
result = top_products(t("order_items"), t("orders"), t("products"), 2)
result.orderBy("category", "place", "name").show(truncate=False)

demo_p = spark.createDataFrame([(1, "a", "X"), (2, "b", "X"), (3, "c", "X")], "product_id int, name string, category string")
demo_i = spark.createDataFrame([(1, 1, 1, 5.0), (1, 2, 1, 5.0), (1, 3, 1, 1.0)], "order_id int, product_id int, quantity int, unit_price double")
demo_o = spark.createDataFrame([(1, "DELIVERED")], "order_id int, status string")
assert {r.name for r in top_products(demo_i, demo_o, demo_p, 1).collect()} == {"a", "b"}   # a tie keeps both
```

**Output (from an actual run)**

```text
+---------+-----+------------+-------+
|category |place|name        |revenue|
+---------+-----+------------+-------+
|Bakery   |1    |Eggs 12     |384.00 |
|Bakery   |2    |Brown Bread |330.00 |
|Beverages|1    |Cola 2L     |665.00 |
|Dairy    |1    |Milk 1L     |1054.00|
|Dairy    |2    |Paneer 200g |475.00 |
|Fruit    |1    |Apples 1kg  |925.00 |
|Fruit    |2    |Bananas 1kg |348.00 |
|Staples  |1    |Olive Oil 1L|2670.00|
|Staples  |2    |Rice 5kg    |2520.00|
+---------+-----+------------+-------+
```

**Complexity.** Two shuffles (product, category). Aggregating first makes the second one small.

**Common mistakes.** Ranking the items before aggregation. Joining `orders` with a normal join although no column is needed: a semi join says what you mean and never multiplies rows.

**Follow-up.** *"One category has 90% of the products."* The window for this category runs in one task. Spark can already remove rows per partition before the shuffle when it sees `rank <= n` (`WindowGroupLimit` in the plan). Check the plan before you write a workaround.

### Python 53. Find changed rows, null values included

**Problem.** Compare today's snapshot with yesterday's. Return each key with `INSERT`, `UPDATE` or `DELETE`. A change from null to a value is an update, and null to null is not.

**Example.** Customer 2 receives a city for the first time.

**Hint.** Full outer join, and `eqNullSafe` for the comparison. Mark on which side a row exists.

*PySpark · Tested on local Spark*

```python
from functools import reduce
from pyspark.sql import functions as F
from pyspark.testing import assertDataFrameEqual

def diff(old, new, key: str):
    cols = [c for c in new.columns if c != key]
    o = old.select(key, F.struct(*cols).alias("o"), F.lit(True).alias("in_old"))
    n = new.select(key, F.struct(*cols).alias("n"), F.lit(True).alias("in_new"))
    same = reduce(lambda a, b: a & b, [F.col(f"o.{c}").eqNullSafe(F.col(f"n.{c}")) for c in cols])
    return (o.join(n, key, "full_outer")
        .withColumn("change", F.when(F.col("in_old").isNull(), "INSERT")
                               .when(F.col("in_new").isNull(), "DELETE")
                               .when(~same, "UPDATE"))
        .where("change IS NOT NULL").select(key, "change", "n.*"))

schema = "id int, city string, tier string"
old = spark.createDataFrame([(1, "Pune", "A"), (2, None, "B"), (3, None, None), (4, "Delhi", "A")], schema)
new = spark.createDataFrame([(1, "Pune", "A"), (2, "Pune", "B"), (3, None, None), (5, None, None)], schema)
result = diff(old, new, "id")
expected = spark.createDataFrame([(2, "UPDATE", "Pune", "B"), (4, "DELETE", None, None), (5, "INSERT", None, None)],
                                 "id int, change string, city string, tier string")
assertDataFrameEqual(result, expected)
result.orderBy("id").show()
```

**Output (from an actual run)**

```text
+---+------+----+----+
| id|change|city|tier|
+---+------+----+----+
|  2|UPDATE|Pune|   B|
|  4|DELETE|NULL|NULL|
|  5|INSERT|NULL|NULL|
+---+------+----+----+
```

**Complexity.** One join by key.

**Common mistakes.** `old.city != new.city` is null when one side is null, and `where` drops the row: exactly these changes are lost. Recognising an insert by "all columns are null": customer 5 really has only null values, so you need the marker columns.

**Follow-up.** *"80 columns."* Compare a hash: `xxhash64` of all columns. It skips null values, so `("a", null)` and `(null, "a")` can give the same hash. Hash a `struct` converted with `to_json` and `ignoreNullFields = false`, or keep the comparison by column, which Spark does quickly.

### Python 54. Build an SCD2 history from change events

**Problem.** Create a type 2 history from events with city changes and deletions. Remove events that change nothing.

**Example.** Pune (1), Pune (3), Mumbai (5), deleted (9) gives two rows.

**Hint.** Remove the repetitions with `lag` first. Only then calculate the end with `lead`.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import Window, functions as F
from pyspark.testing import assertDataFrameEqual

def scd2(events):
    w = Window.partitionBy("customer_id").orderBy("ts", "seq")
    changed = (events
        .withColumn("prev_city", F.lag("city").over(w)).withColumn("prev_op", F.lag("op").over(w))
        .where(F.col("prev_op").isNull() | (F.col("op") != F.col("prev_op")) | ~F.col("city").eqNullSafe(F.col("prev_city"))))
    return (changed.withColumn("valid_to", F.lead("ts").over(w))
        .where("op <> 'DELETE'")                              # a deletion only closes the previous row
        .select("customer_id", "city", F.col("ts").alias("valid_from"), "valid_to",
                F.col("valid_to").isNull().alias("is_current")))

ev = [(1, "Pune", "UPSERT", 1, 1), (1, "Pune", "UPSERT", 3, 2), (1, "Mumbai", "UPSERT", 5, 3), (1, None, "DELETE", 9, 4),
      (2, "Delhi", "UPSERT", 2, 1), (3, "Agra", "UPSERT", 1, 1), (3, None, "DELETE", 4, 2), (3, "Agra", "UPSERT", 6, 3)]
events = spark.createDataFrame(ev, "customer_id int, city string, op string, ts int, seq int")
result = scd2(events)
expected = spark.createDataFrame([(1, "Pune", 1, 5, False), (1, "Mumbai", 5, 9, False), (2, "Delhi", 2, None, True),
                                  (3, "Agra", 1, 4, False), (3, "Agra", 6, None, True)],
                                 "customer_id int, city string, valid_from int, valid_to int, is_current boolean")
assertDataFrameEqual(result, expected, ignoreNullable=True)
result.orderBy("customer_id", "valid_from").show()
```

**Output (from an actual run)**

```text
+-----------+------+----------+--------+----------+
|customer_id|  city|valid_from|valid_to|is_current|
+-----------+------+----------+--------+----------+
|          1|  Pune|         1|       5|     false|
|          1|Mumbai|         5|       9|     false|
|          2| Delhi|         2|    NULL|      true|
|          3|  Agra|         1|       4|     false|
|          3|  Agra|         6|    NULL|      true|
+-----------+------+----------+--------+----------+
```

**Complexity.** One shuffle: both windows use the same partitioning and order.

**Common mistakes.** Calculating `lead` before removing the repetitions: the first Pune row then ends at 3 and a gap appears. Removing the deletion before `lead`: the last row then stays current. Customer 3, who comes back after a deletion, tests both.

**Follow-up.** *"Would you write this in production?"* No. `AUTO CDC ... STORED AS SCD TYPE 2` also handles late events and incremental processing. You need this version for a one-time rebuild of history and for understanding.

### Python 55. Sessions from app events

**Problem.** A session ends after 30 minutes without an event. Give each event a session number, and return the start, end and number of events per session.

**Example.** From the `app_events` sample, including the duplicated event.

**Hint.** Remove duplicates first. A gap over 30 minutes starts a new session, and a running sum numbers the sessions.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import Window, functions as F

def sessions(events, gap_minutes=30):
    w = Window.partitionBy("customer_id").orderBy("event_ts", "event_id")
    gap = F.col("event_ts").cast("long") - F.lag("event_ts").over(w).cast("long")
    return (events.dropDuplicates(["event_id"])
        .withColumn("is_new", (gap.isNull() | (gap > gap_minutes * 60)).cast("int"))
        .withColumn("session_no", F.sum("is_new").over(w))
        .groupBy("customer_id", "session_no")
        .agg(F.min("event_ts").alias("started"), F.max("event_ts").alias("ended"), F.count("*").alias("events")))

result = sessions(spark.table("app_events"))
result.orderBy("customer_id", "session_no").show(5, truncate=False)
assert result.agg(F.sum("events")).first()[0] == spark.table("app_events").select("event_id").distinct().count()

e = spark.sql("""SELECT * FROM VALUES (1,1,TIMESTAMP'2026-10-01 10:00:00'),(2,1,TIMESTAMP'2026-10-01 10:30:00'),
                 (3,1,TIMESTAMP'2026-10-01 11:00:01') AS t(event_id, customer_id, event_ts)""")
assert [r.events for r in sessions(e).orderBy("session_no").collect()] == [2, 1]     # exactly 30 minutes: same session
```

**Output (from an actual run)**

```text
+-----------+----------+-------------------+-------------------+------+
|customer_id|session_no|started            |ended              |events|
+-----------+----------+-------------------+-------------------+------+
|1          |1         |2026-11-10 08:00:00|2026-11-10 08:12:00|4     |
|1          |2         |2026-11-10 19:00:00|2026-11-10 19:20:00|2     |
|2          |1         |2026-11-10 09:00:00|2026-11-10 09:01:00|2     |
|2          |2         |2026-11-10 09:45:00|2026-11-10 09:45:00|1     |
|3          |1         |2026-11-10 10:00:00|2026-11-10 10:03:00|3     |
+-----------+----------+-------------------+-------------------+------+
only showing top 5 rows
```

**Complexity.** Two shuffles (event ID, customer). The final aggregation reuses the partitioning by customer.

**Common mistakes.** Not testing the limit of exactly 30 minutes. Bots: a single "customer" with millions of events ends up in one task.

**Follow-up.** *"As a stream?"* `session_window("event_ts", "30 minutes")` with a watermark. It does not number the sessions, but it gives start and end and removes old state (Day 10).

### Python 56. Nested JSON with quarantine

**Problem.** Orders arrive as JSON with a list of items. Produce one row per item. Invalid records must go into a quarantine table with a reason, and must not stop the pipeline. An order without items is valid.

**Example.** Four texts: correct, damaged, without an ID, and without items.

**Hint.** `from_json` with a fixed schema and a column for corrupt records. Use `explode_outer`.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F

SCHEMA = "order_id INT, items ARRAY<STRUCT<sku: STRING, qty: INT>>, _corrupt STRING"

def parse(raw):
    p = raw.withColumn("j", F.from_json("value", SCHEMA, {"columnNameOfCorruptRecord": "_corrupt"}))
    p = p.withColumn("reason", F.when(F.col("j._corrupt").isNotNull(), "invalid JSON or wrong type")
                                .when(F.col("j.order_id").isNull(), "order_id is missing"))
    good = (p.where("reason IS NULL").select("j.order_id", F.explode_outer("j.items").alias("item"))
             .select("order_id", "item.sku", "item.qty"))
    return good, p.where("reason IS NOT NULL").select("value", "reason")

raw = spark.createDataFrame([('{"order_id": 1, "items": [{"sku": "MILK", "qty": 2}, {"sku": "EGG", "qty": 1}]}',),
                             ('{"order_id": 2, "items": [',), ('{"items": []}',), ('{"order_id": 4}',),
                             ('{"order_id": "five"}',)], "value string")
good, bad = parse(raw)
good.orderBy("order_id", "sku").show()
bad.show(truncate=False)
assert good.select("order_id").distinct().count() + bad.count() == raw.count()       # no record is lost
```

**Output (from an actual run)**

```text
+--------+----+----+
|order_id| sku| qty|
+--------+----+----+
|       1| EGG|   1|
|       1|MILK|   2|
|       4|NULL|NULL|
+--------+----+----+

+--------------------------+--------------------------+
|value                     |reason                    |
+--------------------------+--------------------------+
|{"order_id": 2, "items": [|invalid JSON or wrong type|
|{"items": []}             |order_id is missing       |
|{"order_id": "five"}      |invalid JSON or wrong type|
+--------------------------+--------------------------+
```

**Complexity.** O(n), without a shuffle.

**Common mistakes.** `explode` instead of `explode_outer`: order 4 disappears without a message. Inferring the schema in production: it changes with the data. No check that good and bad records together give the input, as in the last line.

**Follow-up.** *"The supplier adds new fields every week."* Keep the raw text in bronze (or as `VARIANT`), and take only the fields you need for silver. New fields then break nothing and are not lost either.

### Python 57. Salted join

**Problem.** One store has 90% of the orders, so a join has one very slow task. Write a salted join and prove that it returns the same rows as a normal join.

**Example.** 1,000 orders, 900 of them for store 1.

**Hint.** Spread the large side at random over `n` salts. Copy each row of the small side `n` times.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
from pyspark.testing import assertDataFrameEqual

def salted_join(big, small, key, n):
    big_s = big.withColumn("_salt", F.pmod(F.xxhash64(*[c for c in big.columns]), F.lit(n)).cast("int"))
    small_s = small.withColumn("_salt", F.explode(F.sequence(F.lit(0), F.lit(n - 1))))
    return big_s.join(small_s, [key, "_salt"]).drop("_salt")

big = spark.range(1000).select(F.col("id").alias("order_id"), F.when(F.col("id") < 900, 1).otherwise(F.col("id") % 5 + 2).cast("int").alias("store_id"))
small = spark.createDataFrame([(i, f"store-{i}") for i in range(1, 7)], "store_id int, store string")
assertDataFrameEqual(salted_join(big, small, "store_id", 8), big.join(small, "store_id"))

keys = big.withColumn("s", F.pmod(F.xxhash64("order_id", "store_id"), F.lit(8)))
print("largest group without salt:", big.groupBy("store_id").count().agg(F.max("count")).first()[0])
print("largest group with 8 salts:", keys.groupBy("store_id", "s").count().agg(F.max("count")).first()[0])
```

**Output (from an actual run)**

```text
largest group without salt: 900
largest group with 8 salts: 139
```

**Complexity.** The small side grows by a factor of `n`. The slowest task shrinks by about the same factor.

**Common mistakes.** Using `rand()`: if a task is repeated, a row can get a different salt. A hash of the row is repeatable. Salting an outer join on the copied side produces duplicates. Two identical rows get the same salt, which is harmless.

**Follow-up.** *"When do you really need this?"* Rarely. First check whether the small side can be broadcast, then whether adaptive query execution already splits the partition. Salting remains for skewed aggregations and for skew that AQE does not recognise.

### Python 58. Outliers per store with pandas

**Problem.** For each store, calculate how far an order amount is from the average, in standard deviations. Use `applyInPandas`. A store with only one order, or with equal amounts, must not produce an error.

**Example.** From the sample data: the most unusual orders.

**Hint.** The function receives a pandas DataFrame per store. Return exactly the columns of the declared schema.

*PySpark · Tested on local Spark*

```python
import pandas as pd
from pyspark.sql import Window, functions as F

def add_z(pdf: pd.DataFrame) -> pd.DataFrame:
    x = pdf["amount"]
    sd = x.std(ddof=0)
    return pdf.assign(z=(x - x.mean()) / sd if sd > 0 else 0.0)

def outliers(orders):
    return (orders.select("store_id", "order_id", F.col("total_amount").cast("double").alias("amount"))
        .groupBy("store_id").applyInPandas(add_z, "store_id int, order_id int, amount double, z double"))

one = spark.createDataFrame([(1, 1, 50.0), (2, 2, 7.0), (2, 3, 7.0)], "store_id int, order_id int, total_amount double")
assert [r.z for r in outliers(one).collect()] == [0.0, 0.0, 0.0]            # no division by zero

result = outliers(spark.table("orders"))
result.orderBy(F.desc(F.abs("z")), "order_id").withColumn("z", F.round("z", 2)).show(3)

w = Window.partitionBy("store_id")                                          # the same with built-in functions
x = F.col("total_amount").cast("double")
native = spark.table("orders").select("order_id", ((x - F.avg(x).over(w)) / F.stddev_pop(x).over(w)).alias("n"))
assert result.join(native, "order_id").where("abs(z - n) > 1e-9").count() == 0
```

**Output (from an actual run)**

```text
+--------+--------+------+----+
|store_id|order_id|amount|   z|
+--------+--------+------+----+
|       1|    1021| 985.0|2.34|
|       2|    1010|1260.0|2.07|
|       1|    1007| 890.0| 2.0|
+--------+--------+------+----+
only showing top 3 rows
```

**Complexity.** One shuffle by store. Each store must fit completely into the memory of one Python worker.

**Common mistakes.** Not knowing the memory limit per group. Using pandas although built-in functions are enough: the last lines give the same result, stay in the JVM or Photon, and can write to disk if memory is short.

**Follow-up.** *"When is `applyInPandas` right?"* If you need a library per group, for example a forecast for each product. `ddof` is a favourite detail: pandas uses the sample standard deviation by default (`ddof=1`), NumPy uses the population (`ddof=0`).

### Python 59. Data quality report in one pass

**Problem.** Check a list of rules, given as SQL expressions. For each rule, return the number of failed rows and the percentage, and scan the data only once. A rule that returns null counts as failed.

**Example.** Rules for `customers`: email present, email valid, signup date not in the future.

**Hint.** One aggregation expression per rule, all in one `agg`. Then turn the columns into rows.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F

def quality_report(df, rules: dict[str, str]):
    passed = lambda sql: F.coalesce(F.expr(sql).cast("boolean"), F.lit(False))
    names = list(rules)
    row = df.agg(F.count("*").alias("_n"), *[F.count_if(~passed(sql)).alias(f"r{i}") for i, sql in enumerate(rules.values())]).first()
    total = row["_n"]
    data = [(n, rules[n], row[f"r{i}"], round(100 * row[f"r{i}"] / total, 1) if total else 0.0) for i, n in enumerate(names)]
    return df.sparkSession.createDataFrame(data, "rule string, expression string, failed long, failed_pct double")

rules = {"email present": "email IS NOT NULL", "email valid": "email RLIKE '^[^@ ]+@[^@ ]+$'",
         "signup not in future": "signup_date <= DATE'2026-12-31'"}
report = quality_report(spark.table("customers"), rules)
report.show(truncate=False)
assert quality_report(spark.table("customers").limit(0), rules).agg(F.sum("failed")).first()[0] == 0
```

**Output (from an actual run)**

```text
+--------------------+-------------------------------+------+----------+
|rule                |expression                     |failed|failed_pct|
+--------------------+-------------------------------+------+----------+
|email present       |email IS NOT NULL              |1     |8.3       |
|email valid         |email RLIKE '^[^@ ]+@[^@ ]+$'  |1     |8.3       |
|signup not in future|signup_date <= DATE'2026-12-31'|0     |0.0       |
+--------------------+-------------------------------+------+----------+
```

**Complexity.** One scan, independent of the number of rules. The version with one `count()` per rule scans the table once per rule.

**Common mistakes.** Forgetting null: `NULL RLIKE ...` is null, neither true nor false, so the missing email would not count as an error. Building a rule from user input: `expr` executes SQL, so rules belong in reviewed code or a protected table.

**Follow-up.** *"What about uniqueness?"* This is not a rule for one row; it needs its own aggregation. For an existing pipeline, expectations are the better place. This report is useful before you define them: it shows which rules the data already breaks.

### Python 60. Aggregates that can be updated

**Problem.** Orders arrive in daily batches. Maintain the number of orders, the average amount and the number of different customers per store, *without* reading old orders again. Prove that the result matches a complete calculation.

**Example.** Split the sample orders into two batches.

**Hint.** You cannot combine averages. Store the sum and the count. For distinct customers you need a set or a sketch.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
from pyspark.testing import assertDataFrameEqual

def partial(orders):                                        # state that can be combined
    return orders.groupBy("store_id").agg(F.count("*").alias("n"), F.sum("total_amount").alias("amount"),
        F.hll_sketch_agg("customer_id").alias("customers"))

def combine(*states):
    all_states = states[0]
    for s in states[1:]: all_states = all_states.unionByName(s)
    return all_states.groupBy("store_id").agg(F.sum("n").alias("n"), F.sum("amount").alias("amount"),
        F.hll_union_agg("customers").alias("customers"))

def final(state):
    return state.select("store_id", "n", F.round(F.col("amount") / F.col("n"), 2).cast("double").alias("avg_amount"),
        F.hll_sketch_estimate("customers").alias("customers"))

o = spark.table("orders")
day1, day2 = o.where("order_id <= 1015"), o.where("order_id > 1015")
incremental = final(combine(partial(day1), partial(day2)))
assertDataFrameEqual(incremental, final(partial(o)))         # incremental equals complete
exact = o.groupBy("store_id").agg(F.countDistinct("customer_id").alias("e"))
assert incremental.join(exact, "store_id").where("customers <> e").count() == 0   # exact for such small sets
incremental.orderBy("store_id").show()

a1, a2 = day1.agg(F.avg("total_amount")).first()[0], day2.where("store_id = 1").agg(F.avg("total_amount")).first()[0]
n1, n2 = day1.count(), day2.where("store_id = 1").count()
s1, s2 = day1.agg(F.sum("total_amount")).first()[0], day2.where("store_id = 1").agg(F.sum("total_amount")).first()[0]
print("average of averages:", round((a1 + a2) / 2, 2), "| correct:", round((s1 + s2) / (n1 + n2), 2))
```

**Output (from an actual run)**

```text
+--------+---+----------+---------+
|store_id|  n|avg_amount|customers|
+--------+---+----------+---------+
|       1| 12|    334.67|        3|
|       2|  7|    501.43|        3|
|       3|  6|    515.17|        3|
|       4|  5|     267.0|        2|
+--------+---+----------+---------+

average of averages: 410.77 | correct: 424.25
```

**Complexity.** Each batch costs O(new rows) plus O(stores) for combining.

**Common mistakes.** Averaging averages: the last line shows the difference. Adding daily distinct counts: a customer who orders on two days counts twice. Processing the same batch twice: save the batch ID with the state.

**Follow-up.** *"A correction for an old order arrives."* Sums and counts can be corrected with the difference (new minus old). Minimum, maximum and HLL sketches cannot forget a value, so you must recalculate the affected group. Materialized views in Databricks make this decision for you: incremental if possible, otherwise complete.
