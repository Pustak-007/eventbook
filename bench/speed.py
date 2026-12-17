"""How fast are the checker, the two order books and the store, and are they right while at it?

    python bench/speed.py RAW results/speed.json

Every measurement runs in its own process, so peak memory belongs to it alone. The engines take
turns, so that a slow spell of the machine does not fall on one of them only.
"""

from __future__ import annotations

import argparse
import functools
import gc
import hashlib
import importlib.metadata
import itertools
import json
import os
import platform
import resource
import statistics
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from eventbook import rawlog, store
from eventbook.fastbook import LadderBook
from eventbook.normalize import LevelChange, Snapshot, normalize
from eventbook.quality import Asset, Checker
from eventbook.refbook import ReferenceBook
from eventbook.venuehash import HashParameters, to_text

ENGINES: dict[str, Callable[[], LadderBook | ReferenceBook]] = {
    "fast": LadderBook,
    "reference": ReferenceBook,
}
REPEATS = 5


def quick_python_hash(
    book: ReferenceBook,
    digest: str,
    market: str,
    asset: str,
    venue_ms: int,
    parameters: HashParameters,
    last_trade: str,
) -> bool:
    """The venue's hash in Python written for speed, as a fairer rival for C++ than the reference.

    It only tests the known last trade price, which is all that most messages need.
    """

    def side(levels: dict[int, int], descending: bool) -> str:
        return ",".join(
            [
                f'{{"price":"{_text(p)}","size":"{_text(levels[p])}"}}'
                for p in sorted(levels, reverse=descending)
            ]
        )

    version = "" if parameters.version == "v1" else f',"version":"{parameters.version}"'
    text = (
        f'{{"market":"{market}","asset_id":"{asset}","timestamp":"{venue_ms}","hash":"",'
        f'"bids":[{side(book.bids, False)}],"asks":[{side(book.asks, True)}],'
        f'"min_order_size":"{parameters.min_order_size}","tick_size":"{parameters.tick_size}",'
        f'"neg_risk":{"true" if parameters.neg_risk else "false"},'
        f'"last_trade_price":"{last_trade}"{version}}}'
    )
    return hashlib.sha1(text.encode(), usedforsecurity=False).hexdigest() == digest


_text = functools.lru_cache(maxsize=1_000_000)(to_text)


def peak_bytes() -> int:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak if sys.platform == "darwin" else peak * 1024


# -- jobs: one process each -----------------------------------------------------------------------


def checker_job(raw: Path, engine: str) -> dict[str, Any]:
    """The whole quality check, from compressed files to the report."""
    started = time.perf_counter()
    checker = Checker(engine)
    for entry, records in rawlog.iter_segments(raw):
        checker.segment(entry, records)
    report = checker.report()
    seconds = time.perf_counter() - started
    counts = report["counts"]
    text = json.dumps(report, sort_keys=True)
    return {
        "seconds": seconds,
        "peak_bytes": peak_bytes(),
        "changes": counts["changes"],
        "raw_bytes": counts["raw_bytes"],
        "book_states": counts["book_states"],
        "best_matches": counts["best_matches"],
        "hash_checked": counts["hash_checked"],
        "hash_matches": counts["hash_matches"],
        "report_sha256": hashlib.sha256(text.encode()).hexdigest(),
    }


def stages_job(raw: Path) -> dict[str, Any]:
    """Where the time goes before any book is touched."""
    read = parse = 0.0
    manifest = rawlog.read_manifest(raw)
    for name in sorted(manifest):
        t0 = time.perf_counter()
        records, _ = rawlog.scan(rawlog.load_segment(raw / name, manifest[name]))
        t1 = time.perf_counter()
        for record in records:
            normalize(record)
        read, parse = read + t1 - t0, parse + time.perf_counter() - t1
    return {"read_seconds": read, "normalize_seconds": parse}


class Tape(Checker):
    """Keeps what the books need: snapshots, and per message the changes and the hash's inputs."""

    def __init__(self) -> None:
        super().__init__()
        self.steps: list[tuple[Any, ...]] = []
        self._changes: dict[str, list[tuple[str, int, int]]] = {}

    def _snapshot(self, event: Snapshot) -> None:
        super()._snapshot(event)
        self.steps.append((event.asset, event.bids, event.asks))

    def _change(self, event: LevelChange) -> None:
        super()._change(event)
        changes = self._changes.setdefault(event.asset, [])
        changes.append((event.side, event.price, event.size))
        if event.closes_message:
            del self._changes[event.asset]
            asset: Asset = self.assets[event.asset]
            if asset.valid and event.venue_hash is not None:
                arguments = (
                    event.venue_hash, event.market, event.asset, event.venue_ms,
                    self.parameters[event.asset], asset.last_trade,
                )  # fmt: skip
                self.steps.append((event.asset, changes, arguments, event.best_bid, event.best_ask))


def book_job(raw: Path, engine: str) -> dict[str, Any]:
    """Book and checksum alone, timed per message of one asset, on the first segment."""
    quick, engine = engine == "quick", "reference" if engine == "quick" else engine
    tape = Tape()
    entry, records = next(rawlog.iter_segments(raw))
    tape.segment(entry, records)
    del records
    books: dict[str, LadderBook | ReferenceBook] = {}
    update_ns: list[int] = []
    hash_ns: list[int] = []
    wrong = changes = levels = 0
    clock = time.perf_counter_ns
    gc.collect()
    gc.disable()
    for step in tape.steps:
        if len(step) == 3:
            name, bids, asks = step
            if name not in books:
                books[name] = ENGINES[engine]()
            books[name].replace(bids, asks)
            continue
        name, items, arguments, best_bid, best_ask = step
        book = books[name]
        t0 = clock()
        for side, price, size in items:
            book.set_level(side, price, size)
        best = (book.best_bid(), book.best_ask())
        t1 = clock()
        if quick:
            found = quick_python_hash(book, *arguments) or None
        else:
            found = book.find_last_trade(*arguments)
        t2 = clock()
        update_ns.append(t1 - t0)
        hash_ns.append(t2 - t1)
        wrong += best != (best_bid, best_ask) or found is None
        changes += len(items)
    for book in books.values():
        levels += len(book.bids) + len(book.asks)
    ticks = [clock() for _ in range(100_001)]
    overhead = statistics.median(b - a for a, b in itertools.pairwise(ticks))
    return {
        "messages": len(update_ns),
        "changes": changes,
        "wrong": wrong,
        "mean_levels_at_end": levels / len(books),
        "clock_overhead_ns": overhead,
        "update": _latency(update_ns),
        "hash": _latency(hash_ns),
    }


def _latency(samples: list[int]) -> dict[str, float]:
    samples.sort()
    n = len(samples)
    return {
        "mean_ns": sum(samples) / n,
        "p50_ns": samples[n // 2],
        "p99_ns": samples[n * 99 // 100],
        "p999_ns": samples[n * 999 // 1000],
    }


def store_job(raw: Path) -> dict[str, Any]:
    with tempfile.TemporaryDirectory() as folder:
        started = time.perf_counter()
        result = store.build(raw, Path(folder))
        seconds = time.perf_counter() - started
        files = sorted(p for p in Path(folder).rglob("*.parquet"))
        digest = hashlib.sha256()
        for path in files:
            digest.update(str(path.relative_to(folder)).encode() + path.read_bytes())
        return {
            "seconds": seconds,
            "peak_bytes": peak_bytes(),
            "segments": len(result.built),
            "failed": len(result.failed),
            "files": len(files),
            "parquet_bytes": sum(p.stat().st_size for p in files),
            "sha256": digest.hexdigest(),
            "problems": len(store.verify(raw, Path(folder))),
        }


# -- driver ---------------------------------------------------------------------------------------


def in_own_process(raw: Path, job: str) -> dict[str, Any]:
    done = subprocess.run(
        [sys.executable, __file__, str(raw), "-", "--job", job],
        check=True, stdout=subprocess.PIPE, text=True,
    )  # fmt: skip
    return json.loads(done.stdout)


def machine() -> dict[str, Any]:
    cpu = platform.processor()
    if sys.platform == "darwin":
        cpu = subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True)
    compiler = subprocess.run(["c++", "--version"], capture_output=True, text=True).stdout
    return {
        "cpu": cpu.strip(),
        "cores": os.cpu_count(),
        "memory_bytes": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"),
        "system": f"{platform.system()} {platform.release()}",
        "python": platform.python_version(),
        "compiler": compiler.splitlines()[0] if compiler else "unknown",
        "load_average": os.getloadavg()[0],
        "packages": {
            name: importlib.metadata.version(name) for name in ("pyarrow", "duckdb", "zstandard")
        },
    }


def run(raw: Path, repeats: int = REPEATS) -> dict[str, Any]:
    runs: dict[str, list[dict[str, Any]]] = {}
    about = machine()
    for _ in range(repeats):
        for job in ("checker fast", "checker reference", "book fast", "book reference",
                    "book quick",
                    "stages", "store"):  # fmt: skip
            runs.setdefault(job, []).append(in_own_process(raw, job))
    reports = {r["report_sha256"] for e in ENGINES for r in runs[f"checker {e}"]}
    if len(reports) != 1:
        raise SystemExit("the engines, or two runs, disagree: no speed is worth reporting")
    if any(r["wrong"] for e in (*ENGINES, "quick") for r in runs[f"book {e}"]):
        raise SystemExit("a book was wrong during the benchmark")
    if len({r["sha256"] for r in runs["store"]}) != 1 or any(r["problems"] for r in runs["store"]):
        raise SystemExit("two builds of the store differ")
    return {"machine": about, "repeats": repeats, "runs": runs}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("raw", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--repeats", type=int, default=REPEATS)
    parser.add_argument("--job", help=argparse.SUPPRESS)
    arguments = parser.parse_args()
    if arguments.job:
        name, _, engine = arguments.job.partition(" ")
        job = {"checker": checker_job, "book": book_job, "stages": stages_job, "store": store_job}
        result = job[name](arguments.raw, *([engine] if engine else []))
        print(json.dumps(result))
        return
    result = run(arguments.raw, arguments.repeats)
    arguments.output.write_text(json.dumps(result, indent=1) + "\n")


if __name__ == "__main__":
    main()
