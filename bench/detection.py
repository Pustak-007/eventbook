"""Which check notices a wrong book? Damage a real capture on purpose and see.

    python bench/detection.py RAW results/detection.json

The rule this follows, fixed beforehand, is docs/detection-rule.md.
"""

from __future__ import annotations

import argparse
import json
import random
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np

from eventbook import rawlog
from eventbook.fastbook import LadderBook
from eventbook.normalize import MICRO, Event, LevelChange, Snapshot
from eventbook.quality import Asset, Checker

FAULTS = ("lost message", "lost minute", "ignored removal", "wrong size")
CHECKS = ("sequence", "best price", "hash")
SITES, SEED, RESAMPLES = 3_000, 20261217, 2_000
HORIZON_NS, LOST_NS = 600 * 10**9, 60 * 10**9
WITHIN = (1, 10, 100)

Key = tuple[str, int]  # side, price


@dataclass(slots=True)
class Message:
    """One asset's part of one price_change message."""

    number: int
    old_epoch: str | None
    old_seq: int | None
    before: tuple[dict[int, int], dict[int, int]] | None  # only copied where a fault is planned
    changes: list[LevelChange] = field(default_factory=list)
    sizes: dict[Key, int] = field(default_factory=dict)  # at the levels it touches, before it

    def removed(self, asset: Asset) -> list[Key]:
        return [k for k, size in self.sizes.items() if size and not asset.book.size_at(*k)]

    def stored(self, asset: Asset) -> list[Key]:
        return [k for k in self.sizes if asset.book.size_at(*k)]


@dataclass(slots=True)
class Twin:
    """A consumer's book after one fault, followed until the observation ends."""

    fault: str
    market: str
    started_ns: int
    resumes_ns: int
    book: LadderBook
    epoch: str | None
    seq: int | None
    messages: int = 0
    noticed: dict[str, int] = field(default_factory=dict)  # check -> number of messages it took
    blank_hash: bool = False  # the venue sent none with the first message after the fault
    ended: str = ""
    wrong_s: float = 0.0


def copy_of(bids: dict[int, int], asks: dict[int, int]) -> LadderBook:
    book = LadderBook(on_regrid=lambda price, tick: None)
    book.replace(bids.items(), asks.items())
    return book


class Follower(Checker):
    """A checker that also tells where each asset's part of a message begins and ends."""

    def __init__(self, planned: dict[int, list[str]] | None = None) -> None:
        super().__init__()
        self.planned = planned or {}
        self.messages = 0
        self._open: dict[str, Message] = {}

    def _event(self, event: Event) -> None:
        if isinstance(event, Snapshot) and event.venue == "polymarket":
            super()._event(event)
            self.on_snapshot(event)
            return
        if not isinstance(event, LevelChange):
            super()._event(event)
            return
        asset = self.assets[event.asset]
        message = self._open.get(event.asset)
        if message is None:
            planned = self.messages in self.planned
            message = self._open[event.asset] = Message(
                self.messages, asset.epoch, asset.seq,
                (asset.book.bids, asset.book.asks) if planned else None,
            )  # fmt: skip
            self.messages += 1
        key = (event.side, event.price)
        message.sizes.setdefault(key, asset.book.size_at(*key))
        message.changes.append(event)
        super()._event(event)
        if event.closes_message:
            del self._open[event.asset]
            self.on_message(event, asset, message)

    def on_message(self, last: LevelChange, asset: Asset, message: Message) -> None: ...

    def on_snapshot(self, event: Snapshot) -> None: ...


class Census(Follower):
    """First pass: lists the messages each fault may be sampled from."""

    def __init__(self, run_ends: dict[str, int]) -> None:
        super().__init__()
        self.run_ends = run_ends
        self.eligible: dict[str, list[int]] = {fault: [] for fault in FAULTS}
        self.markets: Counter[str] = Counter()

    def on_message(self, last: LevelChange, asset: Asset, message: Message) -> None:
        end = self.run_ends[self.runs[-1]["run_id"]]
        if not asset.valid or last.seq is None or self._now_ns > end - HORIZON_NS:
            return
        self.markets[last.market] += 1
        self.eligible["lost message"].append(message.number)
        self.eligible["lost minute"].append(message.number)
        if message.removed(asset):
            self.eligible["ignored removal"].append(message.number)
        if message.stored(asset):
            self.eligible["wrong size"].append(message.number)


class Experiment(Follower):
    """Second pass: follows a damaged twin from every planned place."""

    def __init__(self, planned: dict[int, list[str]], seed: int = SEED) -> None:
        super().__init__(planned)
        self.random = random.Random(seed)
        self.active: dict[str, list[Twin]] = defaultdict(list)
        self.finished: list[Twin] = []

    def _end(self, twin: Twin, why: str) -> None:
        twin.ended = why
        twin.wrong_s = min(self._now_ns - twin.started_ns, HORIZON_NS) / 1e9
        self.finished.append(twin)

    def on_snapshot(self, event: Snapshot) -> None:
        still = []
        for twin in self.active.pop(event.asset, []):
            if self._now_ns >= twin.started_ns + HORIZON_NS:
                self._end(twin, "time over")
            elif self._now_ns < twin.resumes_ns:
                still.append(twin)  # the snapshot is lost too
            else:
                self._end(twin, "replaced by a snapshot")
        if still:
            self.active[event.asset] = still

    def on_message(self, last: LevelChange, asset: Asset, message: Message) -> None:
        still = [
            t for t in self.active.pop(last.asset, []) if self._follow(t, last, asset, message)
        ]
        for fault in self.planned.get(message.number, ()):
            twin = self._damage(fault, last, asset, message)
            # A lost message is checked when the next one arrives, a wrong one at once.
            if fault.startswith("lost") or self._check(twin, last, asset):
                still.append(twin)
        if still:
            self.active[last.asset] = still

    def _damage(self, fault: str, last: LevelChange, asset: Asset, message: Message) -> Twin:
        now = self._now_ns
        if fault.startswith("lost"):
            assert message.before is not None
            resumes = now + LOST_NS if fault == "lost minute" else now
            book = copy_of(*message.before)
            return Twin(
                fault, last.market, now, resumes, book, message.old_epoch, message.old_seq
            )  # fmt: skip
        book = copy_of(asset.book.bids, asset.book.asks)
        if fault == "ignored removal":
            key = self.random.choice(message.removed(asset))
            book.set_level(*key, message.sizes[key])
        else:
            key = self.random.choice(message.stored(asset))
            book.set_level(*key, book.size_at(*key) + MICRO)
        return Twin(fault, last.market, now, now, book, asset.epoch, asset.seq)

    def _follow(self, twin: Twin, last: LevelChange, asset: Asset, message: Message) -> bool:
        """Apply one later message. False once the observation of this twin is over."""
        if self._now_ns >= twin.started_ns + HORIZON_NS:
            self._end(twin, "time over")
            return False
        if self._now_ns < twin.resumes_ns:
            return True
        first = message.changes[0]
        if twin.epoch == first.epoch and twin.seq is not None and first.seq != twin.seq + 1:
            twin.noticed.setdefault("sequence", twin.messages + 1)
        twin.epoch, twin.seq = last.epoch, last.seq
        for change in message.changes:
            twin.book.set_level(change.side, change.price, change.size)
        return self._check(twin, last, asset)

    def _check(self, twin: Twin, last: LevelChange, asset: Asset) -> bool:
        assert asset.valid, "the truth has to be confirmed by the venue's hash"
        twin.messages += 1
        if (twin.book.bids, twin.book.asks) == (asset.book.bids, asset.book.asks):
            self._end(twin, "harmless" if twin.messages == 1 else "overwritten")
            return False
        twin.blank_hash |= twin.messages == 1 and last.venue_hash is None
        if "hash" not in twin.noticed and last.venue_hash is not None:
            found = twin.book.find_last_trade(
                last.venue_hash, last.market, last.asset, last.venue_ms,
                self.parameters[last.asset], asset.last_trade,
            )  # fmt: skip
            if found is None:
                twin.noticed["hash"] = twin.messages
        if last.has_best and (twin.book.best_bid(), twin.book.best_ask()) != (
            last.best_bid,
            last.best_ask,
        ):
            twin.noticed["best price"] = twin.messages
            self._end(twin, "noticed")
            return False
        return True

    def close(self) -> None:
        for twins in self.active.values():
            for twin in twins:
                self._end(twin, "time over")
                twin.wrong_s = HORIZON_NS / 1e9
        self.active.clear()


def interval(top: np.ndarray, bottom: np.ndarray, draws: np.ndarray) -> list[float]:
    """Share and its 95% interval, resampling markets. ``top`` and ``bottom`` are per market."""
    shares = top[draws].sum(axis=1) / np.maximum(bottom[draws].sum(axis=1), 1)
    low, high = np.quantile(shares, [0.025, 0.975])
    return [float(top.sum() / bottom.sum()), float(low), float(high)]


def summary(twins: list[Twin]) -> dict[str, Any]:
    outcomes = Counter(t.ended if t.messages else "no later message" for t in twins)
    wrong = [t for t in twins if t.messages and t.ended != "harmless"]
    by_market: dict[str, list[Twin]] = defaultdict(list)
    for twin in wrong:
        by_market[twin.market].append(twin)
    groups = list(by_market.values())
    bottom = np.array([len(g) for g in groups])
    rng = np.random.default_rng(SEED)
    draws = rng.integers(0, len(groups), (RESAMPLES, len(groups)))
    noticed: dict[str, Any] = {}
    for check in CHECKS:
        noticed[check] = {}
        for limit in (*WITHIN, None):
            top = np.array(
                [sum(check in t.noticed and t.noticed[check] <= (limit or 10**9) for t in g)
                 for g in groups]
            )  # fmt: skip
            noticed[check][str(limit or "ever")] = {
                "share": interval(top, bottom, draws),
                "markets_equal": interval(top / bottom, np.ones(len(groups)), draws),
            }
    no_hash = [t for t in wrong if "hash" not in t.noticed]
    unseen = sorted(t.wrong_s for t in wrong if "best price" not in t.noticed)
    steps = sorted({round(10 ** (k / 10)) for k in range(41)})
    return {
        "sites": len(twins),
        "outcomes": dict(outcomes),
        "wrong_books": len(wrong),
        "markets": len(groups),
        "noticed": noticed,
        "missed_by_hash": {
            "n": len(no_hash),
            "blank_hash": sum(t.blank_hash for t in no_hash),
            "noticed_by_best_price": sum("best price" in t.noticed for t in no_hash),
        },
        "unnoticed_by_best_price_wrong_seconds": {
            "n": len(unseen),
            **{f"p{q}": float(np.quantile(unseen, q / 100)) for q in (50, 90) if unseen},
        },
        "best_price_curve": [
            [n, sum(t.noticed.get("best price", 10**9) <= n for t in wrong) / len(wrong)]
            for n in steps
        ],
    }


def run(directory: Path, sites: int = SITES) -> dict[str, Any]:
    manifest = rawlog.read_manifest(directory)
    names = sorted(manifest)  # fixed now: a live recorder may seal another segment meanwhile
    ends: dict[str, int] = {}
    for name in names:
        ends[manifest[name].run_id] = manifest[name].last_wall_ns or 0

    def replay(follower: Follower) -> None:
        for name in names:
            raw = rawlog.load_segment(directory / name, manifest[name])
            follower.segment(manifest[name], rawlog.scan(raw)[0])

    census = Census(ends)
    replay(census)
    planned: dict[int, list[str]] = defaultdict(list)
    for fault in FAULTS:
        population = census.eligible[fault]
        chosen = random.Random(f"{SEED} {fault}").sample(population, min(sites, len(population)))
        for number in chosen:
            planned[number].append(fault)
    experiment = Experiment(dict(planned))
    replay(experiment)
    experiment.close()
    return {
        "segments": len(names),
        "first_wall_ns": manifest[names[0]].first_wall_ns,
        "last_wall_ns": manifest[names[-1]].last_wall_ns,
        "eligible": {fault: len(numbers) for fault, numbers in census.eligible.items()},
        "eligible_markets": len(census.markets),
        "busiest_market_share": max(census.markets.values()) / census.markets.total(),
        "seed": SEED,
        "faults": {
            fault: summary([t for t in experiment.finished if t.fault == fault]) for fault in FAULTS
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("raw", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--sites", type=int, default=SITES)
    arguments = parser.parse_args()
    result = run(arguments.raw, arguments.sites)
    arguments.output.parent.mkdir(parents=True, exist_ok=True)
    arguments.output.write_text(json.dumps(result, indent=1) + "\n")


if __name__ == "__main__":
    main()
