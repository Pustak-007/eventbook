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

import listing
import mirror
import numpy as np
from follow import (
    AT_ONCE,
    HORIZON_NS,
    LOST_NS,
    NOTHING,
    SEED,
    SITES,
    Follower,
    Message,
    copy_of,
    shares,
)

from eventbook import rawlog
from eventbook.fastbook import LadderBook
from eventbook.normalize import MICRO, LevelChange, Snapshot
from eventbook.quality import Asset

FAULTS = ("lost message", "lost minute", "ignored removal", "wrong size")
CHECKS = ("sequence", "best price", "hash")
WITHIN = (1, 10, 100)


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
    wrong_at_once: bool = True  # false for a loss that changes nothing


class Census(Follower):
    """First pass: lists the messages each fault may be sampled from."""

    def __init__(self, run_ends: dict[str, int]) -> None:
        super().__init__()
        self.run_ends = run_ends
        self.eligible: dict[str, list[int]] = {fault: [] for fault in FAULTS}
        self.markets: Counter[str] = Counter()
        self.received: Counter[str] = Counter()  # messages of every market, eligible or not

    def on_message(self, last: LevelChange, asset: Asset, message: Message) -> None:
        self.received[last.market] += 1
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
            twin = Twin(
                fault, last.market, now, resumes, book, message.old_epoch, message.old_seq
            )  # fmt: skip
            twin.wrong_at_once = not self._is_right(twin, asset)
            return twin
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
        if self._is_right(twin, asset):
            self._end(
                twin,
                (AT_ONCE if twin.wrong_at_once else NOTHING)
                if twin.messages == 1
                else "overwritten",
            )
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

    @staticmethod
    def _is_right(twin: Twin, asset: Asset) -> bool:
        return (twin.book.bids, twin.book.asks) == (asset.book.bids, asset.book.asks)

    def close(self) -> None:
        for twins in self.active.values():
            for twin in twins:
                self._end(twin, "time over")
                twin.wrong_s = HORIZON_NS / 1e9
        self.active.clear()


def summary(twins: list[Twin], events: dict[str, str]) -> dict[str, Any]:
    """``lasting`` books were still wrong when the next message came; ``damaged`` ones include those
    that this message repaired, so that only sequence numbers had a chance."""
    damaged = [t for t in twins if t.wrong_at_once]
    lasting = [t for t in damaged if t.messages and t.ended != AT_ONCE]
    repaired = sorted(t.wrong_s for t in damaged if t.ended == AT_ONCE)

    def share(of: list[Twin], check: str, limit: int | None = None) -> dict[str, list[float]]:
        most = limit or 10**9
        return shares([(t.market, t.noticed.get(check, most + 1) <= most) for t in of], events)

    no_hash = [t for t in lasting if "hash" not in t.noticed]
    unseen = sorted(t.wrong_s for t in damaged if "best price" not in t.noticed)
    steps = sorted({round(10 ** (k / 10)) for k in range(41)})
    return {
        "sites": len(twins),
        "damaged": len(damaged),
        "outcomes": dict(Counter(t.ended if t.messages else "no later message" for t in twins)),
        "endings": dict(Counter(t.ended for t in damaged)),
        "wrong_books": len(lasting),
        "markets": len({t.market for t in lasting}),
        "events": len({events[t.market] for t in lasting}),
        "noticed": {
            check: {str(limit or "ever"): share(lasting, check, limit) for limit in (*WITHIN, None)}
            for check in CHECKS
        },
        "noticed_of_all": {check: share(damaged, check) for check in CHECKS},
        "repaired_at_once_seconds": quantiles(repaired),
        "missed_by_hash": {
            "n": len(no_hash),
            "blank_hash": sum(t.blank_hash for t in no_hash),
            "noticed_by_best_price": sum("best price" in t.noticed for t in no_hash),
        },
        "unnoticed_by_best_price_wrong_seconds": quantiles(unseen),
        "best_price_curve": [
            [n, sum(t.noticed.get("best price", 10**9) <= n for t in lasting) / len(lasting)]
            for n in steps
        ],
    }


def quantiles(seconds: list[float]) -> dict[str, float]:
    if not seconds:
        return {"n": 0}
    values = {f"p{q}": float(np.quantile(seconds, q / 100)) for q in (50, 90)}
    return {"n": len(seconds), **values, "max": max(seconds)}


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

    listed = {token.market: token for token in listing.read(directory).values()}
    events = {market: token.event for market, token in listed.items()}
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
    pairs = mirror.Mirror(dict(planned))
    replay(pairs)
    pairs.close()
    tags: Counter[str] = Counter()
    for market, messages in census.received.items():
        tags[listed[market].tag] += messages
    return {
        "segments": len(names),
        "first_wall_ns": manifest[names[0]].first_wall_ns,
        "last_wall_ns": manifest[names[-1]].last_wall_ns,
        "eligible": {fault: len(numbers) for fault, numbers in census.eligible.items()},
        "eligible_markets": len(census.markets),
        "eligible_events": len({events[market] for market in census.markets}),
        "messages_by_tag": {tag: n / tags.total() for tag, n in tags.most_common()},
        "busiest_market_share": max(census.markets.values()) / census.markets.total(),
        "seed": SEED,
        "faults": {
            fault: summary([t for t in experiment.finished if t.fault == fault], events)
            | {
                "yes_against_no": mirror.summary(
                    [p for p in pairs.finished if p.fault == fault], events
                )
            }
            for fault in FAULTS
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
