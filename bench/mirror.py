"""Does comparing a market's YES book with its NO book notice a wrong book?

Part of bench/detection.py, which calls :func:`run`. The rule, fixed beforehand, is the addition at
the end of docs/detection-rule.md.
"""

from __future__ import annotations

import random
from collections import Counter, defaultdict
from dataclasses import dataclass
from typing import Any

from follow import (
    AT_ONCE,
    HORIZON_NS,
    LOST_NS,
    NOTHING,
    SEED,
    Follower,
    Key,
    Message,
    copy_of,
    shares,
)

from eventbook.fastbook import LadderBook
from eventbook.normalize import MICRO, LevelChange, Snapshot
from eventbook.quality import Asset
from eventbook.rawlog import Record


@dataclass(slots=True)
class Pair:
    """A consumer's two books of one market after one fault."""

    fault: str
    market: str
    started_ns: int
    resumes_ns: int
    books: dict[str, LadderBook]  # by asset
    frames: int = 0
    noticed: int | None = None  # number of frames it took
    with_snapshot: bool = False
    ended: str = ""
    wrong_at_once: bool = True  # false for a loss that changes nothing


def is_mirrored(a: LadderBook, b: LadderBook) -> bool:
    """Whether every bid of one book is an offer of the other at one minus its price."""
    return a.bids == {MICRO - p: s for p, s in b.asks.items()} and a.asks == {
        MICRO - p: s for p, s in b.bids.items()
    }


class Mirror(Follower):
    """Follows a damaged pair of books from every planned message, frame by frame."""

    def __init__(self, planned: dict[int, list[str]], seed: int = SEED) -> None:
        super().__init__(planned)
        self.random = random.Random(f"{seed} mirror")
        self.active: dict[str, list[Pair]] = defaultdict(list)  # by the smaller asset name
        self.finished: list[Pair] = []
        self._parts: dict[str, Message] = {}  # this frame's changes, by asset
        self._replaced: set[str] = set()  # assets with a snapshot in this frame

    def on_message(self, last: LevelChange, asset: Asset, message: Message) -> None:
        assert last.asset not in self._parts, "one message per asset and frame"
        self._parts[last.asset] = message

    def on_snapshot(self, event: Snapshot) -> None:
        self._replaced.add(event.asset)

    def record(self, record: Record, segment: str = "") -> None:
        super().record(record, segment)
        assert not self._replaced & self._parts.keys(), "a frame is a snapshot or a change"
        touched = self._replaced | self._parts.keys()
        for name in sorted({min(a, self.other[a]) for a in touched if a in self.other}):
            self._frame(name, self.other[name])
        self._parts.clear()
        self._replaced.clear()

    def _frame(self, a: str, b: str) -> None:
        pairs = [pair for pair in self.active.pop(a, []) if self._follow(pair)]
        for name in (a, b):
            message = self._parts.get(name)
            for fault in self.planned.get(message.number, ()) if message else ():
                pair = self._damage(fault, name, self.other[name])
                if fault.startswith("lost") or self._check(pair):
                    pairs.append(pair)
        if pairs:
            self.active[a] = pairs

    def _before(self, name: str) -> LadderBook:
        """The true book as it was before this frame."""
        truth = self.assets[name].book
        book = copy_of(truth.bids, truth.asks)
        if name in self._parts:
            for key, size in self._parts[name].sizes.items():
                book.set_level(*key, size)
        return book

    def _damage(self, fault: str, name: str, other: str) -> Pair:
        message, now = self._parts[name], self._now_ns
        market = message.changes[0].market
        if fault.startswith("lost"):
            books = {asset: self._before(asset) for asset in (name, other)}
            resumes = now + LOST_NS if fault == "lost minute" else now
            pair = Pair(fault, market, now, resumes, books)
            pair.wrong_at_once = not self._is_right(pair)
            return pair
        truths = {asset: self.assets[asset] for asset in (name, other)}
        books = {asset: copy_of(t.book.bids, t.book.asks) for asset, t in truths.items()}
        key: Key
        if fault == "ignored removal":
            key = self.random.choice(message.removed(truths[name]))
            books[name].set_level(*key, message.sizes[key])
        else:
            key = self.random.choice(message.stored(truths[name]))
            books[name].set_level(*key, books[name].size_at(*key) + MICRO)
        return Pair(fault, market, now, now, books)

    def _follow(self, pair: Pair) -> bool:
        """Apply this frame. False once the observation of the pair is over."""
        if self._now_ns >= pair.started_ns + HORIZON_NS:
            return self._end(pair, "time over")
        if self._now_ns < pair.resumes_ns:
            return True
        for name, book in pair.books.items():
            if name in self._replaced:
                truth = self.assets[name].book
                book.replace(truth.bids.items(), truth.asks.items())
            elif name in self._parts:
                for change in self._parts[name].changes:
                    book.set_level(change.side, change.price, change.size)
        return self._check(pair)

    def _check(self, pair: Pair) -> bool:
        pair.frames += 1
        if self._is_right(pair):
            return self._end(
                pair,
                (AT_ONCE if pair.wrong_at_once else NOTHING) if pair.frames == 1 else "repaired",
            )
        if not is_mirrored(*pair.books.values()):
            pair.noticed = pair.frames
            pair.with_snapshot = bool(self._replaced & pair.books.keys())
            return self._end(pair, "noticed")
        return True

    def _is_right(self, pair: Pair) -> bool:
        return all(
            (book.bids, book.asks) == (self.assets[name].book.bids, self.assets[name].book.asks)
            for name, book in pair.books.items()
        )

    def _end(self, pair: Pair, why: str) -> bool:
        pair.ended = why
        self.finished.append(pair)
        return False

    def close(self) -> None:
        for pairs in self.active.values():
            for pair in pairs:
                self._end(pair, "time over")
        self.active.clear()


def summary(pairs: list[Pair], events: dict[str, str]) -> dict[str, Any]:
    damaged = [p for p in pairs if p.wrong_at_once]
    lasting = [p for p in damaged if p.frames and p.ended != AT_ONCE]
    seen = [p for p in lasting if p.noticed is not None]
    return {
        "outcomes": dict(Counter(p.ended if p.frames else "no later message" for p in pairs)),
        "wrong_pairs": len(lasting),
        "noticed": len(seen),
        "noticed_at_once": sum(p.noticed == 1 for p in seen),
        "noticed_with_a_snapshot": sum(p.with_snapshot for p in seen),
        "of_lasting": shares([(p.market, p.noticed is not None) for p in lasting], events),
        "of_all": shares([(p.market, p.noticed is not None) for p in damaged], events),
    }
