"""What the fault experiments share: settings, and a checker that knows where messages end."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field

import numpy as np

from eventbook.fastbook import LadderBook
from eventbook.normalize import Event, LevelChange, Snapshot
from eventbook.quality import Asset, Checker

SITES, SEED, RESAMPLES = 3_000, 20261217, 2_000
HORIZON_NS, LOST_NS = 600 * 10**9, 60 * 10**9

# Two ways an observation can end at its first check.
AT_ONCE, NOTHING = "repaired by the next message", "changed nothing"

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


def interval(top: np.ndarray, bottom: np.ndarray, draws: np.ndarray) -> list[float]:
    """Share and its 95% interval. ``top`` and ``bottom`` are per group, ``draws`` picks groups."""
    shares = top[draws].sum(axis=1) / np.maximum(bottom[draws].sum(axis=1), 1)
    low, high = np.quantile(shares, [0.025, 0.975])
    return [float(top.sum() / bottom.sum()), float(low), float(high)]


def shares(cases: list[tuple[str, bool]], events: dict[str, str]) -> dict[str, list[float]]:
    """Share of the cases that are true, where each case is (market, true or not).

    Errors in one market are alike, and so are markets of one event, so the interval of ``share``
    resamples events. ``share_by_market`` resamples markets, as the rule first said, and
    ``markets_equal`` is the average over the markets that have a case, each counting the same.
    """
    found: dict[str, list[float]] = {}

    def table(group: Callable[[str], str]) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        sums: dict[str, list[int]] = defaultdict(lambda: [0, 0])
        for market, true in cases:
            sums[group(market)][0] += true
            sums[group(market)][1] += 1
        top, bottom = np.array(list(sums.values())).T
        size = (RESAMPLES, len(sums))
        return top, bottom, np.random.default_rng(SEED).integers(0, len(sums), size)

    found["share"] = interval(*table(lambda market: events[market]))
    top, bottom, draws = table(lambda market: market)
    found["share_by_market"] = interval(top, bottom, draws)
    found["markets_equal"] = interval(top / bottom, np.ones(len(bottom)), draws)
    return found
