"""What the fault experiments share: settings, and a checker that knows where messages end."""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np

from eventbook.fastbook import LadderBook
from eventbook.normalize import Event, LevelChange, Snapshot
from eventbook.quality import Asset, Checker

SITES, SEED, RESAMPLES = 3_000, 20261217, 2_000
HORIZON_NS, LOST_NS = 600 * 10**9, 60 * 10**9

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
    """Share and its 95% interval, resampling markets. ``top`` and ``bottom`` are per market."""
    shares = top[draws].sum(axis=1) / np.maximum(bottom[draws].sum(axis=1), 1)
    low, high = np.quantile(shares, [0.025, 0.975])
    return [float(top.sum() / bottom.sum()), float(low), float(high)]


def share_by_market(top: np.ndarray, bottom: np.ndarray) -> dict[str, list[float]]:
    """Both ways to average over markets: every wrong book equal, and every market equal."""
    rng = np.random.default_rng(SEED)
    draws = rng.integers(0, len(bottom), (RESAMPLES, len(bottom)))
    return {
        "share": interval(top, bottom, draws),
        "markets_equal": interval(top / bottom, np.ones(len(bottom)), draws),
    }
