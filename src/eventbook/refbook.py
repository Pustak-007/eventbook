"""The reference order book: the most obvious correct implementation, at any cost in speed.

Every faster book is tested against this one, so it should be possible to check it by reading it.
Best prices are found by looking at all levels, never cached.
"""

from __future__ import annotations

from collections.abc import Iterable

from .normalize import BID, Level


class ReferenceBook:
    """Aggregate size by price for one asset. Prices and sizes are in millionths."""

    def __init__(self) -> None:
        self.bids: dict[int, int] = {}
        self.asks: dict[int, int] = {}

    def replace(self, bids: Iterable[Level], asks: Iterable[Level]) -> None:
        self.bids = dict(bids)
        self.asks = dict(asks)

    def set_level(self, side: str, price: int, size: int) -> bool:
        """Set the total size at a price; zero removes it. Returns whether the level was there."""
        levels = self.bids if side == BID else self.asks
        existed = price in levels
        if size == 0:
            levels.pop(price, None)
        else:
            levels[price] = size
        return existed

    def best_bid(self) -> int | None:
        return max(self.bids, default=None)

    def best_ask(self) -> int | None:
        return min(self.asks, default=None)

    def is_crossed(self) -> bool:
        bid, ask = self.best_bid(), self.best_ask()
        return bid is not None and ask is not None and bid >= ask

    def equals(self, bids: Iterable[Level], asks: Iterable[Level]) -> bool:
        return self.bids == dict(bids) and self.asks == dict(asks)
