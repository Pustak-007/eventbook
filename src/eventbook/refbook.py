"""The reference order book: the most obvious correct implementation, at any cost in speed.

Every faster book is tested against this one, so it should be possible to check it by reading it.
Best prices are found by looking at all levels, never cached.
"""

from __future__ import annotations

from collections.abc import Iterable

from .normalize import BID, Level
from .venuehash import HashParameters, find_last_trade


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

    def size_at(self, side: str, price: int) -> int:
        return (self.bids if side == BID else self.asks).get(price, 0)

    def best_bid(self) -> int | None:
        return max(self.bids, default=None)

    def best_ask(self) -> int | None:
        return min(self.asks, default=None)

    def is_crossed(self) -> bool:
        bid, ask = self.best_bid(), self.best_ask()
        return bid is not None and ask is not None and bid >= ask

    def is_empty(self) -> bool:
        return not self.bids and not self.asks

    def equals(self, bids: Iterable[Level], asks: Iterable[Level]) -> bool:
        return self.bids == dict(bids) and self.asks == dict(asks)

    def find_last_trade(
        self,
        venue_hash: str,
        market: str,
        asset: str,
        venue_ms: int,
        parameters: HashParameters,
        guess: str,
    ) -> str | None:
        """See :func:`eventbook.venuehash.find_last_trade`."""
        return find_last_trade(
            venue_hash, market, asset, venue_ms, self.bids, self.asks, parameters, guess
        )
