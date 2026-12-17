"""The C++ order book with the same interface as :class:`~eventbook.refbook.ReferenceBook`.

It stores one slot per price tick. Every price seen in the captures so far is a multiple of 0.001,
which is the default. A price off that grid is never rounded: it raises ``OffGrid``, or, when the
caller passes ``on_regrid``, the caller is told and the book moves to the coarsest finer tick that
fits (0.0001, then 0.00001, then 0.000001, where every price fits).
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable
from functools import lru_cache

from . import _core
from ._core import OffGrid
from .normalize import BID, Level
from .venuehash import CANDIDATES, HashParameters

__all__ = ["DEFAULT_TICK", "LadderBook", "OffGrid"]

DEFAULT_TICK = 1_000
FINER_TICKS = (100, 10, 1)


class LadderBook:
    def __init__(
        self, tick: int = DEFAULT_TICK, *, on_regrid: Callable[[int, int], None] | None = None
    ) -> None:
        self._core = _core.Book(tick)
        self._on_regrid = on_regrid
        # Bound once: these two run on every update.
        self.best_bid = self._core.best_bid
        self.best_ask = self._core.best_ask

    @property
    def bids(self) -> dict[int, int]:
        """A copy, lowest price first."""
        return self._core.bids

    @property
    def asks(self) -> dict[int, int]:
        """A copy, lowest price first."""
        return self._core.asks

    @property
    def tick(self) -> int:
        return self._core.tick

    def replace(self, bids: Iterable[Level], asks: Iterable[Level]) -> None:
        bids, asks = list(bids), list(asks)
        try:
            self._core.replace(bids, asks)
        except OffGrid as error:
            self._refine([price for price, _ in (*bids, *asks)], error)
            self._core.replace(bids, asks)

    def set_level(self, side: str, price: int, size: int) -> bool:
        try:
            return self._core.set_level(side == BID, price, size)
        except OffGrid as error:
            self._refine([price], error)
            return self._core.set_level(side == BID, price, size)

    def size_at(self, side: str, price: int) -> int:
        return self._core.size_at(side == BID, price)

    def _refine(self, prices: list[int], error: OffGrid) -> None:
        if self._on_regrid is None:
            raise error
        old = self.tick
        for tick in FINER_TICKS:
            # The levels already in the book have to fit too, hence the first condition.
            if old % tick == 0 and all(price % tick == 0 for price in prices):
                self._core.regrid(tick)
                self._on_regrid(next(price for price in prices if price % old), tick)
                return
        raise error

    def is_crossed(self) -> bool:
        return self._core.is_crossed()

    def is_empty(self) -> bool:
        return self._core.is_empty()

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
        """As :func:`eventbook.venuehash.find_last_trade`, which is the reference for this."""
        before_ms, after_bids, after_asks, tail = _frame(market, asset, parameters)
        for candidates in ([guess], CANDIDATES):
            found = self._core.first_match(
                venue_hash, f'{before_ms}{venue_ms}","hash":"","bids":', after_bids, after_asks,
                tail, candidates,
            )  # fmt: skip
            if found is not None:
                return found
        return None


@lru_cache(maxsize=100_000)
def _frame(market: str, asset: str, p: HashParameters) -> tuple[str, str, str, str]:
    """The parts of the venue's document that stay the same from one update to the next."""
    text = json.dumps
    return (
        f'{{"market":{text(market)},"asset_id":{text(asset)},"timestamp":"',
        ',"asks":',
        f',"min_order_size":{text(p.min_order_size)},"tick_size":{text(p.tick_size)}'
        f',"neg_risk":{text(p.neg_risk)},"last_trade_price":"',
        '"}' if p.version == "v1" else f'","version":"{p.version}"}}',
    )
