"""Polymarket's own checksum of an order book, recomputed from a rebuilt book.

Every book message and every change carries a SHA-1 of the venue's JSON rendering of the *whole*
book after that message. Recomputing it from our levels therefore checks all depth, not just the
best prices: a single wrong size anywhere gives a different hash.

The field order is the one in Polymarket's open-source client (py-clob-client,
``generate_orderbook_summary_hash``); version "v2" markets append a ``version`` field, which was
found by trying the orders against captured messages.

The rendering has one input the update stream does not always give: the last trade price. The venue
may write it in terms of either outcome and with or without trailing zeros. When the value we last
saw does not reproduce the hash we try every price on the 0.001 grid. That search has about two
thousand candidates against a 160-bit hash, so it cannot turn a wrong book into a match; it can only
recover the missing field.
"""

from __future__ import annotations

import hashlib
import itertools
import json
from collections.abc import Iterator
from dataclasses import dataclass

from .normalize import MICRO


@dataclass(frozen=True, slots=True)
class HashParameters:
    """Market settings that enter the hash, as listed in the venue's metadata."""

    min_order_size: str
    tick_size: str
    neg_risk: bool
    version: str

    @classmethod
    def from_listing(cls, body: str) -> HashParameters | None:
        market = json.loads(body)
        try:
            return cls(
                str(market["orderMinSize"]),
                str(market["orderPriceMinTickSize"]),
                bool(market["negRisk"]),
                str(market["version"]),
            )
        except KeyError:
            return None


def to_text(micro: int) -> str:
    """Shortest decimal text, the way the venue writes prices and sizes: 100000 -> ``0.1``."""
    whole, fraction = divmod(micro, MICRO)
    return f"{whole}.{fraction:06d}".rstrip("0").rstrip(".")


def _side(levels: dict[int, int], *, descending: bool) -> list[dict[str, str]]:
    return [
        {"price": to_text(price), "size": to_text(levels[price])}
        for price in sorted(levels, reverse=descending)
    ]


def _candidates() -> Iterator[str]:
    for thousandths in range(1001):
        text = f"{thousandths / 1000:.3f}"
        yield text
        while text[-1] in "0." and len(text) > 1:
            text = text[:-1]
            yield text
    yield ""


CANDIDATES = tuple(dict.fromkeys(_candidates()))


def find_last_trade(
    venue_hash: str,
    market: str,
    asset: str,
    venue_ms: int,
    bids: dict[int, int],
    asks: dict[int, int],
    parameters: HashParameters,
    guess: str,
    *,
    search: bool = True,
) -> str | None:
    """The last trade price that gives this book the venue's hash, or ``None`` if none does.

    Getting any value back proves the levels are right.
    """
    document = {
        "market": market,
        "asset_id": asset,
        "timestamp": str(venue_ms),
        "hash": "",
        "bids": _side(bids, descending=False),
        "asks": _side(asks, descending=True),
        "min_order_size": parameters.min_order_size,
        "tick_size": parameters.tick_size,
        "neg_risk": parameters.neg_risk,
    }
    head = json.dumps(document, separators=(",", ":"))[:-1] + ',"last_trade_price":"'
    tail = '"}' if parameters.version == "v1" else f'","version":"{parameters.version}"}}'
    return match_last_trade(venue_hash, head.encode(), tail, guess, search=search)


def match_last_trade(
    venue_hash: str, head: bytes, tail: str, guess: str, *, search: bool = True
) -> str | None:
    """The text between ``head`` and ``tail`` that gives the hash: the guess or a candidate."""
    started = hashlib.sha1(head, usedforsecurity=False)
    for text in itertools.chain((guess,), CANDIDATES if search else ()):
        attempt = started.copy()
        attempt.update((text + tail).encode())
        if attempt.hexdigest() == venue_hash:
            return text
    return None
