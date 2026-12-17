"""Raw records to typed events. Pure: the same record always gives the same events.

Two rules. Prices and sizes become integers in millionths, parsed from the decimal text and never
through a float, so equality between two books means equality. And nothing is dropped silently: what
cannot be parsed becomes a :class:`Quarantined` event, and every message reports a fingerprint of
its schema, so a new field shows up in the counts on the day the venue adds it.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from .rawlog import Kind, Record, Source

MICRO = 1_000_000
_DECIMAL = re.compile(r"(\d{0,12})(?:\.(\d*))?", re.ASCII)

BID, ASK = "bid", "ask"
_SIDES = {"BUY": BID, "SELL": ASK}

Level = tuple[int, int]  # price, size; both in millionths


@dataclass(frozen=True, slots=True)
class Snapshot:
    """A full book for one asset. ``epoch`` and ``seq`` are absent from the first one the venue
    sends after a subscription, so that one cannot be tied to the update stream by number."""

    venue: str
    market: str
    asset: str
    bids: tuple[Level, ...]
    asks: tuple[Level, ...]
    venue_ms: int | None
    epoch: str | None = None
    seq: int | None = None
    venue_hash: str | None = None
    tick_size: str | None = None  # as text: these two enter the venue's hash verbatim
    last_trade: str | None = None


@dataclass(frozen=True, slots=True)
class LevelChange:
    """New total size at one price. Zero removes the level.

    ``best_bid`` and ``best_ask`` are the venue's own values *after the whole message*, not after
    this change, so they may only be compared when ``closes_message`` is true (the last change for
    this asset in the message). ``None`` means that side is empty.
    """

    market: str
    asset: str
    side: str
    price: int
    size: int
    best_bid: int | None
    best_ask: int | None
    has_best: bool
    epoch: str | None
    seq: int | None
    venue_ms: int
    closes_message: bool
    # Of the book after the whole message, like the best prices. The venue leaves it blank once a
    # resolved market's book has been emptied; that is a missing hash, not a wrong one.
    venue_hash: str | None = None


@dataclass(frozen=True, slots=True)
class Trade:
    market: str
    asset: str
    side: str
    price: int
    size: int
    venue_ms: int
    transaction: str
    price_text: str


@dataclass(frozen=True, slots=True)
class TickSize:
    """Handled as the venue documents it; not yet seen in a capture when this was written."""

    market: str
    asset: str
    old: int
    new: int
    venue_ms: int


@dataclass(frozen=True, slots=True)
class MarketInfo:
    """Metadata exactly as listed at one moment. ``body`` is the venue's whole JSON object."""

    venue: str
    market: str
    assets: tuple[str, ...]
    body: str


@dataclass(frozen=True, slots=True)
class Connected:
    connection: int
    assets: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Disconnected:
    connection: int
    reason: str


@dataclass(frozen=True, slots=True)
class RecorderNote:
    body: str


@dataclass(frozen=True, slots=True)
class Quarantined:
    """Something in the record was not understood. The bytes themselves stay in the raw log."""

    reason: str


Event = (
    Snapshot
    | LevelChange
    | Trade
    | TickSize
    | MarketInfo
    | Connected
    | Disconnected
    | RecorderNote
    | Quarantined
)


@dataclass(slots=True)
class Normalized:
    events: list[Event] = field(default_factory=list)
    schemas: Counter[str] = field(default_factory=Counter)


def to_micro(text: str) -> int:
    """``"0.981"`` to ``981000``. Refuses anything that would need rounding."""
    if not isinstance(text, str):
        raise ValueError(f"expected decimal text, got {text!r}")
    match = _DECIMAL.fullmatch(text)
    if match is None or not any(match.groups()):
        raise ValueError(f"not a plain decimal: {text!r}")
    whole, fraction = match[1] or "0", match[2] or ""
    if fraction[6:].strip("0"):
        raise ValueError(f"finer than one millionth: {text!r}")
    return int(whole) * MICRO + int(fraction[:6].ljust(6, "0"))


def to_price(text: str) -> int:
    price = to_micro(text)
    if not 0 < price < MICRO:
        raise ValueError(f"price outside (0, 1): {text!r}")
    return price


def _text(value: Any) -> str:
    """A string that can be stored. JSON can smuggle in halves of characters, which cannot."""
    if not isinstance(value, str):
        raise ValueError(f"expected text, got {value!r}")
    if not value.isascii():
        value.encode()
    return value


def _whole(value: Any) -> int:
    """A non-negative 64-bit integer, given as a number."""
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError(f"expected a 64-bit count, got {value!r}")
    return value


def _milliseconds(value: Any) -> int:
    """The venue writes its time stamps as decimal text."""
    return _whole(int(value) if isinstance(value, str) and len(value) < 20 else value)


def _position(item: dict[str, Any]) -> tuple[str | None, int | None]:
    """``epoch`` and ``seq``. One without the other would be a number that means nothing."""
    epoch, seq = item.get("epoch"), item.get("seq")
    if epoch is None and seq is None:
        return None, None
    return _text(epoch), _whole(seq)


def _optional(value: Any) -> str | None:
    return None if value is None else _text(value)


def shape(value: Any) -> str:
    """Structure without content: ``{a:str,b:[{p:str}]}``. A list shows each distinct item shape."""
    if isinstance(value, dict):
        return "{" + ",".join(f"{k}:{shape(value[k])}" for k in sorted(value)) + "}"
    if isinstance(value, list):
        return "[" + "|".join(sorted({shape(item) for item in value})) + "]"
    return type(value).__name__


_CHANGE = (
    "{asset_id:str,best_ask:str,best_bid:str,epoch:str,hash:str,"
    "price:str,seq:int,side:str,size:str}"
)
_COMMON = "event_type:str,hash:str"
_LEVELS = "[{price:str,size:str}]"
_FIRST = f"{_COMMON},last_trade_price:str,market:str,tick_size:str,timestamp:str"

# Every schema seen so far. A side with no orders is an empty list, which is not a new schema.
KNOWN_SCHEMAS: dict[str, str] = {
    f"{{event_type:str,market:str,price_changes:[{_CHANGE}],timestamp:str}}": "price_change",
    "{asset_id:str,event_type:str,fee_rate_bps:str,market:str,price:str,side:str,size:str,"
    "timestamp:str,transaction_hash:str}": "last_trade_price",
    f"{{asks:{_LEVELS},asset_id:str,bids:{_LEVELS},{_FIRST}}}": "book, first",
    f"{{asks:{_LEVELS},asset_id:str,bids:{_LEVELS},{_FIRST},version:str}}": "book, first, version",
    f"{{asks:{_LEVELS},asset_id:str,bids:{_LEVELS},epoch:str,{_COMMON},market:str,seq:int,"
    "timestamp:str}": "book, sequenced",
}


def schema_name(message: dict[str, Any]) -> str:
    """Registered name of the message's schema, or ``new: ...`` with the full shape."""
    full = {k: ([{"price": "", "size": ""}] if v == [] and k in ("bids", "asks") else v)
            for k, v in message.items()}  # fmt: skip
    found = shape(full)
    return KNOWN_SCHEMAS.get(found, f"new: {found}")


def normalize(record: Record) -> Normalized:
    out = Normalized()
    try:
        if record.kind == Kind.FRAME and record.source == Source.POLYMARKET_WS:
            _frame(json.loads(record.payload), out)
        elif record.kind == Kind.REST:
            _rest(record, out)
        elif record.kind == Kind.CONNECT:
            note = json.loads(record.payload)
            out.events.append(Connected(note["connection"], tuple(note["assets_ids"])))
        elif record.kind == Kind.DISCONNECT:
            note = json.loads(record.payload)
            out.events.append(Disconnected(note["connection"], note["reason"]))
        elif record.kind == Kind.NOTE:
            out.events.append(RecorderNote(record.payload.decode()))
        else:
            out.events.append(Quarantined(f"unknown record kind {record.kind}/{record.source}"))
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        out.events.append(Quarantined(f"{type(error).__name__}: {error}"))
    return out


def _frame(decoded: Any, out: Normalized) -> None:
    for message in decoded if isinstance(decoded, list) else [decoded]:
        # One bad message must not take its neighbours in the same frame with it.
        try:
            out.schemas[schema_name(message)] += 1
            parse = _PARSERS.get(message["event_type"])
            if parse is None:
                out.events.append(Quarantined(f"unknown event_type {message['event_type']!r}"))
            else:
                out.events.extend(parse(message))
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            out.events.append(Quarantined(f"{type(error).__name__}: {error}"))


def _levels(items: list[dict[str, str]]) -> tuple[Level, ...]:
    levels = tuple((to_price(i["price"]), to_micro(i["size"])) for i in items)
    if len({price for price, _ in levels}) != len(levels):
        raise ValueError("a price appears twice on one side")
    if any(size == 0 for _, size in levels):
        raise ValueError("snapshot level with zero size")
    return levels


def _book(m: dict[str, Any]) -> list[Event]:
    epoch, seq = _position(m)
    return [
        Snapshot(
            "polymarket",
            _text(m["market"]),
            _text(m["asset_id"]),
            _levels(m["bids"]),
            _levels(m["asks"]),
            _milliseconds(m["timestamp"]),
            epoch,
            seq,
            _optional(m.get("hash")) or None,
            _optional(m.get("tick_size")),
            _optional(m.get("last_trade_price")),
        )
    ]


def _best(text: str | None, empty: int) -> int | None:
    """The venue writes an empty side as a bid of 0 or an ask of 1."""
    if text is None:
        return None
    value = to_micro(text)
    return None if value == empty else to_price(text)


def _price_change(m: dict[str, Any]) -> list[Event]:
    items = m["price_changes"]
    last = {item["asset_id"]: position for position, item in enumerate(items)}
    market, venue_ms = _text(m["market"]), _milliseconds(m["timestamp"])
    return [
        LevelChange(
            market,
            _text(item["asset_id"]),
            _SIDES[item["side"]],
            to_price(item["price"]),
            to_micro(item["size"]),
            _best(item.get("best_bid"), 0),
            _best(item.get("best_ask"), MICRO),
            "best_bid" in item and "best_ask" in item,
            *_position(item),
            venue_ms,
            last[item["asset_id"]] == position,
            _optional(item.get("hash")) or None,
        )
        for position, item in enumerate(items)
    ]


def _trade(m: dict[str, Any]) -> list[Event]:
    return [
        Trade(
            _text(m["market"]),
            _text(m["asset_id"]),
            _SIDES[m["side"]],
            to_price(m["price"]),
            to_micro(m["size"]),
            _milliseconds(m["timestamp"]),
            _text(m.get("transaction_hash", "")),
            m["price"],
        )
    ]


def _tick_size(m: dict[str, Any]) -> list[Event]:
    return [
        TickSize(
            _text(m["market"]),
            _text(m["asset_id"]),
            to_micro(m["old_tick_size"]),
            to_micro(m["new_tick_size"]),
            _milliseconds(m["timestamp"]),
        )
    ]


_PARSERS = {
    "book": _book,
    "price_change": _price_change,
    "last_trade_price": _trade,
    "tick_size_change": _tick_size,
}


def _rest(record: Record, out: Normalized) -> None:
    head, _, body = record.payload.partition(b"\n")
    request = json.loads(head)
    path = request["url"].partition("?")[0]
    if request["status"] != 200:
        out.events.append(Quarantined(f"HTTP {request['status']} from {path}"))
        return
    decoded = json.loads(body)
    if record.source == Source.KALSHI_REST and path.endswith("/orderbook"):
        out.events.append(_kalshi_book(path.split("/")[-2], decoded["orderbook_fp"]))
    elif record.source == Source.KALSHI_REST and path.endswith("/markets"):
        _listings(_kalshi_market, decoded["markets"], out)
    elif record.source == Source.POLYMARKET_REST and path.endswith("/events"):
        for event in decoded:
            _listings(_polymarket_market, event.get("markets") or [], out)
    elif record.source == Source.POLYMARKET_REST and path.endswith("/markets"):
        _listings(_polymarket_market, decoded, out)
    else:
        out.events.append(Quarantined(f"unknown endpoint {path}"))


def _listings(parse: Callable[[Any], MarketInfo], markets: list[Any], out: Normalized) -> None:
    """One market that makes no sense must not take the rest of the page with it."""
    for market in markets:
        try:
            out.events.append(parse(market))
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            out.events.append(Quarantined(f"{type(error).__name__}: {error}"))


def _kalshi_market(market: dict[str, Any]) -> MarketInfo:
    ticker = _text(market["ticker"])
    return MarketInfo("kalshi", ticker, (ticker,), _canonical(market))


def _polymarket_market(market: dict[str, Any]) -> MarketInfo:
    assets = tuple(_text(token) for token in json.loads(market.get("clobTokenIds") or "[]"))
    name = _text(market.get("conditionId") or f"gamma:{market['id']}")
    return MarketInfo("polymarket", name, assets, _canonical(market))


def _canonical(value: Any) -> str:
    return _text(json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False))


def _kalshi_book(ticker: str, book: dict[str, Any]) -> Snapshot:
    """Kalshi lists bids for both outcomes and no asks: a NO bid at p is a YES offer at 1 - p."""

    def side(name: str) -> tuple[Level, ...]:
        return _levels([{"price": p, "size": s} for p, s in book.get(name) or []])

    offers = tuple((MICRO - price, size) for price, size in side("no_dollars"))
    return Snapshot("kalshi", ticker, ticker, side("yes_dollars"), offers, None)
