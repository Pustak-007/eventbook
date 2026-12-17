"""Replay a capture through the reference book and count everything that is not as it should be.

The rules:

* A book exists from a snapshot on. A lost connection, a new recorder run, a hole in the sequence
  numbers or a failed check makes it *invalid* until the next snapshot. Invalid books are not
  updated and not checked, and the updates they miss are counted.
* Every message that touches an asset is then checked three ways: our best prices against the
  venue's, our whole book against the venue's hash, and the book against itself (not crossed, and
  the mirror image of the other outcome).
* The venue announces trades just before the message that takes them off the book, with the same
  time stamp. The level they hit must shrink by the traded size; differences are listed.
* The venue can restart its numbering (a new ``epoch``) without sending new snapshots. Numbers
  cannot show whether anything was lost in between, so the book only survives if the hash of the
  same message confirms it.

Counts are exact. The first few cases of every anomaly are kept with their place in the raw log.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from . import rawlog
from .fastbook import LadderBook
from .normalize import (
    ASK,
    BID,
    MICRO,
    Connected,
    Disconnected,
    Event,
    LevelChange,
    MarketInfo,
    Quarantined,
    RecorderNote,
    Snapshot,
    TickSize,
    Trade,
    normalize,
    to_micro,
)
from .rawlog import Kind, Record, SealedSegment
from .refbook import ReferenceBook
from .venuehash import HashParameters, to_text

EXAMPLES = 20
QUIET_S = 5.0


@dataclass(slots=True)
class Asset:
    book: LadderBook | ReferenceBook
    valid: bool = False
    why_invalid: str = "no snapshot yet"
    epoch: str | None = None
    seq: int | None = None
    last_trade: str = ""
    last_ms: int = 0
    down_since_ns: int | None = None
    switched: bool = False  # the epoch changed and no hash has confirmed the book since
    needs_hash: bool = False
    trades: list[Trade] = field(default_factory=list)  # announced, book change not seen yet
    # While a message that trades announced is applied: (side, price) -> [size before it, total
    # traded, how many of the trades equal an earlier one]
    hit: dict[tuple[str, int], list[int]] = field(default_factory=dict)


class Checker:
    """Feed it records in capture order, then read :meth:`report`.

    ``engine`` picks the book: ``"fast"`` (C++) or ``"reference"``. Both must give the same report.
    """

    def __init__(self, engine: str = "fast") -> None:
        if engine not in ("fast", "reference"):
            raise ValueError(f"unknown engine {engine!r}")
        self.engine = engine
        self.counts: Counter[str] = Counter()
        self.schemas: Counter[str] = Counter()
        self.quarantined: Counter[str] = Counter()
        self.examples: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self.assets: dict[str, Asset] = defaultdict(self._new_asset)
        self.parameters: dict[str, HashParameters] = {}
        self.other: dict[str, str] = {}  # YES token -> NO token and back
        self.kalshi_listed: dict[str, tuple[int, int]] = {}
        self.connections: dict[int, tuple[str, ...]] = {}
        self.subscribed: set[str] = set()
        self.had_snapshot: set[str] = set()
        self.blank_hash: set[str] = set()
        self.lag_ms: Counter[int] = Counter()
        self.down_ms: list[float] = []
        self.trade_difference: Counter[int] = Counter()  # millionths of a share
        self.epochs: dict[str, dict[str, Any]] = {}
        self.runs: list[dict[str, Any]] = []
        self._trades: set[tuple[object, ...]] = set()
        self._last_frame_ns: int | None = None
        self._place: dict[str, Any] = {}
        self._now_ns = 0
        self._message_started: dict[str, bool] = {}

    def _new_asset(self) -> Asset:
        if self.engine == "reference":
            return Asset(ReferenceBook())
        return Asset(LadderBook(on_regrid=self._regridded))

    def _regridded(self, price: int, tick: int) -> None:
        """A price finer than any seen before. The book stays exact; somebody should know."""
        self._anomaly("price_off_grid", price=price, new_tick=tick)

    # -- input --------------------------------------------------------------------------------

    def segment(self, entry: SealedSegment, records: list[Record]) -> None:
        run = self.runs[-1] if self.runs else None
        if run is None or run["run_id"] != entry.run_id:
            for asset in self.assets.values():
                self._invalidate(
                    asset, "new recorder run", since=run["last_wall_ns"] if run else None
                )
            self.connections.clear()
            self._last_frame_ns = None
            run = {"run_id": entry.run_id, "first_wall_ns": entry.first_wall_ns, "segments": 0}
            self.runs.append(run)
            expected = 0
        else:
            expected = run["last_index"] + 1
        if entry.index != expected:
            self._anomaly("missing_segments", expected=expected, found=entry.index)
            for asset in self.assets.values():
                self._invalidate(asset, "missing segment", since=run.get("last_wall_ns"))
        self.counts["segments"] += 1
        self.counts["segments_recovered"] += entry.recovered
        self.counts["torn_bytes"] += entry.torn_bytes
        self.counts["raw_bytes"] += entry.raw_bytes
        self.counts["stored_bytes"] += entry.stored_bytes
        for record in records:
            self.record(record, entry.name)
        self._mirror_at_full_depth()
        run["segments"] += 1
        run["last_index"] = entry.index
        run["last_wall_ns"] = entry.last_wall_ns or run.get("last_wall_ns")

    def record(self, record: Record, segment: str = "") -> None:
        self._place = {"segment": segment, "record": record.number}
        self._now_ns = record.wall_ns
        self.counts[f"records_{Kind(record.kind).name.lower()}"] += 1
        if record.kind == Kind.FRAME:
            if self._last_frame_ns is not None:
                quiet = (record.mono_ns - self._last_frame_ns) / 1e9
                if quiet > QUIET_S:
                    self._anomaly("feed_quiet", seconds=round(quiet, 3))
            self._last_frame_ns = record.mono_ns
        result = normalize(record)
        self.schemas.update(result.schemas)
        for name in result.schemas:
            if name.startswith("new: "):
                self._anomaly("unknown_schema", schema=name)
        self._message_started.clear()
        for event in result.events:
            self._event(event)

    def _event(self, event: Event) -> None:
        match event:
            case LevelChange():
                self._change(event)
            case Snapshot(venue="kalshi"):
                self._kalshi(event)
            case Snapshot():
                self._snapshot(event)
            case Trade():
                self._trade(event)
            case MarketInfo():
                self._listing(event)
            case TickSize():
                self.counts["tick_size_changes"] += 1
                old = self.parameters.get(event.asset)
                if old is not None:
                    self.parameters[event.asset] = HashParameters(
                        old.min_order_size, to_text(event.new), old.neg_risk, old.version
                    )
            case Connected():
                self.connections[event.connection] = event.assets
                self.subscribed.update(event.assets)
                self.counts["connects"] += 1
            case Disconnected():
                planned = event.reason == "shutdown"
                self.counts["disconnects_planned" if planned else "disconnects_unplanned"] += 1
                for name in self.connections.get(event.connection, ()):
                    self._invalidate(self.assets[name], "disconnected", since=self._now_ns)
            case RecorderNote():
                self.counts["recorder_notes"] += 1
                self._keep("recorder_note", body=event.body[:300])
            case Quarantined():
                self.quarantined[event.reason] += 1
                self._anomaly("quarantined", reason=event.reason)

    # -- books --------------------------------------------------------------------------------

    def _snapshot(self, event: Snapshot) -> None:
        asset = self.assets[event.asset]
        self.had_snapshot.add(event.asset)
        self.counts["snapshots"] += 1
        self._clock(asset, event.venue_ms)
        if event.tick_size is not None and event.asset in self.parameters:
            old = self.parameters[event.asset]
            if old.tick_size != event.tick_size:
                self.counts["tick_size_differs_from_listing"] += 1
                self.parameters[event.asset] = HashParameters(
                    old.min_order_size, event.tick_size, old.neg_risk, old.version
                )
        if event.last_trade is not None:
            asset.last_trade = event.last_trade
        if asset.valid and event.epoch is not None and event.epoch == asset.epoch:
            assert event.seq is not None and asset.seq is not None
            if event.seq < asset.seq:
                self._anomaly("stale_snapshot", asset=event.asset, seq=event.seq, ours=asset.seq)
                return
            if event.seq > asset.seq:
                self._anomaly("sequence_gap", asset=event.asset, seq=event.seq, ours=asset.seq)
            elif asset.book.equals(event.bids, event.asks):
                self.counts["snapshot_equals_rebuilt_book"] += 1
            else:
                self._anomaly("snapshot_differs_from_rebuilt_book", asset=event.asset)
        if asset.down_since_ns is not None:
            self.down_ms.append((self._now_ns - asset.down_since_ns) / 1e6)
        asset.book.replace(event.bids, event.asks)
        asset.valid, asset.why_invalid, asset.down_since_ns = True, "", None
        asset.epoch, asset.seq = event.epoch, event.seq
        asset.needs_hash = asset.switched = False
        if asset.book.is_crossed():
            self._anomaly("crossed", asset=event.asset)
        if event.venue_hash is not None:
            # Counted apart: this compares the venue with itself, not with a book rebuilt by us.
            self.counts["hash_checked_on_snapshots"] += 1
        self._check_hash(asset, event.market, event.asset, event.venue_ms or 0, event.venue_hash)

    def _change(self, event: LevelChange) -> None:
        asset = self.assets[event.asset]
        self.counts["changes"] += 1
        self._clock(asset, event.venue_ms)
        if not asset.valid:
            self.counts[f"changes_skipped ({asset.why_invalid})"] += 1
            return
        if not self._in_sequence(asset, event):
            return
        if asset.trades:
            self._trades_reach_book(asset, event.venue_ms)
        existed = asset.book.set_level(event.side, event.price, event.size)
        if event.size == 0 and not existed:
            self._anomaly("removed_unknown_level", asset=event.asset, price=event.price)
        ours = (asset.book.best_bid(), asset.book.best_ask())
        theirs = (event.best_bid, event.best_ask)
        if not event.closes_message:
            # Not a check: shows what goes wrong if these values are read as "after this change".
            self.counts["mid_message_changes"] += 1
            self.counts["mid_message_best_differs"] += event.has_best and ours != theirs
            return
        self.counts["book_states"] += 1
        if asset.hit:
            self._check_trades(asset, event.asset)
        if event.has_best:
            self.counts["best_checked"] += 1
            if ours != theirs:
                self._anomaly("best_mismatch", asset=event.asset, ours=ours, venue=theirs)
                self._invalidate(asset, "best price mismatch")
                return
            self.counts["best_matches"] += 1
        if asset.book.is_crossed():
            self._anomaly("crossed", asset=event.asset, best=ours)
        self._check_hash(asset, event.market, event.asset, event.venue_ms, event.venue_hash)
        self._mirror_best(event.asset)

    def _in_sequence(self, asset: Asset, event: LevelChange) -> bool:
        """Advance the sequence position. False if the change must not be applied."""
        if event.epoch is None or event.seq is None:
            self.counts["changes_without_sequence"] += 1
            return True
        if asset.epoch is None:
            # The first snapshot has no number, so the join is confirmed by the hash check instead.
            self.counts["joined_after_unnumbered_snapshot"] += 1
            asset.needs_hash = True
        elif event.epoch != asset.epoch:
            self.counts["epoch_switches"] += 1
            switch = self.epochs.setdefault(
                event.epoch,
                {"first_wall_ns": self._now_ns, "assets": 0, "survived": 0, "not_from_one": 0},
            )
            switch["last_wall_ns"] = self._now_ns
            switch["assets"] += 1
            switch["not_from_one"] += event.seq != 1
            asset.needs_hash = asset.switched = True
        else:
            assert asset.seq is not None
            if event.seq <= asset.seq:
                self._anomaly(
                    "duplicate_or_late_change", asset=event.asset, seq=event.seq, ours=asset.seq
                )
                return False
            if event.seq != asset.seq + 1:
                self._anomaly("sequence_gap", asset=event.asset, seq=event.seq, ours=asset.seq)
                self._invalidate(asset, "sequence gap")
                return False
            self.counts["sequence_steps_ok"] += 1
        asset.epoch, asset.seq = event.epoch, event.seq
        return True

    def _check_hash(
        self, asset: Asset, market: str, name: str, venue_ms: int, venue_hash: str | None
    ) -> None:
        parameters = self.parameters.get(name)
        if venue_hash is None and asset.book.is_empty():
            # The venue's message said both sides are empty, and ours are: nothing is left to check.
            self.counts["hash_absent_both_sides_empty"] += 1
            self.blank_hash.add(name)
            asset.needs_hash = asset.switched = False
            return
        if venue_hash is None or parameters is None:
            self.counts["hash_unchecked"] += 1
            if asset.needs_hash:
                self._invalidate(asset, "unconfirmed join")
            return
        self.counts["hash_checked"] += 1
        found = asset.book.find_last_trade(
            venue_hash, market, name, venue_ms, parameters, asset.last_trade
        )
        if found is None:
            self._anomaly("hash_mismatch", asset=name)
            self._invalidate(asset, "hash mismatch")
            return
        self.counts["hash_matches"] += 1
        if found != asset.last_trade:
            self.counts["hash_matches_after_last_trade_search"] += 1
            asset.last_trade = found
        if asset.needs_hash:
            asset.needs_hash = False
            self.counts["joins_confirmed_by_hash"] += 1
            if asset.switched and asset.epoch is not None:
                self.epochs[asset.epoch]["survived"] += 1
            asset.switched = False

    def _invalidate(self, asset: Asset, why: str, *, since: int | None = None) -> None:
        if asset.valid:
            asset.valid, asset.why_invalid = False, why
            asset.trades.clear()
            asset.hit.clear()
            asset.down_since_ns = since if since is not None else self._now_ns

    # -- cross-checks -------------------------------------------------------------------------

    def _mirror_best(self, name: str) -> None:
        """Both outcomes are touched by the same message, so check once the second one is done."""
        other = self.other.get(name)
        if other is None or not self._message_started.pop(other, False):
            self._message_started[name] = True
            return
        a, b = self.assets[name], self.assets[other]
        if not (a.valid and b.valid):
            return
        self.counts["mirror_best_checked"] += 1
        bid, ask = b.book.best_bid(), b.book.best_ask()
        mirrored = (None if ask is None else MICRO - ask, None if bid is None else MICRO - bid)
        if (a.book.best_bid(), a.book.best_ask()) != mirrored:
            self._anomaly("mirror_best_mismatch", asset=name)

    def _mirror_at_full_depth(self) -> None:
        for name, other in self.other.items():
            if name > other or name not in self.assets or other not in self.assets:
                continue
            a, b = self.assets[name], self.assets[other]
            if a.valid and b.valid:
                self.counts["mirror_depth_checked"] += 1
                flipped_asks = {MICRO - p: s for p, s in b.book.asks.items()}
                flipped_bids = {MICRO - p: s for p, s in b.book.bids.items()}
                if (a.book.bids, a.book.asks) != (flipped_asks, flipped_bids):
                    self._anomaly("mirror_depth_mismatch", asset=name)

    def _clock(self, asset: Asset, venue_ms: int | None) -> None:
        if venue_ms is None:
            return
        if asset.valid:  # a first snapshot is stamped with the book's last change, maybe hours ago
            self.lag_ms[round(self._now_ns / 1e6 - venue_ms)] += 1
            if venue_ms < asset.last_ms:
                self._anomaly("venue_time_went_back", by_ms=asset.last_ms - venue_ms)
        asset.last_ms = venue_ms

    def _trade(self, event: Trade) -> None:
        self.counts["trades"] += 1
        asset = self.assets[event.asset]
        asset.last_trade = event.price_text
        if asset.valid:
            asset.trades.append(event)
        key = (event.asset, event.side, event.price, event.size, event.venue_ms, event.transaction)
        if key in self._trades:
            # Two equal fills in the same millisecond look exactly like one message sent twice.
            self._anomaly("identical_trades", asset=event.asset, transaction=event.transaction)
        self._trades.add(key)

    def _trades_reach_book(self, asset: Asset, venue_ms: int) -> None:
        """Called before the first change of a message: remember what the levels held until now."""
        seen: set[tuple[str, int, int]] = set()
        for trade in asset.trades:
            if trade.venue_ms != venue_ms:
                self._anomaly("trade_without_book_change", asset=trade.asset, price=trade.price)
                continue
            side = ASK if trade.side == BID else BID  # a buyer takes offers
            before = asset.book.size_at(side, trade.price)
            hit = asset.hit.setdefault((side, trade.price), [before, 0, 0])
            hit[1] += trade.size
            fill = (side, trade.price, trade.size)
            hit[2] += fill in seen
            seen.add(fill)
        asset.trades.clear()

    def _check_trades(self, asset: Asset, name: str) -> None:
        for (side, price), (before, traded, equal) in asset.hit.items():
            self.counts["trade_levels_checked"] += 1
            removed = before - asset.book.size_at(side, price)
            if equal:
                # Would fail if the equal trades were one message sent twice.
                self.counts["equal_trade_levels_checked"] += 1
                self.counts["equal_trade_levels_exact"] += removed == traded
            if removed == traded:
                self.counts["trade_levels_exact"] += 1
            else:
                self.trade_difference[abs(removed - traded)] += 1
                self._anomaly(
                    "trade_level_differs", asset=name, side=side, price=price,
                    traded=traded, removed=removed, before=before,
                )  # fmt: skip
        asset.hit.clear()

    def _listing(self, event: MarketInfo) -> None:
        self.counts[f"{event.venue}_listings"] += 1
        if event.venue == "kalshi":
            market = json.loads(event.body)
            try:
                self.kalshi_listed[event.market] = (
                    to_micro(market["yes_bid_dollars"]),
                    to_micro(market["yes_ask_dollars"]),
                )
            except (KeyError, ValueError):
                self._anomaly("kalshi_listing_without_quotes", market=event.market)
            return
        if len(event.assets) == 2:
            self.other[event.assets[0]], self.other[event.assets[1]] = reversed(event.assets)
        parameters = HashParameters.from_listing(event.body)
        for name in event.assets:
            if parameters is not None and name not in self.parameters:
                self.parameters[name] = parameters

    def _kalshi(self, event: Snapshot) -> None:
        self.counts["kalshi_books"] += 1
        book = ReferenceBook()
        book.replace(event.bids, event.asks)
        if book.is_crossed():
            self._anomaly("kalshi_crossed", market=event.market)
        bid, ask = book.best_bid() or 0, book.best_ask() or MICRO
        listed = self.kalshi_listed.get(event.market)
        if listed is not None:
            # The listing was polled up to some seconds earlier, so a difference is not an error.
            self.counts["kalshi_book_vs_listing_checked"] += 1
            if listed != (bid, ask):
                self._anomaly(
                    "kalshi_book_vs_listing_differs",
                    market=event.market, book=(bid, ask), listing=listed,
                )  # fmt: skip

    # -- output -------------------------------------------------------------------------------

    def _anomaly(self, name: str, **detail: Any) -> None:
        self.counts[name] += 1
        self._keep(name, **detail)

    def _keep(self, name: str, **detail: Any) -> None:
        if len(self.examples[name]) < EXAMPLES:
            self.examples[name].append({**self._place, **detail})

    def report(self) -> dict[str, Any]:
        invalid_now = Counter(a.why_invalid for a in self.assets.values() if not a.valid)
        return {
            "counts": dict(sorted(self.counts.items())),
            "schemas": dict(self.schemas.most_common()),
            "quarantined": dict(self.quarantined.most_common()),
            "subscribed_assets": len(self.subscribed),
            "subscribed_without_snapshot": len(self.subscribed - self.had_snapshot),
            "assets_with_blank_hash": len(self.blank_hash),
            "epoch_switches": self.epochs,
            "runs": self.runs,
            "lag_ms": _quantiles(self.lag_ms),
            "trade_level_difference_micro": _quantiles(self.trade_difference),
            "book_down_ms": _quantiles(Counter(round(x) for x in self.down_ms)),
            "invalid_at_end": dict(invalid_now),
            "examples": dict(sorted(self.examples.items())),
        }


def _quantiles(counts: Counter[int]) -> dict[str, int]:
    """Exact nearest-rank quantiles."""
    total = sum(counts.values())
    if total == 0:
        return {"n": 0}
    out, seen = {"n": total, "min": min(counts), "max": max(counts)}, 0
    wanted = [("p50", 0.5), ("p90", 0.9), ("p99", 0.99), ("p999", 0.999)]
    for value in sorted(counts):
        seen += counts[value]
        while wanted and seen >= wanted[0][1] * total:
            out[wanted.pop(0)[0]] = value
    return out


def check_directory(directory: Path, engine: str = "fast") -> dict[str, Any]:
    """Quality report for every sealed segment. Segments still being written are left alone."""
    checker = Checker(engine)
    for entry, records in rawlog.iter_segments(directory):
        checker.segment(entry, records)
    return checker.report() | {
        "unlisted_segments": rawlog.unlisted_segments(directory),
        "files_set_aside": rawlog.set_aside(directory),
    }
