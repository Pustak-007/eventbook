"""A small model of the venue: keeps true books and emits the frames it would send.

It builds its hashes with its own code, not with eventbook's, so a shared mistake cannot hide.
"""

import hashlib
import json
import random

from eventbook.rawlog import Kind, Record, SealedSegment, SegmentWriter, Source

YES, NO, MARKET = "11", "22", "0xabc"
LISTING = {
    "conditionId": MARKET,
    "clobTokenIds": json.dumps([YES, NO]),
    "orderMinSize": 5,
    "orderPriceMinTickSize": 0.01,
    "negRisk": False,
    "version": "v1",
}


def cents(n):
    return ("%.2f" % (n / 100)).rstrip("0")


class VenueModel:
    def __init__(self, seed=0):
        self.random = random.Random(seed)
        self.bids = {40: 10, 39: 7}  # of the YES token, price in cents -> size
        self.asks = {45: 12, 46: 3}
        self.epoch, self.seq, self.ms = "e1", 100, 1_000_000
        self.last_trade = ""

    def sides(self, asset):
        if asset == YES:
            return self.bids, self.asks
        return {100 - p: s for p, s in self.asks.items()}, {
            100 - p: s for p, s in self.bids.items()
        }

    def levels(self, asset):
        bids, asks = self.sides(asset)
        return (
            [{"price": cents(p), "size": str(bids[p])} for p in sorted(bids)],
            [{"price": cents(p), "size": str(asks[p])} for p in sorted(asks, reverse=True)],
        )

    def hash(self, asset):
        bids, asks = self.levels(asset)
        text = (
            f'{{"market":"{MARKET}","asset_id":"{asset}","timestamp":"{self.ms}","hash":"",'
            f'"bids":{json.dumps(bids, separators=(",", ":"))},'
            f'"asks":{json.dumps(asks, separators=(",", ":"))},'
            f'"min_order_size":"5","tick_size":"0.01","neg_risk":false,'
            f'"last_trade_price":"{self.last_trade}"}}'
        )
        return hashlib.sha1(text.encode()).hexdigest()

    def book(self, asset, *, numbered):
        bids, asks = self.levels(asset)
        message = {
            "event_type": "book",
            "market": MARKET,
            "asset_id": asset,
            "timestamp": str(self.ms),
            "hash": self.hash(asset),
            "bids": bids,
            "asks": asks,
        }
        if numbered:
            return message | {"epoch": self.epoch, "seq": self.seq}
        return message | {"tick_size": "0.01", "last_trade_price": self.last_trade}

    def first_frame(self):
        return [self.book(YES, numbered=False), self.book(NO, numbered=False)]

    def random_edit(self):
        """A change of the YES book that never crosses it."""
        if self.random.random() < 0.5:
            side, price = "BUY", self.random.randrange(1, min(self.asks, default=100))
        else:
            side, price = "SELL", self.random.randrange(max(self.bids, default=0) + 1, 100)
        levels = self.bids if side == "BUY" else self.asks
        remove = price in levels and self.random.random() < 0.6
        return side, price, 0 if remove else self.random.randrange(1, 99)

    def change(self, count=1, forced=()):
        """One message with the forced changes, or else ``count`` random ones."""
        self.ms += self.random.randrange(0, 5)
        edits = []
        for k in range(len(forced) or count):
            side, price, size = forced[k] if forced else self.random_edit()
            levels = self.bids if side == "BUY" else self.asks
            levels.pop(price, None)
            if size:
                levels[price] = size
            self.seq += 1
            edits.append((side, price, size, self.seq))
        items = []
        for side, price, size, seq in edits:
            for asset in (YES, NO):
                bids, asks = self.sides(asset)
                flip = {"BUY": "SELL", "SELL": "BUY"}
                items.append(
                    {
                        "asset_id": asset,
                        "side": side if asset == YES else flip[side],
                        "price": cents(price if asset == YES else 100 - price),
                        "size": str(size),
                        "best_bid": cents(max(bids)) if bids else "0",
                        "best_ask": cents(min(asks)) if asks else "1",
                        "hash": self.hash(asset),
                        "epoch": self.epoch,
                        "seq": seq,
                    }
                )
        return {
            "event_type": "price_change",
            "market": MARKET,
            "timestamp": str(self.ms),
            "price_changes": items,
        }

    def restart(self):
        """What the live venue did on 2026-12-17: new epoch, numbers from 1, books kept."""
        self.epoch, self.seq = self.epoch + "'", 0


class Tape:
    """Records for the checker, numbered and time-stamped like a real capture."""

    def __init__(self):
        self.records = []
        self.waited_ns = 0
        self.rest("https://x/events", [{"markets": [LISTING]}])
        self.note(Kind.CONNECT, connection=0, assets_ids=[YES, NO])

    def add(self, kind, source, payload):
        n = len(self.records)
        at = n * 10**6 + self.waited_ns
        self.records.append(Record(10**15 + at, at, kind, source, n, payload))

    def wait(self, seconds):
        """Time passes before the next record. Otherwise they are a millisecond apart."""
        self.waited_ns += round(seconds * 10**9)

    def frame(self, message):
        self.add(Kind.FRAME, Source.POLYMARKET_WS, json.dumps(message).encode())

    def note(self, kind, **payload):
        self.add(kind, Source.RECORDER, json.dumps(payload).encode())

    def rest(self, url, body, source=Source.POLYMARKET_REST, status=200):
        head = json.dumps({"url": url, "status": status, "sent_wall_ns": 0}).encode()
        self.add(Kind.REST, source, head + b"\n" + json.dumps(body).encode())


def segment_entry(run_id="r", index=0):
    return SealedSegment("s", run_id, index, 0, 0, 0, "", 10**15, 10**15 + 10**9, False, 0)


def write_capture(directory, tapes, run_id=1, start_ns=10**15):
    """Sealed segments on disk, one per tape, one second apart. Returns the last receipt time."""
    writer = SegmentWriter(directory, run_id)
    last_ns = start_ns
    for k, tape in enumerate(tapes):
        if k:
            writer.rotate()
        for record in tape.records:
            last_ns = start_ns + k * 10**9 + record.mono_ns
            writer.append(
                record.kind, record.source, record.payload, wall_ns=last_ns, mono_ns=last_ns
            )
    writer.close()
    return last_ns
