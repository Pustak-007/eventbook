"""Point-in-time reads of the store: what was known at time T, and nothing later.

``Dataset(store).as_of(t)`` gives a DuckDB connection whose views stop at T. The cut is on the time
*we received* a row, never on a time the venue wrote into it. A market listing fetched on Friday
that mentions an outcome decided on Wednesday does not exist on Thursday, because nobody reading
this feed could have known it. Files that start after T are not opened at all.

Views: one per table in :data:`eventbook.store.SCHEMAS`, plus ``markets_latest``, the last listing
of each market received by T.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb

from .refbook import ReferenceBook
from .store import SCHEMAS, SegmentManifest, read_manifests

CAPTURE_ORDER = "segment::VARCHAR, record, item"


class BookUnavailable(Exception):
    """The stored data cannot say what the book was. The message says why."""


@dataclass(frozen=True, slots=True)
class BookAt:
    """A rebuilt book.

    ``unproven_joins`` counts the places since the snapshot where sequence numbers cannot show a
    loss: after the first snapshot of a subscription, which has no number, and, if the caller
    allowed it, where the venue restarted its numbering. If it is not zero, the best prices have
    been compared with the venue's, but only the hash check on the raw log (``eventbook quality``)
    proves the depth behind them.
    """

    book: ReferenceBook
    snapshot_ns: int
    last_change_ns: int | None
    changes: int
    unproven_joins: int


def to_ns(when: int | datetime) -> int:
    """Nanoseconds since the Unix epoch. A datetime has to carry its time zone."""
    if isinstance(when, datetime):
        if when.tzinfo is None:
            raise ValueError("a datetime without a time zone is ambiguous")
        whole = int(when.replace(microsecond=0).timestamp())
        return (whole * 1_000_000 + when.microsecond) * 1_000
    return int(when)


class Dataset:
    """The committed files of a store when this object was made.

    Rebuilding the store with a new version of the code removes the old files. A query on an older
    object then fails with an error from DuckDB; it never mixes versions. Make a new object.
    """

    def __init__(self, store: Path) -> None:
        self.store = store
        self.manifests = read_manifests(store)
        if not self.manifests:
            raise FileNotFoundError(f"no committed segments in {store}")

    def as_of(self, when: int | datetime) -> PointInTime:
        return PointInTime(self.store, list(self.manifests.values()), to_ns(when))

    def everything(self) -> PointInTime:
        """As of the last receipt. For quality work, not for anything that claims to predict."""
        return self.as_of(max(_last_ns(manifest) for manifest in self.manifests.values()))


def _first_ns(manifest: SegmentManifest) -> int:
    return min((output.first_received_ns for output in manifest.outputs), default=2**63 - 1)


def _last_ns(manifest: SegmentManifest) -> int:
    return max((output.last_received_ns for output in manifest.outputs), default=0)


class PointInTime:
    def __init__(self, store: Path, manifests: list[SegmentManifest], as_of_ns: int) -> None:
        self.as_of_ns = as_of_ns
        self._manifests = manifests
        self.connection = duckdb.connect()
        for kind, schema in SCHEMAS.items():
            files = [
                str(store / output.path)
                for manifest in manifests
                for output in manifest.outputs
                if output.path.startswith(f"{kind}/") and output.first_received_ns <= as_of_ns
            ]
            if files:
                listed = ", ".join("'" + name.replace("'", "''") + "'" for name in files)
                source = f"read_parquet([{listed}], hive_partitioning = true)"
            else:
                self.connection.register(f"_no_{kind}", schema.empty_table())
                source = f"(SELECT *, ''::VARCHAR AS venue, NULL::DATE AS date FROM _no_{kind})"
            self.connection.execute(
                f"CREATE VIEW {kind} AS SELECT * FROM {source} WHERE received_ns <= {as_of_ns}"
            )
        self.connection.execute(
            "CREATE VIEW markets_latest AS SELECT * FROM markets QUALIFY row_number() OVER ("
            "PARTITION BY venue, market ORDER BY segment::VARCHAR DESC, record DESC, item DESC) = 1"
        )

    def sql(self, query: str, parameters: list[Any] | None = None) -> duckdb.DuckDBPyConnection:
        return self.connection.execute(query, parameters or [])

    def book(self, asset: str, *, across_restarts: bool = False) -> BookAt:
        """The Polymarket book of one asset at T, or :class:`BookUnavailable`.

        Starts from the last snapshot and refuses to cross a restart of the recorder, a lost
        connection, a missing segment or a hole in the sequence numbers. It also refuses a time at
        which nothing was being recorded: the last known book would only look like the book at T.

        Where the venue restarted its numbering, a loss cannot be seen in the store, and the venue
        advises to start again from a snapshot. Such a book is refused too, unless the caller asks
        for it with ``across_restarts``, for instance after ``eventbook quality`` confirmed it.
        """
        row = self.sql(
            "SELECT run_id::VARCHAR, segment::VARCHAR, record, item, received_ns, bids, asks, "
            "epoch::VARCHAR, seq FROM snapshots WHERE asset = ? AND venue = 'polymarket' "
            "ORDER BY segment::VARCHAR DESC, record DESC, item DESC LIMIT 1",
            [asset],
        ).fetchone()
        if row is None:
            raise BookUnavailable("no snapshot yet")
        run_id, segment, record, item, snapshot_ns, bids, asks, epoch, seq = row
        self._check_continuity(run_id, segment)
        after = "(segment::VARCHAR, record, item) > (?, ?, ?)"
        lost = self.sql(
            f"SELECT reason FROM connections WHERE event = 'disconnect' AND {after} AND "
            "connection IN (SELECT connection FROM connections WHERE event = 'connect' AND "
            "run_id = ? AND list_contains(assets, ?)) LIMIT 1",
            [segment, record, item, run_id, asset],
        ).fetchone()
        if lost is not None:
            raise BookUnavailable(f"connection lost since the last snapshot: {lost[0]}")
        book = ReferenceBook()
        book.replace(
            [(level["price"], level["size"]) for level in bids],
            [(level["price"], level["size"]) for level in asks],
        )
        changes = self.sql(
            "SELECT side::VARCHAR, price, size, epoch::VARCHAR, seq, received_ns, best_bid, "
            f"best_ask, has_best AND closes_message FROM changes WHERE asset = ? AND {after} "
            f"ORDER BY {CAPTURE_ORDER}",
            [asset, segment, record, item],
        ).fetchall()
        unproven = 0
        for side, price, size, its_epoch, its_seq, _, bid, ask, has_best in changes:
            if its_epoch is not None and its_epoch == epoch:
                if its_seq <= seq:
                    continue  # a repeated or late message
                if its_seq != seq + 1:
                    raise BookUnavailable(f"sequence gap: {seq} to {its_seq}")
            else:
                if epoch is not None and not across_restarts:
                    raise BookUnavailable("the venue restarted its numbering since the snapshot")
                unproven += 1
            epoch, seq = its_epoch, its_seq
            book.set_level(side, price, size)
            if has_best and (book.best_bid(), book.best_ask()) != (bid, ask):
                raise BookUnavailable("best prices differ from the venue's")
        return BookAt(
            book, snapshot_ns, changes[-1][5] if changes else None, len(changes), unproven
        )

    def _check_continuity(self, run_id: str, segment: str) -> None:
        visible = [m for m in self._manifests if _first_ns(m) <= self.as_of_ns]
        later = [manifest for manifest in visible if manifest.segment >= segment]
        if any(manifest.run_id != run_id for manifest in later):
            raise BookUnavailable("the recorder was restarted since the last snapshot")
        first = later[0].index
        if [manifest.index for manifest in later] != list(range(first, first + len(later))):
            raise BookUnavailable("a segment is missing since the last snapshot")
        newest = visible[-1]
        if self.as_of_ns > _last_ns(newest) and not any(
            m.run_id == run_id and m.index == newest.index + 1 for m in self._manifests
        ):
            raise BookUnavailable(f"nothing was recorded between {_last_ns(newest)} and this time")
