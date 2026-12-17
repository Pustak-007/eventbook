"""Raw log to Parquet, one sealed segment per job.

The tables are a pure function of the raw log, and the store keeps the proof. Each segment gets one
manifest file naming its input (by SHA-256), the code that read it, and every output with its hash
and row count. Running a job again gives the same bytes.

Layout::

    TYPE/venue=V/date=YYYY-MM-DD/SEGMENT.CODE.parquet     date is the UTC day of receipt
    _manifest/SEGMENT.json

The rename of the manifest is the commit point, and readers open only files that a manifest names.
Output names contain the code version, so rebuilding with new code never overwrites a file that the
old manifest still points to. A job killed anywhere therefore leaves either the old state or the new
one, plus files nobody reads, which the next run removes.

Left out of the tables: the venue's hash of every book. It is 20 random bytes per change and cannot
be compressed. The raw log has it, and that is where ``eventbook quality`` checks it.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
from collections import Counter, defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import zstandard

from . import normalize as normalize_module
from . import rawlog
from .normalize import (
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
)
from .rawlog import Record, SealedSegment, Source

_WORD = pa.dictionary(pa.int32(), pa.string())
_LEVELS = pa.list_(pa.struct([("price", pa.int32()), ("size", pa.int64())]))

# Where a row came from. Rows of one segment are in capture order; segment names sort by time.
_ORIGIN = [
    ("received_ns", pa.int64()),
    ("run_id", _WORD),
    ("segment", _WORD),
    ("record", pa.int32()),
    ("item", pa.int32()),
]


def _schema(*columns: tuple[str, pa.DataType]) -> pa.Schema:
    return pa.schema([*_ORIGIN, *columns])


# Prices and sizes are in millionths.
SCHEMAS: dict[str, pa.Schema] = {
    "changes": _schema(
        ("market", _WORD), ("asset", _WORD), ("side", _WORD),
        ("price", pa.int32()), ("size", pa.int64()),
        ("best_bid", pa.int32()), ("best_ask", pa.int32()), ("has_best", pa.bool_()),
        ("epoch", _WORD), ("seq", pa.int64()), ("venue_ms", pa.int64()),
        ("closes_message", pa.bool_()),
    ),
    "snapshots": _schema(
        ("market", _WORD), ("asset", _WORD), ("bids", _LEVELS), ("asks", _LEVELS),
        ("venue_ms", pa.int64()), ("epoch", _WORD), ("seq", pa.int64()),
        ("tick_size", _WORD), ("last_trade", _WORD),
    ),
    "trades": _schema(
        ("market", _WORD), ("asset", _WORD), ("side", _WORD),
        ("price", pa.int32()), ("size", pa.int64()),
        ("venue_ms", pa.int64()), ("transaction", pa.string()), ("price_text", _WORD),
    ),
    "tick_sizes": _schema(
        ("market", _WORD), ("asset", _WORD),
        ("old", pa.int32()), ("new", pa.int32()), ("venue_ms", pa.int64()),
    ),
    "markets": _schema(
        ("market", _WORD), ("assets", pa.list_(pa.string())), ("body", pa.string())
    ),
    "connections": _schema(
        ("event", _WORD), ("connection", pa.int32()),
        ("assets", pa.list_(pa.string())), ("reason", pa.string()),
    ),
    "notes": _schema(("body", pa.string())),
    "quarantine": _schema(("reason", pa.string())),
}  # fmt: skip

_VENUES: dict[int, str] = {
    Source.RECORDER: "recorder",
    Source.POLYMARKET_WS: "polymarket",
    Source.POLYMARKET_REST: "polymarket",
    Source.KALSHI_REST: "kalshi",
}


class DamagedManifest(Exception):
    """A manifest of the store does not match its own checksum."""


@dataclass(frozen=True, slots=True)
class Output:
    path: str  # relative to the store
    sha256: str
    bytes: int
    rows: int
    first_received_ns: int
    last_received_ns: int


@dataclass(frozen=True, slots=True)
class SegmentManifest:
    segment: str
    run_id: str
    index: int
    input_sha256: str
    code: str
    records: int
    events: int
    outputs: list[Output]
    schemas: dict[str, int]

    def encode(self) -> bytes:
        """JSON, then a line with the SHA-256 of the JSON."""
        body = (json.dumps(asdict(self), indent=1, sort_keys=True) + "\n").encode()
        return body + hashlib.sha256(body).hexdigest().encode() + b"\n"

    @classmethod
    def decode(cls, data: bytes) -> SegmentManifest:
        body, checksum = data[:-65], data[-65:]
        if checksum != hashlib.sha256(body).hexdigest().encode() + b"\n":
            raise DamagedManifest("checksum")
        value = json.loads(body)
        value["outputs"] = [Output(**output) for output in value["outputs"]]
        return cls(**value)


@dataclass(slots=True)
class BuildReport:
    built: list[str] = field(default_factory=list)
    unchanged: list[str] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)
    removed: list[str] = field(default_factory=list)


def code_version() -> str:
    """Changes when anything that shapes the output bytes changes."""
    digest = hashlib.sha256(pa.__version__.encode())
    for source in (rawlog.__file__, normalize_module.__file__, __file__):
        assert source is not None
        digest.update(hashlib.sha256(Path(source).read_bytes()).digest())
    return digest.hexdigest()[:12]


# -- events to rows -------------------------------------------------------------------------------


def _row(event: Event) -> tuple[str, dict[str, Any]]:
    """Table and values of one event. Every event has exactly one row somewhere."""

    def levels(side: tuple[tuple[int, int], ...]) -> list[dict[str, int]]:
        return [{"price": price, "size": size} for price, size in side]

    match event:
        case LevelChange():
            names = SCHEMAS["changes"].names[len(_ORIGIN) :]
            return "changes", {name: getattr(event, name) for name in names}
        case Snapshot():
            names = SCHEMAS["snapshots"].names[len(_ORIGIN) :]
            row = {name: getattr(event, name) for name in names}
            return "snapshots", row | {"bids": levels(event.bids), "asks": levels(event.asks)}
        case Trade():
            return "trades", asdict(event)
        case TickSize():
            return "tick_sizes", asdict(event)
        case MarketInfo():
            values = {"market": event.market, "assets": list(event.assets), "body": event.body}
            return "markets", values
        case Connected():
            return "connections", {
                "event": "connect", "connection": event.connection,
                "assets": list(event.assets), "reason": None,
            }  # fmt: skip
        case Disconnected():
            return "connections", {
                "event": "disconnect", "connection": event.connection,
                "assets": None, "reason": event.reason,
            }  # fmt: skip
        case RecorderNote():
            return "notes", {"body": event.body}
        case Quarantined():
            return "quarantine", {"reason": event.reason}


Partition = tuple[str, str, str]  # type, venue, date


def tables(
    entry: SealedSegment, records: list[Record]
) -> tuple[dict[Partition, pa.Table], Counter[str]]:
    """Every event of a segment, by partition. Pure."""
    columns: dict[Partition, dict[str, list[Any]]] = {}
    schemas: Counter[str] = Counter()
    for record in records:
        result = normalize(record)
        schemas.update(result.schemas)
        venue = _VENUES.get(record.source, "unknown")
        date = datetime.fromtimestamp(record.wall_ns // 10**9, UTC).date().isoformat()
        for item, event in enumerate(result.events):
            kind, values = _row(event)
            key = (kind, venue, date)
            if key not in columns:
                columns[key] = {name: [] for name in SCHEMAS[kind].names}
            column = columns[key]
            origin = (record.wall_ns, entry.run_id, entry.name, record.number, item)
            for (name, _), value in zip(_ORIGIN, origin, strict=True):
                column[name].append(value)
            for name, value in values.items():
                column[name].append(value)
    built = {}
    for key in sorted(columns):
        built[key] = pa.Table.from_pydict(columns.pop(key), schema=SCHEMAS[key[0]])
    return built, schemas


# -- files ----------------------------------------------------------------------------------------


def _sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        rawlog.flush(descriptor)
    finally:
        os.close(descriptor)


def _make_directory(path: Path) -> None:
    """``mkdir -p`` whose new names survive a power cut too."""
    missing = [p for p in (path, *path.parents) if not p.exists()]
    path.mkdir(parents=True, exist_ok=True)
    for made in missing:
        _sync_directory(made.parent)


def _publish(temporary: Path, final: Path) -> None:
    """Make a finished file visible under its name, complete or not at all."""
    with open(temporary, "rb") as handle:
        rawlog.flush(handle.fileno())
    os.replace(temporary, final)
    _sync_directory(final.parent)


def _sha256(path: Path) -> str:
    with open(path, "rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


@contextmanager
def _locked(store: Path) -> Iterator[None]:
    """One builder at a time. The lock dies with the process, so a kill cannot leave it held."""
    store.mkdir(parents=True, exist_ok=True)
    with open(store / "LOCK", "w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError(f"another build is running in {store}") from None
        yield


def _manifest_path(store: Path, segment: str) -> Path:
    return store / "_manifest" / f"{segment.removesuffix('.seg.zst')}.json"


def _read_manifests(store: Path) -> tuple[dict[str, SegmentManifest], list[str]]:
    """Committed segments by name in capture order, and the names of unreadable manifests."""
    good, damaged = {}, []
    for path in sorted((store / "_manifest").glob("*.json")):
        try:
            manifest = SegmentManifest.decode(path.read_bytes())
        except DamagedManifest:
            damaged.append(path.name)
        else:
            good[manifest.segment] = manifest
    return good, damaged


def read_manifests(store: Path) -> dict[str, SegmentManifest]:
    """Committed segments by name, in capture order. Raises rather than return a partial list."""
    good, damaged = _read_manifests(store)
    if damaged:
        raise DamagedManifest(", ".join(damaged))
    return good


def _intact(store: Path, manifest: SegmentManifest) -> list[str]:
    """Problems with the output files of one segment."""
    problems = []
    for output in manifest.outputs:
        path = store / output.path
        if not path.exists():
            problems.append(f"missing output: {output.path}")
        elif path.stat().st_size != output.bytes or _sha256(path) != output.sha256:
            problems.append(f"damaged output: {output.path}")
    return problems


def build_segment(raw: Path, store: Path, entry: SealedSegment, code: str) -> SegmentManifest:
    """Build and commit the tables of one segment."""
    records = rawlog.scan(rawlog.load_segment(raw / entry.name, entry))[0]
    if len(records) != entry.records:
        raise rawlog.CorruptSegment(f"{entry.name}: {len(records)} records, not {entry.records}")
    built, schemas = tables(entry, records)
    outputs = []
    for (kind, venue, date), table in built.items():
        stem = entry.name.removesuffix(".seg.zst")
        relative = f"{kind}/venue={venue}/date={date}/{stem}.{code}.parquet"
        final = store / relative
        _make_directory(final.parent)
        temporary = final.with_name(final.name + ".tmp")
        pq.write_table(table, temporary, compression="zstd", compression_level=6)
        received = table["received_ns"].to_pylist()
        outputs.append(
            Output(
                relative,
                _sha256(temporary),
                temporary.stat().st_size,
                table.num_rows,
                min(received),
                max(received),
            )
        )
        _publish(temporary, final)
    manifest = SegmentManifest(
        entry.name,
        entry.run_id,
        entry.index,
        entry.raw_sha256,
        code,
        len(records),
        sum(table.num_rows for table in built.values()),
        outputs,
        dict(sorted(schemas.items())),
    )
    path = _manifest_path(store, entry.name)
    _make_directory(path.parent)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_bytes(manifest.encode())
    _publish(temporary, path)
    return manifest


def _unreferenced(store: Path, manifests: dict[str, SegmentManifest]) -> list[Path]:
    """Files no reader would open: leftovers of killed jobs and outputs of replaced code."""
    named = {output.path for manifest in manifests.values() for output in manifest.outputs}
    return sorted(
        path
        for pattern in ("*/venue=*/date=*/*", "_manifest/*.tmp")
        for path in store.glob(pattern)
        if str(path.relative_to(store)) not in named
    )


def build(raw: Path, store: Path) -> BuildReport:
    """Bring the store up to date with every sealed segment. Safe to kill and to repeat.

    A segment that cannot be read is reported in ``failed`` and does not stop the others; what was
    committed for it earlier stays.
    """
    report, code = BuildReport(), code_version()
    with _locked(store):
        done, _ = _read_manifests(store)  # a damaged one is the same as none: build again
        for name, entry in sorted(rawlog.read_manifest(raw).items()):
            have = done.get(name)
            if (
                have is not None
                and (have.input_sha256, have.code) == (entry.raw_sha256, code)
                and not _intact(store, have)
            ):
                report.unchanged.append(name)
                continue
            try:
                done[name] = build_segment(raw, store, entry, code)
            except (
                rawlog.CorruptSegment,
                FileNotFoundError,
                zstandard.ZstdError,
                pa.ArrowException,  # a value that does not fit its column
                OverflowError,
            ) as error:
                report.failed[name] = f"{type(error).__name__}: {error}"
                continue
            report.built.append(name)
        for path in _unreferenced(store, done):
            path.unlink()
            report.removed.append(str(path.relative_to(store)))
    return report


def verify(raw: Path, store: Path) -> list[str]:
    """Everything that keeps the store from being a complete, exact image of the raw log."""
    listed, code = rawlog.read_manifest(raw), code_version()
    done, damaged = _read_manifests(store)
    problems = [f"damaged store manifest: {name}" for name in damaged]
    problems += [
        f"sealed segment not in the raw manifest: {name}" for name in rawlog.unlisted_segments(raw)
    ]
    problems += [
        f"segment with an unreadable header: {name}"
        for name in rawlog.set_aside(raw)
        if name.endswith(".corrupt")
    ]
    runs: dict[str, dict[int, list[str]]] = defaultdict(lambda: defaultdict(list))
    for name, entry in listed.items():
        runs[entry.run_id][entry.index].append(name)
    for run_id, indexes in runs.items():
        problems += [
            f"run {run_id} has no segment {index}"
            for index in range(max(indexes))
            if index not in indexes
        ]
        problems += [
            f"run {run_id} has segment {index} twice: {', '.join(sorted(names))}"
            for index, names in indexes.items()
            if len(names) > 1
        ]
    for name, entry in sorted(listed.items()):
        manifest = done.get(name)
        if manifest is None:
            problems.append(f"not built: {name}")
            continue
        if manifest.input_sha256 != entry.raw_sha256:
            problems.append(f"built from other input: {name}")
        if manifest.code != code:
            problems.append(f"built by other code: {name}")
        if manifest.events != sum(output.rows for output in manifest.outputs):
            problems.append(f"row counts do not add up: {name}")
        problems += _intact(store, manifest)
    problems += [f"source segment is gone: {name}" for name in sorted(set(done) - set(listed))]
    problems += [f"unreferenced file: {p.relative_to(store)}" for p in _unreferenced(store, done)]
    return problems
