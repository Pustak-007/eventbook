"""Append-only raw frame log.

The raw log is the only source of truth: every later table is a pure function of it. It stores the
exact bytes a venue sent, before any parsing, so a parser bug never costs data.

On-disk format (all integers little-endian)
-------------------------------------------
Segment header, 32 bytes::

    8s  magic       b"EVBKRAW1"
    q   created_ns  wall clock, ns since the Unix epoch, UTC
    Q   run_id      random id of the recorder process that wrote the segment
    I   index       0-based segment number within the run
    I   crc         CRC-32 of the previous 28 bytes

Record, 32-byte header followed by the payload::

    I   length      payload bytes
    I   crc         CRC-32 of the header after this field, then the payload
    q   wall_ns     wall clock at receipt, ns since the Unix epoch, UTC
    q   mono_ns     monotonic clock at receipt (only comparable within one run)
    H   kind        Kind
    H   source      Source
    I   number      0-based record number within the segment

Life cycle: ``NAME.seg.open`` -> (sealed) ``NAME.seg.zst``, with one line in ``manifest.jsonl``.
A crash leaves a ``.seg.open`` file whose tail may be torn; :func:`recover` seals the longest valid
prefix. Nothing is ever repaired by guessing, and nothing is thrown away: if any bytes were cut, the
original stays beside the sealed file as ``NAME.seg.torn``, and a file whose header cannot be read
becomes ``NAME.seg.corrupt``. :func:`set_aside` lists both.
"""

from __future__ import annotations

import enum
import errno
import fcntl
import hashlib
import json
import os
import struct
import time
import zlib
from collections.abc import Callable, Iterator
from dataclasses import asdict, dataclass
from pathlib import Path

import zstandard

MAGIC = b"EVBKRAW1"
SEGMENT_HEADER = struct.Struct("<8sqQI")
CRC = struct.Struct("<I")
SEGMENT_HEADER_SIZE = SEGMENT_HEADER.size + CRC.size
RECORD_PREFIX = struct.Struct("<II")
RECORD_BODY = struct.Struct("<qqHHI")
RECORD_HEADER_SIZE = RECORD_PREFIX.size + RECORD_BODY.size
MAX_PAYLOAD = 64 * 1024 * 1024


class Kind(enum.IntEnum):
    FRAME = 1  # websocket frame, verbatim
    REST = 2  # REST response body, verbatim, wrapped with its URL (see recorder.rest_payload)
    CONNECT = 3  # payload: JSON describing the subscription
    DISCONNECT = 4  # payload: JSON with the reason
    NOTE = 5  # payload: JSON, recorder-side information


class Source(enum.IntEnum):
    RECORDER = 0
    POLYMARKET_WS = 1
    POLYMARKET_REST = 2
    KALSHI_REST = 3


class CorruptSegment(Exception):
    """The segment header itself is unreadable, so no record in the file can be trusted."""


@dataclass(frozen=True, slots=True)
class Record:
    wall_ns: int
    mono_ns: int
    kind: int
    source: int
    number: int
    payload: bytes


@dataclass(frozen=True, slots=True)
class SealedSegment:
    """One manifest line. ``raw_sha256`` is over the uncompressed segment."""

    name: str
    run_id: str
    index: int
    records: int
    raw_bytes: int
    stored_bytes: int
    raw_sha256: str
    first_wall_ns: int | None
    last_wall_ns: int | None
    recovered: bool
    torn_bytes: int


def encode_segment_header(created_ns: int, run_id: int, index: int) -> bytes:
    head = SEGMENT_HEADER.pack(MAGIC, created_ns, run_id, index)
    return head + CRC.pack(zlib.crc32(head))


def encode_record(record: Record) -> bytes:
    if len(record.payload) > MAX_PAYLOAD:
        raise ValueError(f"payload of {len(record.payload)} bytes exceeds {MAX_PAYLOAD}")
    body = RECORD_BODY.pack(
        record.wall_ns, record.mono_ns, record.kind, record.source, record.number
    )
    crc = zlib.crc32(record.payload, zlib.crc32(body))
    return RECORD_PREFIX.pack(len(record.payload), crc) + body + record.payload


def decode_segment_header(buffer: bytes | memoryview) -> tuple[int, int, int]:
    """Return ``(created_ns, run_id, index)`` or raise :class:`CorruptSegment`."""
    if len(buffer) < SEGMENT_HEADER_SIZE:
        raise CorruptSegment("file is shorter than a segment header")
    head = bytes(buffer[: SEGMENT_HEADER.size])
    (crc,) = CRC.unpack_from(buffer, SEGMENT_HEADER.size)
    magic, created_ns, run_id, index = SEGMENT_HEADER.unpack(head)
    if magic != MAGIC or crc != zlib.crc32(head):
        raise CorruptSegment("bad magic or header checksum")
    return created_ns, run_id, index


def scan(buffer: bytes | memoryview) -> tuple[list[Record], int]:
    """Decode the longest valid prefix. Returns the records and the offset just past the last one.

    Stops at the first record that is short, oversized, fails its checksum or is out of sequence.
    Everything after that point is untrusted, because record boundaries are only known by walking.
    """
    view = memoryview(buffer)
    decode_segment_header(view)
    offset = SEGMENT_HEADER_SIZE
    records: list[Record] = []
    while offset + RECORD_HEADER_SIZE <= len(view):
        length, crc = RECORD_PREFIX.unpack_from(view, offset)
        end = offset + RECORD_HEADER_SIZE + length
        if length > MAX_PAYLOAD or end > len(view):
            break
        if zlib.crc32(view[offset + RECORD_PREFIX.size : end]) != crc:
            break
        wall, mono, kind, source, number = RECORD_BODY.unpack_from(
            view, offset + RECORD_PREFIX.size
        )
        if number != len(records):
            break
        payload = bytes(view[offset + RECORD_HEADER_SIZE : end])
        records.append(Record(wall, mono, kind, source, number, payload))
        offset = end
    return records, offset


def flush(descriptor: int) -> None:
    """``fsync`` that also empties the drive's own cache.

    On macOS plain ``fsync`` hands the data to the drive and returns; a power cut can still lose or
    reorder it. ``F_FULLFSYNC`` waits for the drive. Linux does both in ``fsync``.
    """
    os.fsync(descriptor)
    full = getattr(fcntl, "F_FULLFSYNC", None)
    if full is not None:
        try:
            fcntl.fcntl(descriptor, full)
        except OSError as error:
            if error.errno not in (errno.ENOTSUP, errno.EINVAL, errno.ENOTTY):
                raise  # anything but "this file system cannot do that" is a failed write


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        flush(fd)
    finally:
        os.close(fd)


def _append_line(path: Path, line: bytes) -> None:
    """Append one synced line, first closing off a line that a crash left torn.

    Without the extra newline the new entry would be glued to the torn one, both would fail to
    parse, and a perfectly good segment would vanish from every later read.
    """
    with open(path, "a+b") as handle:
        size = handle.seek(0, os.SEEK_END)
        torn = False
        if size:
            handle.seek(size - 1)
            torn = handle.read(1) != b"\n"
        handle.write((b"\n" if torn else b"") + line + b"\n")
        handle.flush()
        flush(handle.fileno())


def seal(open_path: Path, *, recovered: bool = False) -> SealedSegment:
    """Turn ``X.seg.open`` into ``X.seg.zst`` and append to the manifest.

    The order matters. The compressed file is written under a temporary name, synced, renamed, then
    listed, and only then is the original removed, so a crash at any point leaves either the open
    file or a complete sealed one. If both exist, :func:`recover` redoes the sealing.

    An original that does not end with its last valid record is renamed, not removed. A process that
    dies leaves at most half a record there, but a power cut or a bad block can damage the middle of
    a file, and then good records may follow the place where reading has to stop.
    """
    raw = open_path.read_bytes()
    _, run_id, index = decode_segment_header(raw)
    records, valid = scan(raw)
    torn = len(raw) - valid
    raw = raw[:valid]
    final = open_path.with_name(open_path.name.removesuffix(".open") + ".zst")
    temporary = final.with_name(final.name + ".tmp")
    packed = zstandard.ZstdCompressor(level=9, write_checksum=True).compress(raw)
    with open(temporary, "wb") as handle:
        handle.write(packed)
        handle.flush()
        flush(handle.fileno())
    os.replace(temporary, final)
    _fsync_dir(final.parent)
    entry = SealedSegment(
        name=final.name,
        run_id=f"{run_id:016x}",
        index=index,
        records=len(records),
        raw_bytes=len(raw),
        stored_bytes=len(packed),
        raw_sha256=hashlib.sha256(raw).hexdigest(),
        first_wall_ns=records[0].wall_ns if records else None,
        last_wall_ns=records[-1].wall_ns if records else None,
        recovered=recovered,
        torn_bytes=torn,
    )
    _append_line(
        final.parent / "manifest.jsonl", json.dumps(asdict(entry), sort_keys=True).encode()
    )
    if torn:
        os.replace(open_path, open_path.with_name(open_path.name.removesuffix(".open") + ".torn"))
    else:
        open_path.unlink()
    _fsync_dir(final.parent)
    return entry


def recover(directory: Path) -> list[SealedSegment]:
    """Seal whatever a dead recorder left behind. Safe to run repeatedly.

    Must not run while a recorder is writing to the directory; the recorder holds a lock for that.
    """
    for leftover in directory.glob("*.tmp"):
        leftover.unlink()
    sealed = []
    for path in sorted(directory.glob("*.seg.open")):
        try:
            sealed.append(seal(path, recovered=True))
        except CorruptSegment:
            if path.stat().st_size <= SEGMENT_HEADER_SIZE:
                path.unlink()  # died while writing the header, so there never was a record
            else:
                path.rename(path.with_name(path.name.removesuffix(".open") + ".corrupt"))
    return sealed


def set_aside(directory: Path) -> list[str]:
    """Files that hold bytes no reader sees: cut tails and segments with an unreadable header."""
    return sorted(p.name for kind in ("torn", "corrupt") for p in directory.glob(f"*.seg.{kind}"))


def read_manifest(directory: Path) -> dict[str, SealedSegment]:
    """Manifest keyed by file name. A torn final line is ignored; a re-sealed file wins."""
    path = directory / "manifest.jsonl"
    entries: dict[str, SealedSegment] = {}
    if not path.exists():
        return entries
    for line in path.read_bytes().split(b"\n"):
        if not line:
            continue
        try:
            entry = SealedSegment(**json.loads(line))
        except (json.JSONDecodeError, TypeError):
            continue
        entries[entry.name] = entry
    return entries


def unlisted_segments(directory: Path) -> list[str]:
    """Sealed files the manifest does not mention. Anything here is data a reader would not see."""
    listed = read_manifest(directory)
    return sorted(p.name for p in directory.glob("*.seg.zst") if p.name not in listed)


def load_segment(path: Path, expected: SealedSegment | None = None) -> bytes:
    """Uncompressed segment bytes, checked against its manifest entry when one is given."""
    raw = path.read_bytes()
    if path.suffix == ".zst":
        raw = zstandard.ZstdDecompressor().decompress(raw)
    if expected is not None and hashlib.sha256(raw).hexdigest() != expected.raw_sha256:
        raise CorruptSegment(f"{path.name}: content does not match the manifest")
    return raw


def iter_segments(directory: Path) -> Iterator[tuple[SealedSegment, list[Record]]]:
    """Sealed segments in capture order, one in memory at a time."""
    manifest = read_manifest(directory)
    for name in sorted(manifest):
        yield manifest[name], scan(load_segment(directory / name, manifest[name]))[0]


def iter_records(directory: Path) -> Iterator[Record]:
    """Every record of every sealed segment, in capture order."""
    for _, records in iter_segments(directory):
        yield from records


class SegmentWriter:
    """Single-threaded writer with bounded loss.

    Data reaches the kernel on every :meth:`append`, so killing the process loses nothing that was
    appended. :func:`flush` runs at most every ``sync_interval_s``, so a power cut or kernel panic
    loses at most that much, if the drive keeps its promise when told to flush.

    Sealing compresses a whole segment, which takes long enough to delay the next receipt timestamp.
    Pass ``submit`` (for example the ``submit`` method of a ONE-thread executor, so that manifest
    lines never interleave) to do it off the calling thread.
    """

    def __init__(
        self,
        directory: Path,
        run_id: int,
        *,
        max_bytes: int = 64 * 1024 * 1024,
        max_age_s: float = 3600.0,
        sync_interval_s: float = 1.0,
        submit: Callable[[Callable[[], None]], object] | None = None,
    ) -> None:
        self.directory = directory
        self.run_id = run_id
        self.max_bytes = max_bytes
        self.max_age_s = max_age_s
        self.sync_interval_s = sync_interval_s
        self.sealed: list[SealedSegment] = []
        self.seal_errors: list[tuple[Path, Exception]] = []
        self._submit = submit
        self._index = 0
        directory.mkdir(parents=True, exist_ok=True)
        self._open()

    def _open(self) -> None:
        created = time.time_ns()
        self._path = self.directory / f"{created:020d}-{self._index:06d}.seg.open"
        self._file = open(self._path, "xb", buffering=0)  # noqa: SIM115 (held until rotation)
        self._file.write(encode_segment_header(created, self.run_id, self._index))
        # Flushing the file later does not save its name. Without this a power cut could take the
        # whole segment, not just the last second.
        _fsync_dir(self.directory)
        self._size = SEGMENT_HEADER_SIZE
        self._number = 0
        self._opened = self._synced = time.monotonic()

    def append(
        self,
        kind: Kind,
        source: Source,
        payload: bytes,
        *,
        wall_ns: int | None = None,
        mono_ns: int | None = None,
    ) -> None:
        data = encode_record(
            Record(
                time.time_ns() if wall_ns is None else wall_ns,
                time.monotonic_ns() if mono_ns is None else mono_ns,
                kind,
                source,
                self._number,
                payload,
            )
        )
        try:
            written = self._file.write(data)
            while written < len(data):
                written += self._file.write(data[written:])
        except OSError:
            # Disk full can leave half a record behind. A reader stops at the first bad record, so
            # leaving it would hide everything appended later.
            self._file.truncate(self._size)
            self._file.seek(self._size)
            raise
        self._size += len(data)
        self._number += 1
        now = time.monotonic()
        if now - self._synced >= self.sync_interval_s:
            flush(self._file.fileno())
            self._synced = now
        if self._size >= self.max_bytes or now - self._opened >= self.max_age_s:
            self.rotate()

    def rotate(self) -> None:
        self._close_current()
        self._index += 1
        self._open()

    def _close_current(self) -> None:
        flush(self._file.fileno())
        self._file.close()
        path = self._path
        if self._submit is None:
            self.sealed.append(seal(path))
        else:
            self._submit(lambda: self._seal_in_background(path))

    def _seal_in_background(self, path: Path) -> None:
        # An exception inside an executor job is invisible unless someone asks its future for it.
        # The open file is still on disk, so nothing is lost, but the owner has to be told.
        try:
            self.sealed.append(seal(path))
        except Exception as error:
            self.seal_errors.append((path, error))

    def raise_seal_errors(self) -> None:
        """Raise if any background seal failed. :func:`recover` will retry those segments."""
        if self.seal_errors:
            path, error = self.seal_errors[0]
            raise RuntimeError(
                f"{len(self.seal_errors)} segment(s) not sealed, first {path.name}"
            ) from error

    def close(self) -> None:
        if not self._file.closed:
            self._close_current()
