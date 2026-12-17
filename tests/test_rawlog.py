import contextlib
import errno
import fcntl
import os
import signal
import subprocess
import sys
import textwrap
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from eventbook import rawlog
from eventbook.rawlog import Kind, Record, Source

payloads = st.lists(st.binary(max_size=200), max_size=12)


def build(items):
    blob = rawlog.encode_segment_header(1, 2, 3)
    ends = [len(blob)]
    for i, p in enumerate(items):
        blob += rawlog.encode_record(Record(10 + i, 20 + i, Kind.FRAME, Source.POLYMARKET_WS, i, p))
        ends.append(len(blob))
    return blob, ends


@given(payloads)
def test_round_trip(items):
    blob, _ = build(items)
    records, end = rawlog.scan(blob)
    assert [r.payload for r in records] == items
    assert end == len(blob)


@given(payloads, st.data())
def test_truncation_keeps_exactly_the_complete_records(items, data):
    blob, ends = build(items)
    cut = data.draw(st.integers(rawlog.SEGMENT_HEADER_SIZE, len(blob)))
    records, end = rawlog.scan(blob[:cut])
    complete = max(i for i, e in enumerate(ends) if e <= cut)
    assert [r.payload for r in records] == items[:complete]
    assert end == ends[complete]


@given(payloads.filter(bool), st.data())
def test_single_bit_flip_never_yields_a_wrong_record(items, data):
    blob, ends = build(items)
    position = data.draw(st.integers(rawlog.SEGMENT_HEADER_SIZE, len(blob) - 1))
    bad = bytearray(blob)
    bad[position] ^= 1 << data.draw(st.integers(0, 7))
    records, _ = rawlog.scan(bytes(bad))
    hit = next(i for i, e in enumerate(ends[1:]) if position < e)
    assert [r.payload for r in records] == items[:hit]


def test_header_damage_is_reported():
    blob, _ = build([b"x"])
    with pytest.raises(rawlog.CorruptSegment):
        rawlog.scan(b"Z" + blob[1:])
    with pytest.raises(rawlog.CorruptSegment):
        rawlog.scan(blob[:10])


def test_rotation_seal_and_read_back(tmp_path):
    w = rawlog.SegmentWriter(tmp_path, 7, max_bytes=500)
    sent = [bytes([i]) * 100 for i in range(20)]
    for p in sent:
        w.append(Kind.FRAME, Source.POLYMARKET_WS, p)
    w.close()
    assert len(w.sealed) > 3
    assert [r.payload for r in rawlog.iter_records(tmp_path)] == sent
    assert not list(tmp_path.glob("*.open"))


def test_sealed_file_tampering_is_detected(tmp_path):
    w = rawlog.SegmentWriter(tmp_path, 7)
    w.append(Kind.FRAME, Source.POLYMARKET_WS, b"a")
    w.close()
    entry = w.sealed[0]
    other, _ = build([b"b"])
    import zstandard

    (tmp_path / entry.name).write_bytes(zstandard.ZstdCompressor().compress(other))
    with pytest.raises(rawlog.CorruptSegment):
        list(rawlog.iter_records(tmp_path))


def test_recover_is_idempotent_and_survives_crash_between_seal_and_unlink(tmp_path):
    blob, _ = build([b"one", b"two"])
    (tmp_path / "1-000000.seg.open").write_bytes(blob + b"torn")
    first = rawlog.recover(tmp_path)
    assert (first[0].records, first[0].torn_bytes, first[0].recovered) == (2, 4, True)
    assert rawlog.recover(tmp_path) == []
    # crash after the rename and manifest line but before the unlink: the open file reappears
    (tmp_path / "1-000000.seg.open").write_bytes(blob)
    rawlog.recover(tmp_path)
    assert [r.payload for r in rawlog.iter_records(tmp_path)] == [b"one", b"two"]


def test_recovery_keeps_the_bytes_it_cannot_read(tmp_path):
    """One bad bit in the middle: the records behind it are good, and must not be deleted."""
    blob, ends = build([b"x" * 50] * 100)
    damaged = bytearray(blob)
    damaged[ends[7] + 40] ^= 1
    (tmp_path / "1-000000.seg.open").write_bytes(damaged)
    (entry,) = rawlog.recover(tmp_path)
    assert (entry.records, entry.torn_bytes) == (7, len(blob) - ends[7])
    assert (tmp_path / "1-000000.seg.torn").read_bytes() == damaged
    (tmp_path / "2-000000.seg.open").write_bytes(bytes(32) + blob[32:])
    (tmp_path / "3-000000.seg.open").write_bytes(blob[:20])  # died before any record
    assert rawlog.recover(tmp_path) == []
    assert rawlog.set_aside(tmp_path) == ["1-000000.seg.torn", "2-000000.seg.corrupt"]
    assert not list(tmp_path.glob("*.open"))


# Seals in the background like the recorder, and dies at the N-th call that changes the disk.
STEPS = """
import os, signal, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from eventbook import rawlog
from eventbook.rawlog import Kind, SegmentWriter, Source
n, step = int(sys.argv[2]), 0

def wrap(owner, name):
    real = getattr(owner, name)
    def wrapped(*args, **kwargs):
        global step
        step += 1
        if step == n:
            os.kill(os.getpid(), signal.SIGKILL)
        return real(*args, **kwargs)
    setattr(owner, name, wrapped)

for owner, name in ((rawlog, "flush"), (os, "replace"), (Path, "unlink"), (rawlog, "_append_line")):
    wrap(owner, name)
with ThreadPoolExecutor(max_workers=1) as pool:
    w = SegmentWriter(Path(sys.argv[1]), 1, max_bytes=700, sync_interval_s=0, submit=pool.submit)
    for i in range(30):
        w.append(Kind.FRAME, Source.POLYMARKET_WS, str(i).encode().ljust(64))
        print(i, flush=True)
    w.close()
"""


def test_kill_at_every_step_of_background_sealing_loses_nothing(tmp_path):
    def run(n):
        done = subprocess.run(
            [sys.executable, "-c", STEPS, str(tmp_path / str(n)), str(n)], stdout=subprocess.PIPE
        )
        return done.returncode, len(done.stdout.splitlines())

    n, finished = 1, False
    with ThreadPoolExecutor(os.cpu_count()) as pool:
        while not finished:
            batch = range(n, n + 16)
            n += 16
            for k, (code, acknowledged) in zip(batch, pool.map(run, batch), strict=True):
                assert code in (0, -signal.SIGKILL)
                finished |= code == 0
                directory = tmp_path / str(k)
                rawlog.recover(directory)
                got = [int(r.payload) for r in rawlog.iter_records(directory)]
                assert got == list(range(len(got))), k
                assert len(got) >= acknowledged, k
                assert rawlog.unlisted_segments(directory) == rawlog.set_aside(directory) == []
    assert n > 60


CHILD = """
import sys
from pathlib import Path
from eventbook.rawlog import Kind, SegmentWriter, Source
w = SegmentWriter(Path(sys.argv[1]), 1, max_bytes=20_000)
i = 0
while True:
    w.append(Kind.FRAME, Source.POLYMARKET_WS, str(i).encode().ljust(64))
    print(i, flush=True)
    i += 1
"""


@pytest.mark.parametrize("delay", [0.05, 0.15, 0.4])
def test_kill_dash_nine_loses_no_acknowledged_record(tmp_path, delay):
    """SIGKILL a real writer process mid-stream; every record it acknowledged must survive."""
    log = tmp_path / "ack.txt"
    with open(log, "wb") as out:
        child = subprocess.Popen(
            [sys.executable, "-c", textwrap.dedent(CHILD), str(tmp_path / "raw")],
            stdout=out,
            env={**os.environ, "PYTHONPATH": str(Path(rawlog.__file__).parents[1])},
        )
        deadline = time.time() + 20
        while log.stat().st_size == 0 and time.time() < deadline:
            time.sleep(0.01)
        time.sleep(delay)
        os.kill(child.pid, signal.SIGKILL)
        child.wait()
    acknowledged = log.read_bytes().rpartition(b"\n")[0].split(b"\n")
    rawlog.recover(tmp_path / "raw")
    got = [r.payload.strip() for r in rawlog.iter_records(tmp_path / "raw")]
    assert len(acknowledged) > 10
    assert got[: len(acknowledged)] == acknowledged
    assert got == [str(i).encode() for i in range(len(got))]


settings.register_profile("default", deadline=None)
settings.load_profile("default")


@pytest.mark.skipif(not hasattr(fcntl, "F_FULLFSYNC"), reason="macOS only")
@pytest.mark.parametrize("code, raised", [(errno.ENOTSUP, False), (errno.EIO, True)])
def test_flush_empties_the_drive_cache_and_reports_real_errors(tmp_path, monkeypatch, code, raised):
    asked = []

    def refuse(descriptor, command):
        asked.append(command)
        raise OSError(code, "refused")

    monkeypatch.setattr(rawlog.fcntl, "fcntl", refuse)
    with (
        open(tmp_path / "x", "wb") as handle,
        pytest.raises(OSError) if raised else contextlib.nullcontext(),
    ):
        rawlog.flush(handle.fileno())
    assert asked == [fcntl.F_FULLFSYNC]
