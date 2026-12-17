"""The store must be an exact image of the raw log, whatever happens while it is being built."""

import errno
import json
import os
import random
import shutil
import signal
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from venue_model import YES, Tape, VenueModel, write_capture

from eventbook import rawlog, store
from eventbook.normalize import LevelChange, Snapshot, normalize
from eventbook.rawlog import Kind, Source


def busy_tapes():
    """Two segments with a row in every kind of table."""
    venue, first, second = VenueModel(7), Tape(), Tape()
    first.frame(venue.first_frame())
    for tape in (first, second):
        tape.note(Kind.NOTE, info="hello")
        for _ in range(8):
            tape.frame(venue.change(2))
    trade = {"event_type": "last_trade_price", "market": "m", "asset_id": YES, "price": "0.5",
             "side": "BUY", "size": "2", "timestamp": "5", "fee_rate_bps": "0",
             "transaction_hash": ""}  # fmt: skip
    tick = {"event_type": "tick_size_change", "market": "m", "asset_id": YES,
            "old_tick_size": "0.01", "new_tick_size": "0.001", "timestamp": "6"}  # fmt: skip
    for message in (trade, tick, {"event_type": "surprise"}):
        second.frame(message)
    book = {"orderbook_fp": {"yes_dollars": [["0.4", "1"]], "no_dollars": [["0.5", "1"]]}}
    second.rest("https://k/markets/T/orderbook", book, Source.KALSHI_REST)
    second.note(Kind.DISCONNECT, connection=0, reason="shutdown")
    return [first, second]


@pytest.fixture
def raw(tmp_path):
    write_capture(tmp_path / "raw", busy_tapes())
    return tmp_path / "raw"


def tree(directory):
    """Every file and its bytes, except the lock."""
    return {
        str(p.relative_to(directory)): p.read_bytes()
        for p in directory.rglob("*")
        if p.is_file() and p.name != "LOCK"
    }


def test_same_input_same_bytes(raw, tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    assert len(store.build(raw, a).built) == 2
    store.build(raw, b)
    assert tree(a) == tree(b)
    before = {p: p.stat().st_mtime_ns for p in a.rglob("*.parquet")}
    again = store.build(raw, a)
    assert (len(again.unchanged), again.built, again.removed) == (2, [], [])
    assert before == {p: p.stat().st_mtime_ns for p in a.rglob("*.parquet")}
    assert store.verify(raw, a) == []


def test_every_event_is_stored_once_and_exactly(raw, tmp_path):
    store.build(raw, tmp_path / "s")
    events = [
        (r, n, e) for r in rawlog.iter_records(raw) for n, e in enumerate(normalize(r).events)
    ]
    rows = {kind: [] for kind in store.SCHEMAS}
    for manifest in store.read_manifests(tmp_path / "s").values():
        for output in manifest.outputs:
            table = pq.ParquetFile(tmp_path / "s" / output.path).read()
            assert table.num_rows == output.rows
            rows[output.path.partition("/")[0]] += table.to_pylist()
    assert all(rows.values()), "the test capture should reach every table"
    assert sum(map(len, rows.values())) == len(events)
    places = [(r["segment"], r["record"], r["item"]) for kind in rows for r in rows[kind]]
    assert len(set(places)) == len(events)

    def key(row):
        return row["segment"], row["record"], row["item"]

    changes = [e for _, _, e in events if isinstance(e, LevelChange)]
    for row, event in zip(sorted(rows["changes"], key=key), changes, strict=True):
        for name in store.SCHEMAS["changes"].names[5:]:
            assert row[name] == getattr(event, name)
    snapshots = [(r, e) for r, _, e in events if isinstance(e, Snapshot)]
    for row, (record, event) in zip(sorted(rows["snapshots"], key=key), snapshots, strict=True):
        assert row["received_ns"] == record.wall_ns
        assert tuple((level["price"], level["size"]) for level in row["bids"]) == event.bids
        assert tuple((level["price"], level["size"]) for level in row["asks"]) == event.asks


def test_a_segment_that_cannot_be_stored_does_not_stop_the_others(raw, tmp_path, monkeypatch):
    real = store.tables

    def tables(entry, records):
        if entry.index == 0:
            raise store.pa.ArrowInvalid("value does not fit")
        return real(entry, records)

    monkeypatch.setattr(store, "tables", tables)
    report = store.build(raw, tmp_path / "s")
    assert len(report.built) == len(report.failed) == 1
    assert [m.index for m in store.read_manifests(tmp_path / "s").values()] == [1]


def test_a_segment_over_midnight_goes_to_two_dates(tmp_path):
    day = 86_400 * 10**9
    write_capture(tmp_path / "raw", busy_tapes()[:1], start_ns=20_000 * day - 8 * 10**6)
    store.build(tmp_path / "raw", tmp_path / "s")
    dates = {p.parent.name for p in (tmp_path / "s" / "changes").rglob("*.parquet")}
    assert dates == {"date=2024-10-03", "date=2024-10-04"}
    assert store.verify(tmp_path / "raw", tmp_path / "s") == []


# Runs a build that is killed at its N-th step. A step is any call that changes the disk. Writes are
# killed half done, the others just before they happen; "after" is the same as "before the next".
CHILD = """
import os, signal, sys
from pathlib import Path
from eventbook import store

raw, target, n, code = Path(sys.argv[1]), Path(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
store.code_version = lambda: code
step = 0

def wrap(owner, name, path_argument=None):
    real = getattr(owner, name)
    def wrapped(*args, **kwargs):
        global step
        step += 1
        if step == n:
            if path_argument is not None:
                real(*args, **kwargs)
                os.truncate(args[path_argument], os.path.getsize(args[path_argument]) // 2)
            os.kill(os.getpid(), signal.SIGKILL)
        return real(*args, **kwargs)
    setattr(owner, name, wrapped)

wrap(store.pq, "write_table", path_argument=1)
wrap(Path, "write_bytes", path_argument=0)
wrap(Path, "unlink")
wrap(os, "fsync")
wrap(os, "replace")
store.build(raw, target)
"""


@pytest.mark.parametrize("rebuild", [False, True], ids=["first build", "rebuild with new code"])
def test_kill_dash_nine_at_every_step(raw, tmp_path, monkeypatch, rebuild):
    real_tables = store.tables

    def first_rows_only(entry, records):
        """An older parser with a bug, so that old and new files differ in content."""
        built, schemas = real_tables(entry, records)
        return {key: table.slice(0, 1) for key, table in built.items()}, schemas

    def build(target, code):
        monkeypatch.setattr(store, "code_version", lambda: code)
        monkeypatch.setattr(store, "tables", first_rows_only if code == "old" else real_tables)
        return store.build(raw, target)

    clean = tmp_path / "clean"
    build(clean, "new")
    segments = set(store.read_manifests(clean))

    def prepare(n):
        target = tmp_path / f"killed-{n}"
        if rebuild:
            build(target, "old")
        return target

    def run(n, target):
        return subprocess.run(
            [sys.executable, "-c", CHILD, str(raw), str(target), str(n), "new"]
        ).returncode

    with ThreadPoolExecutor(os.cpu_count()) as pool:
        n, finished, stages = 1, False, set()
        while not finished:
            batch = {k: prepare(k) for k in range(n, n + 16)}
            codes = list(pool.map(run, batch.keys(), batch.values()))
            n += 16
            for (k, target), code in zip(batch.items(), codes, strict=True):
                assert code in (0, -signal.SIGKILL)
                finished |= code == 0
                # Readers see whole segments only, old or new, and lose nothing they had.
                manifests = store.read_manifests(target)
                assert set(manifests) == segments if rebuild else set(manifests) <= segments
                assert all(store._intact(target, m) == [] for m in manifests.values()), k
                stages.add(tuple(m.code for m in manifests.values()))
                # And trying again ends in the very same bytes, with no litter.
                build(target, "new")
                assert tree(target) == tree(clean)
                assert store.verify(raw, target) == []
    old = ("old",) if rebuild else ()
    assert stages == {old * 2, ("new", *old), ("new", "new")}, "some stage was never hit"


def test_kill_during_a_repair_harms_no_intact_file(raw, tmp_path, monkeypatch):
    """Here the new files have the names of the old ones, so only the rename protects them."""
    monkeypatch.setattr(store, "code_version", lambda: "new")
    clean = tmp_path / "clean"
    store.build(raw, clean)
    damaged = sorted(clean.glob("changes/**/*.parquet"))[0].relative_to(clean)

    def killed_at(n):
        target = tmp_path / f"killed-{n}"
        shutil.copytree(clean, target)
        (target / damaged).write_bytes(b"not parquet")
        arguments = [str(raw), str(target), str(n), "new"]
        code = subprocess.run([sys.executable, "-c", CHILD, *arguments]).returncode
        harmed = {name for name, content in tree(clean).items() if tree(target)[name] != content}
        return code, harmed

    with ThreadPoolExecutor(os.cpu_count()) as pool:
        results = list(pool.map(killed_at, range(1, 41)))
    assert {code for code, _ in results} == {0, -signal.SIGKILL}, "no kill, or never finished"
    assert all(harmed <= {str(damaged)} for _, harmed in results)


def test_any_flipped_bit_is_noticed_and_repaired(raw, tmp_path):
    target, rng = tmp_path / "s", random.Random(1)
    store.build(raw, target)
    good = tree(target)
    for name, content in good.items():
        for _ in range(5):
            damaged = bytearray(content)
            damaged[rng.randrange(len(damaged))] ^= 1 << rng.randrange(8)
            (target / name).write_bytes(damaged)
            assert store.verify(raw, target), name
            store.build(raw, target)
            assert tree(target) == good


def test_readers_refuse_a_damaged_manifest(raw, tmp_path):
    store.build(raw, tmp_path / "s")
    path = sorted((tmp_path / "s" / "_manifest").glob("*.json"))[0]
    path.write_bytes(path.read_bytes().replace(b'"rows": ', b'"rows": 1', 1))
    with pytest.raises(store.DamagedManifest):
        store.read_manifests(tmp_path / "s")


@pytest.mark.parametrize("damage", ["flip", "cut", "gone"])
def test_unreadable_input_fails_alone_and_keeps_what_was_built(raw, tmp_path, damage):
    target = tmp_path / "s"
    store.build(raw, target)
    good = tree(target)
    path = sorted(raw.glob("*.seg.zst"))[0]
    content = path.read_bytes()
    if damage == "flip":
        path.write_bytes(content[:50] + bytes([content[50] ^ 4]) + content[51:])
    elif damage == "cut":
        path.write_bytes(content[: len(content) // 2])
    else:
        path.unlink()
    assert store.build(raw, target).failed == {}  # nothing to rebuild, so the input is not read
    fresh = store.build(raw, tmp_path / "fresh")
    assert list(fresh.failed) == [path.name]
    assert len(fresh.built) == 1
    assert store.verify(raw, tmp_path / "fresh") == [f"not built: {path.name}"]
    assert tree(target) == good


def test_missing_and_doubled_segments_are_named(raw, tmp_path):
    manifest = raw / "manifest.jsonl"
    first, second = (json.loads(line) for line in manifest.read_text().splitlines())
    third = {**second, "name": "9-000003.seg.zst", "index": 3}
    copy = {**second, "name": "9-000001.seg.zst"}
    for entry in (third, copy):
        (raw / entry["name"]).write_bytes((raw / second["name"]).read_bytes())
    manifest.write_text("".join(json.dumps(e) + "\n" for e in (first, second, third, copy)))
    store.build(raw, tmp_path / "s")
    assert store.verify(raw, tmp_path / "s") == [
        f"run {first['run_id']} has no segment 2",
        f"run {first['run_id']} has segment 1 twice: {second['name']}, {copy['name']}",
    ]


def test_disk_full_is_raised_and_a_retry_completes(raw, tmp_path, monkeypatch):
    target, real, calls = tmp_path / "s", pq.write_table, []

    def full(table, path, **options):
        calls.append(path)
        real(table, path, **options)
        if len(calls) == 3:
            os.truncate(path, 10)
            raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(store.pq, "write_table", full)
    with pytest.raises(OSError, match="No space"):
        store.build(raw, target)
    assert store.read_manifests(target) == {}
    monkeypatch.undo()
    store.build(raw, target)
    store.build(raw, tmp_path / "clean")
    assert tree(target) == tree(tmp_path / "clean")


def test_two_builders_do_not_run_together(raw, tmp_path):
    with store._locked(tmp_path / "s"), pytest.raises(RuntimeError, match="another build"):
        store.build(raw, tmp_path / "s")


def test_code_version_follows_the_code(tmp_path, monkeypatch):
    before = store.code_version()
    changed = tmp_path / "normalize.py"
    changed.write_bytes(Path(store.normalize_module.__file__).read_bytes() + b"\n")
    monkeypatch.setattr(store.normalize_module, "__file__", str(changed))
    assert store.code_version() != before
