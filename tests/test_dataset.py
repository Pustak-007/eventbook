"""Nothing from after T may be visible at T, and a rebuilt book is right or refused."""

import json
from datetime import UTC, datetime, timedelta, timezone

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from venue_model import LISTING, NO, YES, Tape, VenueModel, segment_entry, write_capture

from eventbook import rawlog, store
from eventbook.dataset import BookUnavailable, Dataset, to_ns
from eventbook.normalize import normalize
from eventbook.quality import Checker
from eventbook.rawlog import Kind


def dataset(tmp_path):
    store.build(tmp_path / "raw", tmp_path / "store")
    return Dataset(tmp_path / "store")


def feed(seed=0, n=12):
    venue, tape = VenueModel(seed), Tape()
    tape.frame(venue.first_frame())
    for k in range(n):
        tape.frame(venue.change(1 + k % 3))
    return venue, tape


def test_an_outcome_is_invisible_until_it_was_received(tmp_path):
    """The resolved listing carries an earlier date inside; only the receipt time counts."""
    _, tape = feed()
    received = len(tape.records)
    resolved = {**LISTING, "closed": True, "outcomePrices": '["1","0"]', "closedTime": "1970-01-01"}
    tape.rest("https://x/events", [{"markets": [resolved]}])
    write_capture(tmp_path / "raw", [tape])
    when = 10**15 + received * 10**6
    data = dataset(tmp_path)

    def listing(t):
        ((body,),) = data.as_of(t).sql("SELECT body FROM markets_latest").fetchall()
        return json.loads(body)

    assert "closed" not in listing(when - 1)
    assert listing(when)["closed"] is True
    count = "SELECT count(*) FROM markets WHERE body LIKE '%outcomePrices%'"
    assert data.as_of(when - 1).sql(count).fetchone() == (0,)
    assert data.everything().sql(count).fetchone() == (1,)


def test_every_view_stops_at_t(tmp_path):
    tapes = [feed(1)[1], feed(2)[1]]
    last = write_capture(tmp_path / "raw", tapes)
    data = dataset(tmp_path)
    times = [r.wall_ns for r in rawlog.iter_records(tmp_path / "raw")]
    for t in (0, times[0] - 1, times[0], times[3], times[14], last, last + 1):
        view, total = data.as_of(t), 0
        for kind in store.SCHEMAS:
            n, newest = view.sql(f"SELECT count(*), max(received_ns) FROM {kind}").fetchone()
            assert newest is None or newest <= t
            total += n
        records = [r for r in rawlog.iter_records(tmp_path / "raw") if r.wall_ns <= t]
        assert total == sum(len(normalize(r).events) for r in records)


def test_files_that_start_later_are_not_opened(tmp_path):
    write_capture(tmp_path / "raw", [feed(1)[1], feed(2)[1]])
    data = dataset(tmp_path)
    for path in (tmp_path / "store" / "changes").rglob("*-000001.*.parquet"):
        path.unlink()
    (n,) = data.as_of(10**15 + 5 * 10**8).sql("SELECT count(*) FROM changes").fetchone()
    assert n > 0


@settings(deadline=None, max_examples=25)
@given(
    st.integers(0, 10**6),
    st.lists(st.sampled_from(["change", "change", "change", "book", "restart", "repeat", "lose"]),
             min_size=1, max_size=25),
    st.integers(1, 2),
)  # fmt: skip
def test_book_equals_a_replay_of_the_raw_log_or_is_refused(tmp_path_factory, seed, plan, parts):
    tmp_path = tmp_path_factory.mktemp("d")
    venue, tapes = VenueModel(seed), [Tape() for _ in range(parts)]
    tapes[0].frame(venue.first_frame())
    for k, step in enumerate(plan):
        tape = tapes[k * parts // len(plan)]
        if step == "restart":
            venue.restart()
        elif step == "book":
            tape.frame(venue.book(YES, numbered=True))
        else:
            message = venue.change(1 + k % 3)
            for _ in range({"change": 1, "repeat": 2, "lose": 0}[step]):
                tape.frame(message)
    write_capture(tmp_path / "raw", tapes)
    data = dataset(tmp_path)
    records = list(rawlog.iter_records(tmp_path / "raw"))
    for cut in {1, len(records) // 2, len(records)}:
        checker = Checker()
        checker.segment(segment_entry(), records[:cut])
        view = data.as_of(records[cut - 1].wall_ns)
        for name in (YES, NO):
            truth = checker.assets[name]
            try:
                found = view.book(name, across_restarts=True)
            except BookUnavailable:
                # Only one direction: the store may refuse nothing that the replay accepts.
                assert not truth.valid
                continue
            if truth.valid:
                assert (found.book.bids, found.book.asks) == (truth.book.bids, truth.book.asks)
            else:
                # The replay also has the hash, which finds losses that numbers cannot show.
                assert found.unproven_joins > 0


def refused(tmp_path, asset=YES):
    with pytest.raises(BookUnavailable) as caught:
        dataset(tmp_path).everything().book(asset)
    return str(caught.value)


def test_reasons_for_refusing_a_book(tmp_path):
    venue, tape = feed()
    venue.change()
    tape.frame(venue.change())
    write_capture(tmp_path / "gap" / "raw", [tape])
    assert "sequence gap" in refused(tmp_path / "gap")
    assert refused(tmp_path / "gap", "999") == "no snapshot yet"

    _, tape = feed()
    tape.note(Kind.DISCONNECT, connection=0, reason="silent")
    write_capture(tmp_path / "lost" / "raw", [tape])
    assert "connection lost" in refused(tmp_path / "lost")

    _, tape = feed()
    later = Tape()
    end = write_capture(tmp_path / "run" / "raw", [tape], run_id=1)
    write_capture(tmp_path / "run" / "raw", [later], run_id=2, start_ns=end + 1)
    assert "restarted" in refused(tmp_path / "run")


def test_a_restart_of_the_numbering_needs_the_callers_consent(tmp_path):
    venue, tape = feed()
    venue.restart()
    venue.change(forced=[("BUY", 1, 5)])  # lost, and no number can show it
    tape.frame(venue.change(forced=[("BUY", 2, 5)]))
    write_capture(tmp_path / "raw", [tape])
    assert "restarted its numbering" in refused(tmp_path)
    found = Dataset(tmp_path / "store").everything().book(YES, across_restarts=True)
    assert found.unproven_joins == 2


def test_a_missing_segment_refuses_the_book(tmp_path):
    _, tape = feed()
    quiet = [Tape(), Tape()]
    write_capture(tmp_path / "raw", [tape, *quiet])
    lines = (tmp_path / "raw" / "manifest.jsonl").read_text().splitlines(keepends=True)
    (tmp_path / "raw" / "manifest.jsonl").write_text(lines[0] + lines[2])
    assert "segment is missing" in refused(tmp_path)


def test_a_time_when_nothing_was_recorded_has_no_book(tmp_path):
    """A recorder that was killed leaves no farewell, so the books only seem to stand still."""
    first, second = [feed(1)[1], Tape()], [feed(2)[1]]
    end = write_capture(tmp_path / "raw", first, run_id=1)
    last = write_capture(tmp_path / "raw", second, run_id=2, start_ns=end + 10**9)
    data = dataset(tmp_path)
    between_segments = 10**15 + 5 * 10**8
    for covered in (between_segments, end, last):
        assert data.as_of(covered).book(YES).book.best_bid() is not None
    for unknown in (end + 1, end + 10**9 - 1, last + 1):
        with pytest.raises(BookUnavailable, match="nothing was recorded"):
            data.as_of(unknown).book(YES)


def test_times():
    moment = datetime(2026, 12, 17, 15, 2, 31, 123456, UTC)
    assert to_ns(moment) == 1797519751123456000
    assert to_ns(moment.astimezone(timezone(timedelta(hours=8)))) == to_ns(moment)
    with pytest.raises(ValueError, match="time zone"):
        to_ns(datetime(2026, 12, 17))


def test_an_empty_store_is_an_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        Dataset(tmp_path)
