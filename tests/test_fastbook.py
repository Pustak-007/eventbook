"""The C++ book against the reference book, step by step, and the same for its checksum."""

import hashlib
import json

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from venue_model import YES, Tape, VenueModel, segment_entry

from eventbook import _core
from eventbook.fastbook import LadderBook, OffGrid
from eventbook.normalize import ASK, BID, MICRO
from eventbook.quality import Checker
from eventbook.refbook import ReferenceBook
from eventbook.venuehash import HashParameters, find_last_trade, to_text

TICKS = (10_000, 1_000, 100, 1)
sides = st.sampled_from([BID, ASK])
present = st.one_of(st.integers(1, 5), st.integers(1, 2**62))
sizes = st.one_of(st.just(0), present)


def prices(tick):
    """Anywhere, but often next to an end or to a 64-slot word boundary."""
    last = MICRO // tick - 1
    edges = [k for k in (1, 2, 63, 64, 65, 127, 128, 4095, 4096, last - 1, last) if 0 < k <= last]
    return st.one_of(st.sampled_from(edges), st.integers(1, last)).map(lambda k: k * tick)


def levels(tick):
    return st.dictionaries(prices(tick), present, max_size=12).map(lambda d: list(d.items()))


@st.composite
def sessions(draw):
    tick = draw(st.sampled_from(TICKS))
    change = st.tuples(st.just("set"), sides, prices(tick), sizes)
    snapshot = st.tuples(st.just("replace"), levels(tick), levels(tick))
    return tick, draw(st.lists(st.one_of(change, change, change, snapshot), max_size=60))


def same(fast, slow):
    assert fast.best_bid() == slow.best_bid()
    assert fast.best_ask() == slow.best_ask()
    assert fast.is_crossed() == slow.is_crossed()
    assert fast.is_empty() == slow.is_empty()
    assert (fast.bids, fast.asks) == (slow.bids, slow.asks)
    assert list(fast.bids) == sorted(slow.bids)
    for price in (1, 10_000, *slow.bids, *slow.asks):  # price 1 is off most grids: size 0
        for side in (BID, ASK):
            assert fast.size_at(side, price) == slow.size_at(side, price)


@settings(max_examples=300, deadline=None)
@given(sessions())
def test_every_state_equals_the_reference(session):
    tick, operations = session
    fast, slow = LadderBook(tick), ReferenceBook()
    for name, *arguments in operations:
        if name == "set":
            assert fast.set_level(*arguments) == slow.set_level(*arguments)
        else:
            fast.replace(*arguments)
            slow.replace(*arguments)
        same(fast, slow)


@given(prices(1), st.sampled_from(TICKS))
def test_a_price_off_the_grid_is_refused_and_changes_nothing(price, tick):
    book = LadderBook(tick)
    book.replace([(500_000, 7)], [(600_000, 8)])
    if price % tick == 0:
        book.set_level(BID, price, 1)
        return
    with pytest.raises(OffGrid):
        book.set_level(BID, price, 1)
    with pytest.raises(OffGrid):
        book.replace([(price, 1)], [])
    assert (book.bids, book.asks) == ({500_000: 7}, {600_000: 8})


@settings(deadline=None)
@given(st.lists(st.tuples(sides, st.sampled_from(TICKS).flatmap(prices), sizes), max_size=25))
def test_with_a_listener_the_grid_gets_finer_and_the_book_stays_right(changes):
    told = []
    fast = LadderBook(10_000, on_regrid=lambda price, tick: told.append((price, tick)))
    slow = ReferenceBook()
    for change in changes:
        before = fast.tick
        assert fast.set_level(*change) == slow.set_level(*change)
        same(fast, slow)
        if fast.tick != before:
            assert told.pop() == (change[1], fast.tick)
            assert change[1] % before != 0
    assert told == []


@pytest.mark.parametrize("price", [0, MICRO, -1000, MICRO + 1000])
def test_price_outside_the_open_interval_is_refused(price):
    with pytest.raises(ValueError, match="outside"):
        LadderBook().set_level(BID, price, 1)


@pytest.mark.parametrize(
    "bids", [[(1000, 1), (2000, 0)], [(1000, 1), (1000, 2)], [(1000, 1), (2000, -5)]]
)
def test_bad_snapshot_leaves_the_old_book(bids):
    book = LadderBook()
    book.replace([(5000, 9)], [])
    with pytest.raises(ValueError):
        book.replace(bids, [])
    assert book.bids == {5000: 9}


@pytest.mark.parametrize("tick", [0, -1, 3, 2 * MICRO])
def test_tick_that_does_not_divide_one_is_refused(tick):
    with pytest.raises(ValueError):
        LadderBook(tick)


@given(st.lists(st.binary(max_size=200).map(lambda b: b.hex()), max_size=6))
def test_sha1_equals_hashlib_however_the_text_is_cut(parts):
    assert _core.sha1_hex(parts) == hashlib.sha1("".join(parts).encode()).hexdigest()


def test_sha1_at_every_length_around_the_padding_boundaries():
    for n in range(200):
        assert _core.sha1_hex(["a" * n]) == hashlib.sha1(b"a" * n).hexdigest()


@given(st.one_of(st.integers(0, 2 * MICRO), st.integers(0, 2**63 - 1)))
def test_decimal_text_equals_python(value):
    assert _core.to_text(value) == to_text(value)


@settings(deadline=None)
@given(
    levels(1_000),
    levels(1_000),
    st.integers(0, 2**45),
    st.sampled_from(["", "0.5", "0.540", "0.001", "nonsense"]),
    st.sampled_from(["v1", "v2"]),
    st.booleans(),
    st.sampled_from(["0xabc", 'quote " backslash \\ é 😀']),
)
def test_checksum_search_equals_the_reference(bids, asks, ms, last_trade, version, neg, market):
    """Same answer on a right hash, on a hash that needs the search, and on a wrong one."""
    parameters = HashParameters("5", "0.001", neg, version)
    fast, slow = LadderBook(), ReferenceBook()
    for book in (fast, slow):
        book.replace(bids, asks)
    # The document written out here once more, so this does not depend on either implementation.
    document = {
        "market": market, "asset_id": YES, "timestamp": str(ms), "hash": "",
        "bids": [{"price": to_text(p), "size": to_text(s)} for p, s in sorted(bids)],
        "asks": [{"price": to_text(p), "size": to_text(s)} for p, s in sorted(asks, reverse=True)],
        "min_order_size": "5", "tick_size": "0.001", "neg_risk": neg,
        "last_trade_price": last_trade,
    }  # fmt: skip
    if version == "v2":
        document["version"] = "v2"
    digest = hashlib.sha1(json.dumps(document, separators=(",", ":")).encode()).hexdigest()
    for wanted, guess in ((digest, last_trade), (digest, "0.25"), ("0" * 40, last_trade), ("", "")):
        ours = fast.find_last_trade(wanted, market, YES, ms, parameters, guess)
        assert ours == slow.find_last_trade(wanted, market, YES, ms, parameters, guess)
        assert ours == find_last_trade(
            wanted, market, YES, ms, dict(bids), dict(asks), parameters, guess
        )
    expected = None if last_trade == "nonsense" else last_trade
    assert fast.find_last_trade(digest, market, YES, ms, parameters, "0.25") == expected


@settings(deadline=None, max_examples=40)
@given(st.integers(0, 10**6), st.lists(st.integers(0, 29), max_size=4))
def test_both_engines_write_the_same_report_on_damaged_feeds(seed, lost):
    venue, tape = VenueModel(seed), Tape()
    tape.frame(venue.first_frame())
    for n in range(30):
        message = venue.change(1 + n % 3)
        if n not in lost:
            tape.frame(message)
        if n == 20:
            venue.restart()
        if n == 25:
            tape.frame(venue.book(YES, numbered=True))
    reports = []
    for engine in ("fast", "reference"):
        checker = Checker(engine)
        checker.segment(segment_entry(), tape.records)
        reports.append(checker.report())
    assert reports[0] == reports[1]


def test_a_finer_price_is_reported_and_the_book_stays_right():
    venue, tape = VenueModel(), Tape()
    frames = [venue.first_frame(), venue.change(forced=[("BUY", 41, 5)])]
    for item in frames[1]["price_changes"]:
        item["price"] = {"0.41": "0.4105", "0.59": "0.5895"}[item["price"]]
        for best in ("best_bid", "best_ask"):
            item[best] = {"0.41": "0.4105", "0.59": "0.5895"}.get(item[best], item[best])
        item["hash"] = ""
    for frame in frames:
        tape.frame(frame)
    checker = Checker()
    checker.segment(segment_entry(), tape.records)
    report = checker.report()
    assert report["counts"]["price_off_grid"] == 2
    assert report["counts"]["best_matches"] == 2
    assert checker.assets[YES].book.best_bid() == 410_500
