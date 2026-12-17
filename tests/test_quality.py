"""A clean synthetic feed must give a clean report; each kind of damage must be found and named."""

import copy
import json

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from venue_model import LISTING, YES, Tape, VenueModel, segment_entry

from eventbook.quality import Checker
from eventbook.rawlog import Kind, Source

ALARMS = (
    "best_mismatch", "hash_mismatch", "crossed", "sequence_gap", "duplicate_or_late_change",
    "removed_unknown_level", "snapshot_differs_from_rebuilt_book", "stale_snapshot", "quarantined",
    "unknown_schema", "mirror_best_mismatch", "mirror_depth_mismatch", "venue_time_went_back",
    "hash_unchecked", "missing_segments",
)  # fmt: skip


def check(*tapes, entries=None):
    checker = Checker()
    for i, tape in enumerate(tapes):
        checker.segment((entries or [segment_entry()])[i], tape.records)
    return checker.report()


def alarms(report):
    return {name for name in ALARMS if report["counts"].get(name)}


def clean_messages(seed=0, n=30, count=1):
    venue = VenueModel(seed)
    return venue, [venue.first_frame()] + [venue.change(count) for _ in range(n)]


def tape_of(messages):
    tape = Tape()
    for message in messages:
        tape.frame(message)
    return tape


@settings(deadline=None, max_examples=60)
@given(
    st.integers(0, 10**6), st.lists(st.sampled_from([1, 1, 2, 5, "book", "restart"]), max_size=40)
)
def test_clean_feed_raises_no_alarm(seed, plan):
    venue, tape = VenueModel(seed), Tape()
    tape.frame(venue.first_frame())
    expected = 0
    for step in plan:
        if step == "restart":
            venue.restart()
        elif step == "book":
            if venue.seq > 0 and expected:
                tape.frame(venue.book(YES, numbered=True))
        else:
            tape.frame(venue.change(step))
            expected += 2
    report = check(tape)
    counts = report["counts"]
    assert alarms(report) == set()
    assert counts.get("book_states", 0) == counts.get("best_matches", 0) == expected
    assert counts["hash_matches"] == counts["hash_checked"] >= expected
    assert all(s["survived"] == s["assets"] for s in report["epoch_switches"].values())


def test_best_prices_inside_a_message_are_not_an_error():
    report = check(tape_of(clean_messages(seed=3, count=6)[1]))
    assert report["counts"]["mid_message_best_differs"] > 0
    assert alarms(report) == set()


def test_lost_message_invalidates_until_the_next_snapshot():
    venue, messages = clean_messages()
    del messages[10]
    messages += [venue.book(YES, numbered=True), venue.change()]
    report = check(tape_of(messages))
    assert alarms(report) == {"sequence_gap"}
    assert report["counts"]["sequence_gap"] == 2  # one per outcome
    # 30 changes: 9 before the hole, 1 lost, 1 that reveals it, 19 skipped, then NO skips once more
    assert report["counts"]["changes_skipped (sequence gap)"] == 19 + 19 + 1
    assert report["counts"]["book_states"] == 9 + 9 + 1
    assert report["invalid_at_end"] == {"sequence gap": 1}


def test_loss_hidden_by_an_epoch_switch_is_found_by_the_hash():
    """Sequence numbers restart, so they cannot show this one."""
    venue, messages = clean_messages()
    del messages[-1]
    venue.restart()
    messages.append(venue.change())
    report = check(tape_of(messages))
    assert "sequence_gap" not in alarms(report)
    assert alarms(report) & {"hash_mismatch", "best_mismatch"}
    (switch,) = report["epoch_switches"].values()
    assert (switch["assets"], switch["survived"]) == (2, 0)


def test_duplicates_and_late_messages_are_dropped_not_applied():
    _, messages = clean_messages()
    messages.insert(12, copy.deepcopy(messages[11]))
    messages.append(copy.deepcopy(messages[5]))
    report = check(tape_of(messages))
    assert alarms(report) == {"duplicate_or_late_change", "venue_time_went_back"}
    assert report["counts"]["duplicate_or_late_change"] == 4
    assert report["invalid_at_end"] == {}
    assert report["counts"]["book_states"] == 60


def test_wrong_size_that_leaves_best_prices_alone_is_found():
    venue = VenueModel()
    message = venue.change()
    message["price_changes"] = [
        {**item, "side": s, "price": p, "size": "5", "best_bid": b, "best_ask": a}
        for item, s, p, b, a in zip(
            message["price_changes"], ("BUY", "SELL"), ("0.01", "0.99"), ("0.4", "0.55"),
            ("0.45", "0.6"), strict=True,
        )
    ]  # fmt: skip
    report = check(tape_of([VenueModel().first_frame(), message]))
    assert report["counts"]["best_matches"] == 2
    assert alarms(report) == {"hash_mismatch"}
    assert report["invalid_at_end"] == {"hash mismatch": 2}


def test_crossed_book_is_reported_even_if_the_venue_agrees_with_it():
    venue = VenueModel()
    report = check(tape_of([venue.first_frame(), venue.change(forced=[("BUY", 50, 5)])]))
    assert alarms(report) == {"crossed"}


def test_missing_last_trade_is_recovered_without_hiding_errors():
    venue = VenueModel()
    messages = [venue.first_frame()]
    venue.last_trade = "0.450"  # a trade whose price never reached us, odd zeros included
    messages += [venue.change(), venue.change()]
    report = check(tape_of(messages))
    assert alarms(report) == set()
    assert report["counts"]["hash_matches_after_last_trade_search"] == 2  # once per outcome


def test_blank_hash_is_fine_for_an_emptied_book_and_only_then():
    """On resolution the venue removes every order and sends ``"hash": ""``."""
    venue = VenueModel()
    messages = [venue.first_frame()]
    orders = [("BUY", p, 0) for p in venue.bids] + [("SELL", p, 0) for p in venue.asks]
    messages += [venue.change(forced=orders), venue.book(YES, numbered=True)]
    for item in [*messages[1]["price_changes"], messages[2]]:
        item["hash"] = ""
    report = check(tape_of(messages))
    assert alarms(report) == set()
    assert report["counts"]["hash_absent_both_sides_empty"] == 3
    assert report["invalid_at_end"] == {}

    _, messages = clean_messages(n=1)
    for item in messages[1]["price_changes"]:
        item["hash"] = ""
    assert alarms(check(tape_of(messages))) == {"hash_unchecked"}


def test_snapshot_that_disagrees_is_reported():
    venue, messages = clean_messages()
    venue.bids[1] = 12345  # the venue's book moved without telling us
    messages.append(venue.book(YES, numbered=True))
    report = check(tape_of(messages))
    assert "snapshot_differs_from_rebuilt_book" in alarms(report)


def test_without_metadata_an_epoch_switch_cannot_be_trusted():
    venue, messages = clean_messages()
    venue.restart()
    tape = tape_of([*messages, venue.change()])
    del tape.records[0]
    report = check(tape)
    assert report["invalid_at_end"] == {"unconfirmed join": 2}


def test_disconnect_and_new_run_invalidate():
    venue, messages = clean_messages()
    tape = tape_of(messages)
    tape.note(Kind.DISCONNECT, connection=0, reason="silent")
    tape.frame(venue.change())
    report = check(tape)
    assert report["counts"]["changes_skipped (disconnected)"] == 2
    assert report["counts"]["disconnects_unplanned"] == 1

    second = Tape()
    second.frame(venue.change())
    report = check(tape_of(messages), second, entries=[segment_entry("a"), segment_entry("b")])
    assert report["counts"]["changes_skipped (new recorder run)"] == 2


def test_missing_segment_is_noticed():
    venue, messages = clean_messages()
    second = Tape()
    second.frame(venue.change())
    entries = [segment_entry("a", 0), segment_entry("a", 2)]
    report = check(tape_of(messages), second, entries=entries)
    assert report["examples"]["missing_segments"][0]["found"] == 2
    assert report["counts"]["changes_skipped (missing segment)"] == 2


def test_outcomes_that_stop_mirroring_are_noticed():
    _, messages = clean_messages(n=1)
    messages[0][1]["bids"] = messages[0][1]["bids"][:-1]  # damage only NO
    tape = tape_of(messages[:1])
    (market,) = json.loads(tape.records[0].payload.partition(b"\n")[2])[0]["markets"]
    assert market == LISTING
    del market["orderMinSize"]  # no hash check, so that the mirror is the only witness
    tape.records.pop(0)
    bare = Tape()
    bare.records = []
    bare.rest("https://x/events", [{"markets": [market]}])
    report = check(type("T", (), {"records": bare.records + tape.records}))
    assert alarms(report) == {"mirror_depth_mismatch", "hash_unchecked"}


def trade(venue, side, price, size):
    """A trade in the YES token, stamped like the book change that will follow it."""
    return {
        "event_type": "last_trade_price", "market": "0xabc", "asset_id": YES, "price": price,
        "side": side, "size": size, "timestamp": str(venue.ms), "transaction_hash": "",
        "fee_rate_bps": "0",
    }  # fmt: skip


@pytest.mark.parametrize(
    "sizes, left, exact", [(["4"], 8, 1), (["2", "2"], 8, 1), (["12"], 0, 1), (["4"], 7, 0)]
)
def test_level_hit_by_trades_must_lose_the_traded_size(sizes, left, exact):
    """Two equal fills are two fills: counting them once would not explain the level."""
    venue = VenueModel()
    first = venue.first_frame()
    taken = venue.change(forced=[("SELL", 45, left)])  # 12 offered at 0.45 before
    report = check(tape_of([first, *(trade(venue, "BUY", "0.45", s) for s in sizes), taken]))
    counts = report["counts"]
    assert counts["trade_levels_checked"] == 1
    assert counts.get("trade_levels_exact", 0) == exact
    assert counts.get("trade_level_differs", 0) == 1 - exact
    assert counts.get("equal_trade_levels_exact", 0) == (len(sizes) > 1)
    if not exact:
        assert report["trade_level_difference_micro"]["max"] == 1_000_000


def test_trade_that_never_reaches_the_book_is_listed():
    venue = VenueModel()
    messages = [venue.first_frame(), trade(venue, "SELL", "0.4", "1")]
    venue.ms += 10
    report = check(tape_of([*messages, venue.change()]))
    assert report["counts"]["trade_without_book_change"] == 1
    assert "trade_levels_checked" not in report["counts"]


def test_crossed_kalshi_book_is_noticed():
    tape = Tape()
    book = {"orderbook_fp": {"yes_dollars": [["0.6", "1"]], "no_dollars": [["0.5", "1"]]}}
    tape.rest("https://k/markets/T/orderbook", book, Source.KALSHI_REST)
    assert check(tape)["counts"]["kalshi_crossed"] == 1


@pytest.mark.parametrize("field", ["hash", "epoch", "best_bid"])
def test_venue_dropping_a_field_is_loud(field):
    _, messages = clean_messages(n=2)
    for item in messages[1]["price_changes"]:
        del item[field]
    assert "unknown_schema" in alarms(check(tape_of(messages)))
