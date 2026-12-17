"""The fault-detection experiment on a model venue, where the right answers are known."""

import sys
from pathlib import Path

import pytest
from venue_model import YES, Tape, VenueModel, segment_entry

from eventbook.normalize import BID

sys.path.append(str(Path(__file__).parents[1] / "bench"))
detection = pytest.importorskip("detection", reason="needs numpy")
follow = pytest.importorskip("follow", reason="needs numpy")
mirror = pytest.importorskip("mirror", reason="needs numpy")


def play(fault, steps, plan=0, kind=detection.Experiment):
    """One fault in message ``plan`` of the YES token, then the rest of ``steps``."""
    venue, tape = VenueModel(), Tape()
    tape.frame(venue.first_frame())
    for step in steps:
        if isinstance(step, int):
            tape.wait(step)
        else:
            tape.frame(step(venue))
    # Every message touches YES and then NO, so YES has the even numbers.
    experiment = kind({2 * plan: [fault]})
    experiment.segment(segment_entry(), tape.records)
    experiment.close()
    (twin,) = experiment.finished
    return twin


def edit(side, price, size):
    return lambda venue: venue.change(forced=[(side, price, size)])


DEEP, OTHER, TOP = edit("BUY", 20, 5), edit("SELL", 60, 5), edit("BUY", 42, 5)


def test_lost_deep_message_is_seen_by_numbers_and_hash_only():
    twin = play("lost message", [OTHER, DEEP, OTHER, edit("SELL", 61, 1)], plan=1)
    assert twin.noticed == {"sequence": 1, "hash": 1}
    assert (twin.ended, twin.messages) == ("time over", 2)


def test_lost_best_price_is_seen_by_all_three():
    twin = play("lost message", [OTHER, TOP, OTHER], plan=1)
    assert twin.noticed == {"sequence": 1, "hash": 1, "best price": 1}
    assert twin.ended == "noticed"


def test_lost_message_before_any_number_is_seen_by_the_hash_only():
    assert play("lost message", [DEEP, OTHER]).noticed == {"hash": 1}


def test_lost_message_across_an_epoch_switch_is_seen_by_the_hash_only():
    def switched(venue):
        venue.restart()
        return venue.change(forced=[("SELL", 60, 5)])

    assert play("lost message", [OTHER, DEEP, switched], plan=1).noticed == {"hash": 1}


def test_overwritten_error_ends_the_observation():
    twin = play("lost message", [OTHER, DEEP, OTHER, edit("BUY", 20, 6), OTHER], plan=1)
    assert (twin.ended, twin.messages) == ("overwritten", 2)


def test_loss_that_changes_nothing_is_not_a_wrong_book():
    twin = play("lost message", [DEEP, edit("BUY", 20, 5), OTHER], plan=1)
    assert (twin.ended, twin.wrong_at_once) == ("changed nothing", False)


def test_error_repaired_by_the_next_message_is_seen_by_the_numbers_only():
    """The book was wrong for a second, but no check of its state ever saw it wrong."""
    twin = play("lost message", [OTHER, DEEP, 1, edit("BUY", 20, 6), OTHER], plan=1)
    assert (twin.ended, twin.wrong_at_once) == ("repaired by the next message", True)
    assert twin.noticed == {"sequence": 1}
    assert twin.wrong_s == pytest.approx(1.001)


def test_lost_minute_skips_everything_inside_it():
    def snapshot(venue):
        return venue.book(YES, numbered=True)

    inside = [OTHER, DEEP, 30, OTHER, snapshot, TOP]
    twin = play("lost minute", inside, plan=1)
    assert (twin.messages, twin.ended) == (0, "time over")
    twin = play("lost minute", [*inside, 31, OTHER], plan=1)
    assert twin.noticed == {"sequence": 1, "hash": 1, "best price": 1}
    assert twin.book.size_at(BID, 200_000) == twin.book.size_at(BID, 420_000) == 0


def test_observation_stops_after_ten_minutes():
    twin = play("wrong size", [DEEP, 601, TOP, OTHER])
    assert (twin.ended, twin.messages, twin.wrong_s) == ("time over", 1, 600)


def test_consumer_errors_are_invisible_to_sequence_numbers():
    twin = play("wrong size", [DEEP, OTHER])
    assert twin.noticed == {"hash": 1}
    assert twin.book.size_at(BID, 200_000) == 6_000_000
    twin = play("ignored removal", [OTHER, edit("BUY", 40, 0)], plan=1)
    assert twin.noticed == {"hash": 1, "best price": 1}


def test_blank_hash_of_an_emptied_book_hides_a_leftover_level_from_the_hash():
    def emptied(venue):
        levels = [("BUY", p, 0) for p in (39, 40)] + [("SELL", p, 0) for p in (45, 46)]
        message = venue.change(forced=levels)
        for item in message["price_changes"]:
            item["hash"] = ""
        return message

    twin = play("ignored removal", [OTHER, edit("SELL", 60, 0), emptied], plan=2)
    assert twin.noticed == {"best price": 1}
    assert twin.blank_hash


def test_snapshot_replaces_the_wrong_book():
    twin = play("wrong size", [DEEP, lambda venue: venue.book(YES, numbered=True)])
    assert twin.ended == "replaced by a snapshot"


def pair(fault, steps, plan=0):
    found = play(fault, steps, plan, mirror.Mirror)
    return found.ended, found.noticed, found.with_snapshot


def test_a_message_lost_for_both_outcomes_leaves_the_books_mirrored():
    assert pair("lost message", [OTHER, DEEP, OTHER, TOP], plan=1) == ("time over", None, False)
    assert pair("lost message", [OTHER, TOP, OTHER], plan=1) == ("time over", None, False)
    again = [OTHER, DEEP, OTHER, edit("BUY", 20, 6), OTHER]
    assert pair("lost message", again, plan=1) == ("repaired", None, False)
    unchanged = [DEEP, edit("BUY", 20, 5), OTHER]
    assert pair("lost message", unchanged, plan=1) == ("changed nothing", None, False)


def test_a_snapshot_for_one_outcome_shows_that_the_other_book_is_wrong():
    steps = [OTHER, DEEP, OTHER, lambda venue: venue.book(YES, numbered=True)]
    assert pair("lost message", steps, plan=1) == ("noticed", 2, True)


def test_an_error_in_one_book_only_breaks_the_mirror_at_once():
    assert pair("wrong size", [DEEP, OTHER]) == ("noticed", 1, False)
    assert pair("ignored removal", [OTHER, edit("BUY", 40, 0)], plan=1) == ("noticed", 1, False)


def test_census_lists_only_messages_with_a_full_window_left():
    venue, tape = VenueModel(), Tape()
    tape.frame(venue.first_frame())
    tape.frame(venue.change(forced=[("BUY", 20, 5)]))  # numbers 0 (YES) and 1 (NO)
    tape.frame(venue.change(forced=[("BUY", 20, 0)]))  # 2 and 3
    tape.wait(600)
    tape.frame(venue.change(forced=[("BUY", 20, 5)]))  # 4 and 5: too late
    census = detection.Census({"r": tape.records[-1].wall_ns})
    census.segment(segment_entry(), tape.records)
    assert census.eligible == {
        "lost message": [0, 1, 2, 3],
        "lost minute": [0, 1, 2, 3],
        "ignored removal": [2, 3],
        "wrong size": [0, 1],
    }
    assert census.received.total() == 6


def twin_of(market, ended, seconds=1.0, messages=1, wrong_at_once=True, **noticed):
    return detection.Twin(
        "lost message", market, 0, 0, None, None, None, messages=messages, ended=ended,
        wrong_s=seconds, wrong_at_once=wrong_at_once,
        noticed={name.replace("_", " "): n for name, n in noticed.items()},
    )  # fmt: skip


def test_summary_counts_by_hand():
    twins = [
        twin_of("a", "noticed", sequence=1, hash=1, best_price=5, messages=5),
        twin_of("a", "overwritten", 3.0, sequence=1, hash=1),
        twin_of("b", "time over", 600.0, hash=1),
        twin_of("b", "repaired by the next message", 0.5, sequence=1),
        twin_of("b", "changed nothing", wrong_at_once=False, sequence=1),
        twin_of("c", "time over", 600.0, messages=0),
    ]
    found = detection.summary(twins, {"a": "x", "b": "x", "c": "y"})
    assert (found["sites"], found["damaged"], found["wrong_books"]) == (6, 5, 3)
    assert (found["markets"], found["events"]) == (2, 1)

    def share(check, within="ever"):
        return found["noticed"][check][within]["share"][0]

    assert share("sequence") == pytest.approx(2 / 3)
    assert share("hash") == 1
    assert (share("best price", "1"), share("best price", "10")) == (0, pytest.approx(1 / 3))
    of_all = {check: value["share"][0] for check, value in found["noticed_of_all"].items()}
    assert of_all == pytest.approx({"sequence": 3 / 5, "hash": 3 / 5, "best price": 1 / 5})
    assert found["noticed"]["best price"]["ever"]["markets_equal"][0] == pytest.approx(1 / 4)
    assert found["unnoticed_by_best_price_wrong_seconds"]["p50"] == pytest.approx(301.5)
    assert found["repaired_at_once_seconds"]["max"] == 0.5


def test_interval_follows_the_clusters():
    """100 cases in 4 markets that are all-or-nothing tell as much as 4 cases, not as 100."""
    cases = [(market, market in "ab") for market in "abcd" for _ in range(25)]
    each = {market: market for market in "abcd"}
    share, low, high = follow.shares(cases, each)["share"]
    assert (share, low, high) == (0.5, 0.0, 1.0)  # all four alike: chance 1/16 on each side
    independent = [(str(k), k % 2 == 0) for k in range(100)]
    share, low, high = follow.shares(independent, {str(k): str(k) for k in range(100)})["share"]
    assert share == 0.5
    assert (low, high) == (pytest.approx(0.402, abs=0.02), pytest.approx(0.598, abs=0.02))
    together = follow.shares(cases, {"a": "x", "b": "x", "c": "y", "d": "y"})
    assert together["share"][1:] == [0.0, 1.0]
    assert together["share_by_market"] == [0.5, 0.0, 1.0]
