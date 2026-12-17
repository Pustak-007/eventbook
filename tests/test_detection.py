"""The fault-detection experiment on a model venue, where the right answers are known."""

import sys
from pathlib import Path

import pytest
from venue_model import YES, Tape, VenueModel, segment_entry

from eventbook.normalize import BID

sys.path.append(str(Path(__file__).parents[1] / "bench"))
detection = pytest.importorskip("detection", reason="needs numpy")
mirror = pytest.importorskip("mirror", reason="needs numpy")


def play(fault, steps, plan=0, kind=detection.Experiment):
    """One fault in message ``plan`` of the YES token, then the rest of ``steps``."""
    venue, tape = VenueModel(), Tape()
    tape.frame(venue.first_frame())
    for step in steps:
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


def test_loss_that_changes_nothing_is_harmless():
    twin = play("lost message", [DEEP, edit("BUY", 20, 5), OTHER], plan=1)
    assert twin.ended == "harmless"


def test_lost_minute_skips_everything_inside_it():
    twin = play("lost minute", [OTHER, DEEP, OTHER, TOP], plan=1)
    assert (twin.messages, twin.ended) == (0, "time over")  # the model's clock runs for 10 ms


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
    assert pair("lost message", unchanged, plan=1) == ("harmless", None, False)


def test_a_snapshot_for_one_outcome_shows_that_the_other_book_is_wrong():
    steps = [OTHER, DEEP, OTHER, lambda venue: venue.book(YES, numbered=True)]
    assert pair("lost message", steps, plan=1) == ("noticed", 2, True)


def test_an_error_in_one_book_only_breaks_the_mirror_at_once():
    assert pair("wrong size", [DEEP, OTHER]) == ("noticed", 1, False)
    assert pair("ignored removal", [OTHER, edit("BUY", 40, 0)], plan=1) == ("noticed", 1, False)
