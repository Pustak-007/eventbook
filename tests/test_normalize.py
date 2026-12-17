import json
from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st
from venue_model import NO, YES, Tape, VenueModel

from eventbook import normalize as nz
from eventbook.normalize import (
    LevelChange,
    MarketInfo,
    Quarantined,
    Snapshot,
    normalize,
    to_micro,
)
from eventbook.rawlog import Kind, Record, Source


def one(payload, kind=Kind.FRAME, source=Source.POLYMARKET_WS):
    if not isinstance(payload, bytes):
        payload = json.dumps(payload).encode()
    return normalize(Record(0, 0, kind, source, 0, payload))


@given(st.integers(0, 10**17), st.integers(0, 4))
def test_to_micro_is_exact(value, extra_zeros):
    text = f"{Decimal(value) / 10**6:.6f}" + "0" * extra_zeros
    assert to_micro(text) == value
    assert to_micro(text.rstrip("0") or "0") == value  # "12." is accepted, like "12"


@pytest.mark.parametrize("bad", ["", ".", "-1", "+1", "1e3", "NaN", " 1", "0.0000001", "1,5", "٣"])
def test_to_micro_refuses_instead_of_rounding(bad):
    with pytest.raises(ValueError):
        to_micro(bad)


def test_to_micro_refuses_floats():
    with pytest.raises(ValueError):
        to_micro(0.1)


def test_change_carries_end_of_message_marker_per_asset():
    out = one(VenueModel().change(count=3))
    assert [(e.asset, e.closes_message) for e in out.events] == [
        (YES, False), (NO, False), (YES, False), (NO, False), (YES, True), (NO, True),
    ]  # fmt: skip
    assert out.schemas == {"price_change": 1}


def test_empty_side_is_none_not_a_price():
    message = VenueModel().change()
    message["price_changes"][0] |= {"best_bid": "0", "best_ask": "1"}
    event = one(message).events[0]
    assert isinstance(event, LevelChange)
    assert (event.best_bid, event.best_ask) == (None, None)


def test_new_field_is_still_parsed_but_visible():
    out = one(VenueModel().book(YES, numbered=True) | {"surprise": [1]})
    assert isinstance(out.events[0], Snapshot)
    (name,) = out.schemas
    assert name.startswith("new: ") and "surprise:[int]" in name


def test_empty_book_is_not_a_new_schema():
    out = one(VenueModel().book(YES, numbered=True) | {"bids": [], "asks": []})
    assert out.schemas == {"book, sequenced": 1}


@pytest.mark.parametrize(
    "broken",
    [
        {"event_type": "mystery"},
        {"no_type": 1},
        "text",
        17,
        None,
        VenueModel().book(YES, numbered=True) | {"bids": [{"price": "1.2", "size": "1"}]},
        VenueModel().book(YES, numbered=True) | {"bids": [{"price": "0.2", "size": "1"}] * 2},
        VenueModel().book(YES, numbered=True) | {"bids": [{"price": "0.2", "size": "0"}]},
        VenueModel().book(YES, numbered=True) | {"seq": "7"},
        VenueModel().book(YES, numbered=True) | {"seq": None},
        VenueModel().book(YES, numbered=True) | {"seq": 2**63},
        VenueModel().book(YES, numbered=True) | {"epoch": 5},
        VenueModel().book(YES, numbered=True) | {"asset_id": "\ud800"},
        VenueModel().book(YES, numbered=True) | {"timestamp": "9" * 25},
        VenueModel().book(YES, numbered=True) | {"hash": 1},
    ],
)
def test_bad_message_is_quarantined_and_its_neighbours_survive(broken):
    good = VenueModel().book(NO, numbered=True)
    events = one([good, broken, good]).events
    assert [type(e) for e in events] == [Snapshot, Quarantined, Snapshot]


@given(st.binary(max_size=60))
def test_garbage_never_raises_and_never_vanishes(payload):
    for kind in (*Kind, 99):
        events = one(payload, kind=kind).events
        assert events or payload.strip() in (b"[]",)


def test_kalshi_no_bids_become_yes_offers():
    tape = Tape()
    book = {
        "orderbook_fp": {"yes_dollars": [["0.0100", "348.00"]], "no_dollars": [["0.9600", "5"]]}
    }
    tape.rest("https://k/markets/T-1/orderbook", book, Source.KALSHI_REST)
    (event,) = normalize(tape.records[-1]).events
    assert event == Snapshot(
        "kalshi", "T-1", "T-1", ((10_000, 348_000_000),), ((40_000, 5_000_000),), None
    )


def test_one_bad_market_does_not_hide_the_rest_of_the_listing():
    tape = Tape()
    good = {"conditionId": "0x1", "clobTokenIds": "[]"}
    tape.rest("https://x/events", [{"markets": [good, {"clobTokenIds": "{"}, "text", good]}])
    tape.rest("https://x/markets", [good, {}, good])  # the venue's answer about closed markets
    for record in tape.records[-2:]:
        kinds = [type(event) for event in normalize(record).events]
        assert kinds.count(MarketInfo) == 2 and kinds[0] is kinds[-1] is MarketInfo
        assert set(kinds) == {MarketInfo, Quarantined}


def test_http_errors_are_quarantined():
    tape = Tape()
    tape.rest("https://k/markets", {}, Source.KALSHI_REST, status=503)
    assert normalize(tape.records[-1]).events == [Quarantined("HTTP 503 from https://k/markets")]


def test_every_known_schema_name_is_distinct():
    assert len(set(nz.KNOWN_SCHEMAS.values())) == len(nz.KNOWN_SCHEMAS) == 5
