import hashlib

import pytest
from hypothesis import given
from hypothesis import strategies as st

from eventbook.normalize import to_micro
from eventbook.venuehash import HashParameters, find_last_trade, to_text

# The venue's document typed out by hand, so the expected hash does not come from our renderer. The
# anchor to the real venue is `eventbook quality` on a capture, which checks every update; captured
# messages are not redistributed here.
DOCUMENT = (
    '{"market":"0xabc","asset_id":"123","timestamp":"1797520635515","hash":"",'
    '"bids":[{"price":"0.001","size":"30"},{"price":"0.01","size":"10.5"},{"price":"0.97","size":"7"}],'
    '"asks":[{"price":"0.999","size":"315"},{"price":"0.998","size":"150"}],'
    '"min_order_size":"5","tick_size":"0.001","neg_risk":true,"last_trade_price":"0.540"%s}'
)
BIDS = {1_000: 30_000_000, 10_000: 10_500_000, 970_000: 7_000_000}
ASKS = {998_000: 150_000_000, 999_000: 315_000_000}


def recover(version, bids=BIDS, guess="", **options):
    ending = "" if version == "v1" else f',"version":"{version}"'
    digest = hashlib.sha1((DOCUMENT % ending).encode()).hexdigest()
    parameters = HashParameters("5", "0.001", True, version)
    return find_last_trade(
        digest, "0xabc", "123", 1797520635515, bids, ASKS, parameters, guess, **options
    )


@pytest.mark.parametrize("version", ["v1", "v2"])
def test_reproduces_the_hash_of_a_document_written_by_hand(version):
    assert recover(version, guess="0.540", search=False) == "0.540"
    assert recover(version, guess="0.54", search=False) is None
    assert recover(version, guess="0.54") == "0.540"


def test_one_wrong_size_deep_in_the_book_is_noticed():
    assert recover("v1", bids=BIDS | {1_000: 31_000_000}) is None


@given(st.integers(0, 10**15))
def test_to_text_inverts_to_micro_and_is_shortest(value):
    text = to_text(value)
    assert to_micro(text) == value
    assert "." not in text or text[-1] not in "0."
