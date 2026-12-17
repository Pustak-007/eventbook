import pytest
from hypothesis import given
from hypothesis import strategies as st

from eventbook.normalize import to_micro
from eventbook.venuehash import HashParameters, find_last_trade, to_text

# Two complete messages from the live feed stood here. They were taken out of the history before this
# repository was published, because the venue's terms do not clearly allow redistribution.
REAL: dict = {}
pytest.skip("captured messages removed before publication", allow_module_level=True)


def arguments(version, neg_risk, bids=None):
    digest, market, asset, ms, b, a, tick = REAL[version]
    book = [{to_micro(p): to_micro(s) for p, s in side.items()} for side in (bids or b, a)]
    return digest, market, asset, ms, *book, HashParameters("5", tick, neg_risk, version), ""


@pytest.mark.parametrize("version", ["v1", "v2"])
def test_reproduces_the_venue_hash_of_a_real_message(version):
    results = [find_last_trade(*arguments(version, neg), search=False) for neg in (False, True)]
    assert sorted(results, key=str) == ["", None]  # exactly one of the two settings is right


def test_one_wrong_size_deep_in_the_book_is_noticed():
    wrong = REAL["v1"][4] | {"0.001": "31"}
    for neg in (False, True):
        assert find_last_trade(*arguments("v1", neg, bids=wrong)) is None


@given(st.integers(0, 10**15))
def test_to_text_inverts_to_micro_and_is_shortest(value):
    text = to_text(value)
    assert to_micro(text) == value
    assert "." not in text or text[-1] not in "0."
