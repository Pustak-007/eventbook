from hypothesis import given
from hypothesis import strategies as st

from eventbook.normalize import ASK, BID
from eventbook.refbook import ReferenceBook

changes = st.lists(
    st.tuples(st.sampled_from([BID, ASK]), st.integers(1, 9), st.integers(0, 3)), max_size=60
)


@given(changes)
def test_book_is_the_last_nonzero_size_at_each_price(items):
    """Oracle: look at the history of each price, with no book at all."""
    book = ReferenceBook()
    for side, price, size in items:
        book.set_level(side, price, size)
    final = {(side, price): size for side, price, size in items}
    assert book.bids == {p: s for (a, p), s in final.items() if a == BID and s}
    assert book.asks == {p: s for (a, p), s in final.items() if a == ASK and s}
    bids, asks = sorted(book.bids), sorted(book.asks)
    assert book.best_bid() == (bids[-1] if bids else None)
    assert book.best_ask() == (asks[0] if asks else None)
    assert book.is_crossed() == bool(bids and asks and bids[-1] >= asks[0])


def test_set_level_says_whether_the_level_was_there():
    book = ReferenceBook()
    assert book.set_level(BID, 5, 1) is False
    assert book.set_level(BID, 5, 0) is True
    assert book.set_level(BID, 5, 0) is False
