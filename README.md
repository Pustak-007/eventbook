# eventbook

Crash-safe capture, validation and point-in-time replay of prediction-market order books
(Polymarket and Kalshi), in Python and C++20.

**Question.** A trading study rebuilds an order book from a snapshot and a stream of changes. How far
can that book be trusted, and what evidence would prove it?

<!-- results: written by paper/make.py -->
**Answer.** In 87 minutes of live data, all 1,959,828 rebuilt book states had the venue's best bid and ask, and all 1,963,468 with a venue hash matched it at full depth. That would be weak evidence if the checks could not see errors, so this project also damages books on purpose and counts what each check notices:

- Comparing the **best bid and ask** ever notices 7.9% of the books that are wrong after one lost message (95% interval 4.2% to 12.1%). It can never notice a wrong size.
- Comparing the **YES book with the NO book** notices 3.2%: the venue sends both outcomes in one message, so a loss damages both alike. It does notice every error made in one book only.
- **Sequence numbers** notice nearly every lost message, but no error made by the consumer, and nothing across a restart of the venue's numbering.
- The venue's **hash of the whole book** notices all but 2 of 11,334 wrong books, at the first message.

A C++ book and hash make the whole check 4.4 times faster than the Python reference (about 42,400 level changes per second on an Apple M3), with identical reports. 138 tests; 21 of 21 errors planted in the code are caught.
<!-- end of results -->

![Share of wrong books that each check notices, by fault](paper/figures/detection.png)

The paper, [paper/eventbook.pdf](paper/eventbook.pdf), has the method, the failure matrix and the limits.

## Try it without any data

Needs Python 3.12, a C++20 compiler and [uv](https://docs.astral.sh/uv/).

```sh
uv venv -p 3.12 && uv pip install -e ".[dev,bench]" && source .venv/bin/activate
pytest -q
python examples/demo.py demo          # a synthetic capture with two lost messages; both are found
eventbook build demo demo-store       # Parquet tables with a manifest per segment
eventbook verify demo demo-store
```

Then ask for the state of the world at a moment, with nothing that was received later:

```python
from pathlib import Path
from eventbook.dataset import Dataset

now = Dataset(Path("demo-store")).as_of(1_000_000_300_000_000)  # ns since 1970
now.sql("SELECT count(*), max(seq) FROM changes").fetchone()
now.book("11").book.best_bid()  # or BookUnavailable, with the reason
```

## With real data

```sh
eventbook record data/raw --duration 3600    # public market data, no account needed
eventbook quality data/raw                   # JSON report; --engine reference uses the slow book
python bench/reproduce.py data/raw           # every result in the paper, into results/
python bench/mutations.py results/mutations.json
python paper/make.py && latexmk -pdf -cd paper/eventbook.tex
```

Captured data are not part of this repository: the venues' terms do not clearly allow
redistribution. `results/` holds the derived numbers behind the paper. Your own capture will give
other numbers. Check the venues' terms before you use their data.

## How it works

| Part | What it does |
|---|---|
| `rawlog.py` | Append-only log of the exact bytes received. CRC per record, sealed segments, recovery after a crash. |
| `recorder.py` | Websocket streams and REST polling into the log. Gaps and errors are records too. |
| `normalize.py` | Pure function from bytes to typed events. Integer prices, unknown input is quarantined and counted. |
| `refbook.py`, `venuehash.py` | Slow, obvious order book and venue checksum: the reference for everything fast. |
| `cpp/`, `fastbook.py` | One slot per price tick and a hierarchical bitset; JSON rendering and SHA-1. |
| `quality.py` | Replays a capture and checks every book state against the venue's best prices and hash. |
| `store.py`, `dataset.py` | Idempotent Parquet builds with input, code and output hashes; reads as of a time. |
| `bench/` | Fault-detection experiment ([rule fixed beforehand](docs/detection-rule.md)), speed, planted errors. |

## Limits

- The sample is short: one evening. It tests the software, not how reliable the feed usually is.
- A matching hash proves that the book equals the venue's *published* book, not that a quote could have been
  traded. The venue has marked the hash as deprecated.
- Process death is tested at every disk operation; power loss is argued, not tested.
- Kalshi books are polled and carry no checksum.

MIT licence.
