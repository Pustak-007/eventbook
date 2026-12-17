# eventbook

[![ci](https://github.com/Pustak-007/eventbook/actions/workflows/ci.yml/badge.svg)](https://github.com/Pustak-007/eventbook/actions/workflows/ci.yml)

Crash-safe capture, validation and point-in-time replay of prediction-market order books
(Polymarket and Kalshi), in Python and C++20.

**Question.** A trading study rebuilds an order book from a snapshot and a stream of changes. How far
can that book be trusted, and what evidence would prove it?

<!-- results: written by paper/make.py -->
**Answer.** In 87 minutes of live data, every rebuilt book had the venue's best bid and ask (1,959,828 checks) and the venue's hash of all its levels (1,959,752 checks). These are two books per message, each the mirror image of the other, in 979,914 messages. That would be weak evidence if the checks could not see errors, so this project also damages books on purpose and counts what each check notices. After **one lost message**, of 3,000 wrong books:

- Comparing the **best bid and ask** ever notices 6.5% (95% interval 2.4% to 11.6%).
- Comparing the **YES book with the NO book** notices 2.6%: the venue sends both outcomes in one message, so a loss damages both alike.
- The venue's **hash of the whole book** notices 81.7%. Nearly all the others were repaired by the next message before any hash could show them, after a median of 0.15 seconds.
- **Sequence numbers** notice 99.7%, but they cannot see an error that the consumer makes, and they prove nothing across a restart of the venue's numbering.

For errors made by the consumer it is the other way round: the hash notices nearly all of them at once, the best prices 14.0% of the levels that should have been removed, and never a wrong size. So use the sequence numbers *and* the hash.

With a C++ book the whole check runs 4.9 times faster than with the plain Python reference it is tested against, at about 49,100 level changes per second on an Apple M3, and writes an identical report. 159 tests; 22 of 22 errors planted in the code are caught.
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

A book is refused after a lost connection, a hole in the sequence numbers, a restart of the venue's
numbering, or while nothing was recorded. The store does not hold the venue's hashes, so it cannot
know of errors that only a hash shows: `BookAt.unproven_joins` says how many places that concerns,
and `eventbook quality` on the raw log checks them.

## With real data

```sh
eventbook record data/raw --duration 3600    # public market data, no account needed
eventbook quality data/raw                   # JSON report; --engine reference uses the slow book
python bench/reproduce.py data/raw           # the experiments of the paper, into results/
python bench/mutations.py results/mutations.json
```

`results/` in this repository holds the numbers of the capture that the paper describes. From them,
`python paper/make.py && latexmk -pdf -cd paper/eventbook.tex` builds the paper. Its sentences are
about that one capture, so with results of another capture the script stops and says which sentence
would be false.

Captured data are not part of this repository, because the venues' terms do not clearly allow
redistribution. Check those terms before you use their data.

## How it works

| Part | What it does |
|---|---|
| `rawlog.py` | Append-only log of the exact bytes received. CRC per record, sealed segments, recovery after a crash. |
| `recorder.py` | Websocket streams and REST polling into the log. Gaps and errors are records too. |
| `normalize.py` | Pure function from bytes to typed events. Integer prices, unknown input is quarantined and counted. |
| `refbook.py`, `venuehash.py` | Slow, obvious order book and venue checksum: the reference for everything fast. |
| `cpp/`, `fastbook.py` | C++ book: one slot per price tick and a hierarchical bitset; writes the JSON that is hashed. |
| `quality.py` | Replays a capture and checks every book state against the venue's best prices and hash. |
| `store.py`, `dataset.py` | Idempotent Parquet builds with input, code and output hashes; reads as of a time. |
| `bench/` | Fault-detection experiment ([rule fixed beforehand](docs/detection-rule.md)), speed, planted errors. |

## Limits

- The sample is short: one evening. It tests the software, not how reliable the feed usually is.
- A matching hash proves that the book equals the venue's *published* book, not that a quote could have been
  traded. The venue has marked the hash as deprecated.
- Death of the process is tested at every step that changes the disk, for the raw log and for the
  store. Power loss is argued, not tested.
- Kalshi books are polled and carry no checksum.

MIT licence.
