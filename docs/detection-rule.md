# Rule for the fault-detection experiment

Committed before the code of the experiment and before its first run on a capture. Changes and
corrections made later are listed at the end, with the reason. (The history of this repository was
edited once before publication, to take captured messages out of two old versions of a test. Dates,
order and messages of the commits are the original ones.)

**Question.** A consumer rebuilds a book and something goes wrong. Which check notices, and after how
many messages? The checks compared are the ones a consumer of this feed could use: the venue's
sequence numbers, the venue's best bid and ask, and the venue's hash of the whole book.

**Method.** Replay a real capture with the checker. Its book, confirmed by the venue's hash after
every message, is the truth. At a sampled message, start a second book ("twin") from the truth, apply
one fault to the twin, then feed the twin every later message for that asset and run each check on it.

**Faults.**

| Name | What happens to the twin | Sampled from |
|---|---|---|
| lost message | the sampled message is never applied | all eligible messages |
| lost minute | no message or snapshot of the asset is applied for 60 s from the sampled one | all eligible messages |
| ignored removal | one level that the message removes stays in the book | messages that remove a level |
| wrong size | one level that the message sets is stored one share too large | messages that set a level |

**Eligible.** One asset in one `price_change` message, after a snapshot of that asset in the same
recorder run, with a sequence number, and at least 10 minutes before the end of that run (so that
the observation window is never cut short by the end of the data).

**Sample.** 3,000 sites per fault, uniformly without replacement, seed 20261217. Uniform over messages
favours busy markets, so the same shares are also given with every market weighted equally.

**End of observation.** The first of: the best-price check notices; the twin equals the truth again
(a later message overwrote the error); the venue sends a snapshot, which replaces the book; 10 minutes
have passed since the fault.

**Reported, per fault.**
- How many faults changed nothing (twin equal to the truth at its first check). They are left out below.
- For each check, the share of wrong books it notices at the first message after the fault was made
  (for "ignored removal" and "wrong size" that is the damaged message itself), within 10, within 100,
  and before the end of observation.
- What ended the observation when the best-price check never noticed, and for how long the book was
  wrong.
- 95% intervals from 2,000 bootstrap resamples of markets, because errors in one market are alike.

**Expected beforehand.** The hash notices everything at the first check, because any difference changes
it; this mostly tests the code. Sequence numbers notice every loss at the next message and no error
made by the consumer. A wrong size can never move the best price unless the level itself matters, so the
best-price check should miss nearly all of them. How often it misses the other faults is not known.

## After the first run
The rule was run on the first 8, 9 and 13 segments of the same capture, as it grew. It did not change,
and the paper reports the last run. Share of wrong books that the best-price check ever noticed:

| Segments | lost message | lost minute | ignored removal | wrong size |
|---|---|---|---|---|
| 8 | 7.4% | 18.5% | 13.5% | 0% |
| 9 | 7.0% | 18.2% | 13.8% | 0% |
| 13 (reported) | 7.9% | 18.7% | 14.0% | 0% |

One expectation was wrong: the hash did not notice everything. When the venue empties a book, apparently
at resolution, it sends a blank hash, so a level wrongly left in such a book is seen by the best-price
check only.

## Addition: comparing YES with NO
Written and committed on 2026-12-18 before it was coded or run. The first version of the paper only
argued from the message format that this comparison cannot see a lost message. This tests it.

**Check.** After every websocket frame that touches a market, compare the consumer's YES book with the
mirror image of its NO book, at every level: a YES bid at p is a NO offer at 1 - p.

**Method.** The same faults at the same sampled messages as above, but with both books of the market.
A lost message or minute is lost for both outcomes, because the venue sends both in one message. An
ignored removal or a wrong size damages the sampled outcome's book only; the other stays right. Both
books then receive every later change and snapshot.

**End of observation.** The first of: the two books disagree (noticed); both equal the truth; 10
minutes have passed. A snapshot replaces one outcome's book and not the other's, so it does not end the
observation by itself. Notices that come with a snapshot are counted separately.

**Reported, per fault.** Faults that changed nothing, as above; wrong pairs; the share noticed, with the
same bootstrap over markets; how many of the notices came with a snapshot.

**Expected beforehand.** No lost message or minute is noticed unless a snapshot repairs one of the two
books first. Every error in one book only is noticed at once. An error that the consumer makes in both
books alike would be invisible again; that follows from the definition and is not run.

## Corrections after a review (2026-12-18, results known)
1. **"Changed nothing" was wrong.** The rule leaves out twins that equal the truth at their first
   check and calls them faults that changed nothing. In nearly every such case the book *was* wrong,
   and the very next message repaired it before any check of its state could run. Only sequence
   numbers can show such a loss. The shares defined above are still reported, now as shares of the
   books that were *still wrong when the next message arrived*, and beside them the shares of all
   books that were wrong at any time. This lowers the share of the hash after a lost message.
2. **Intervals resample events, not markets.** Markets of one event move together. This makes the
   intervals wider. Those over markets are in `results/detection.json` too.
3. **"Every market weighted equally"** means every sampled market with a wrong book. Quiet markets
   are rarely sampled, so it is not an average over all markets.
4. Some cells follow from the definitions and are not findings: a wrong size always changes the hash
   and never the best price, and sequence numbers cannot see an error of the consumer. The tables mark
   them, and shares of different faults are no longer added up.
