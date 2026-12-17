"""Turns results/*.json into everything the paper and README take from them.

    python paper/make.py

Writes paper/results.tex (one LaTeX macro per number), paper/tables/*.tex and paper/figures/*.
No result is typed by hand. Sentences that say "all" or "none" are backed by ``require``: if new
data contradicts one, this script stops and the sentence has to be rewritten.
"""

from __future__ import annotations

import json
import statistics
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = Path(__file__).parent
ROOT = HERE.parent
INK, MUTED, GRID = "#191919", "#666666", "#e3e3e3"
BLUE, ORANGE, AQUA, YELLOW = "#257de0", "#f47230", "#00b894", "#f2a600"
CHECKS = {"sequence": BLUE, "best price": ORANGE, "mirror": YELLOW, "hash": AQUA}
NAMES = {
    "sequence": "sequence numbers",
    "best price": "best bid and ask",
    "mirror": "YES against NO",
    "hash": "book hash",
}

REPAIRED = "repaired by the next message"

macros: dict[str, str] = {}


def load(name: str) -> Any:
    return json.loads((ROOT / "results" / name).read_text())


def require(holds: bool, claim: str) -> None:
    if not holds:
        raise SystemExit(
            f"the paper says something that these results do not support: {claim}.\n"
            "Its text describes one capture. For another one, read results/*.json instead."
        )


def put(name: str, value: str | int) -> None:
    if not name.isalpha() or name in macros:
        raise ValueError(f"bad or repeated macro name: {name}")
    macros[name] = f"{value:,}".replace(",", "{,}") if isinstance(value, int) else value


def percent(share: float, digits: int = 1) -> str:
    """Never shows 100% for less than all, or 0% for more than none."""
    text = f"{100 * share:.{digits}f}"
    while digits < 4 and ((share < 1 and float(text) == 100) or (share > 0 and float(text) == 0)):
        digits += 1
        text = f"{100 * share:.{digits}f}"
    return (str(round(100 * share)) if share in (0, 1) else text) + r"\%"


def clock(ns: int) -> str:
    return datetime.fromtimestamp(ns / 1e9, UTC).strftime("%H:%M")


def table(name: str, rows: list[list[str]]) -> None:
    (HERE / "tables").mkdir(exist_ok=True)
    body = "".join(" & ".join(row) + r" \\" + "\n" for row in rows)
    (HERE / "tables" / f"{name}.tex").write_text(body)


# -- numbers --------------------------------------------------------------------------------------


def quality(q: dict[str, Any]) -> None:
    c, runs = q["counts"], q["runs"]
    start, end = runs[0]["first_wall_ns"], runs[-1]["last_wall_ns"]
    put("captureDate", f"{datetime.fromtimestamp(start / 1e9, UTC):%-d %B %Y}")
    put("captureFrom", clock(start))
    put("captureTo", clock(end))
    put("captureMinutes", round((end - start) / 60e9))
    put("segments", c["segments"])
    put("recorderRuns", len(runs))
    put("frames", c["records_frame"])
    put("rawMB", round(c["raw_bytes"] / 1e6))
    put("storedMB", round(c["stored_bytes"] / 1e6))
    put("assetsSubscribed", q["subscribed_assets"])
    put("assetsSilent", q["subscribed_without_snapshot"])
    put("assetsWithBook", q["subscribed_assets"] - q["subscribed_without_snapshot"])
    put("changes", c["changes"])
    put("bookStates", c["book_states"])
    put("bestChecked", c["best_checked"])
    put("hashRebuilt", c["hash_checked"] - c["hash_checked_on_snapshots"])
    put("hashSnapshots", c["hash_checked_on_snapshots"])
    put("hashSearched", c["hash_matches_after_last_trade_search"])
    put("blankBooks", q["assets_with_blank_hash"])
    require(q["blank_hash_temperature_markets"] == q["blank_hash_markets"], "all on temperature")
    require(q["silent_and_inactive"] == q["subscribed_without_snapshot"], "silent means inactive")
    put("messages", q["schemas"]["price_change"])
    put("sequenceSteps", c["sequence_steps_ok"])
    put("snapshotsNumbered", c["snapshot_equals_rebuilt_book"])
    put("snapshotsFirst", c["snapshots"] - c["snapshot_equals_rebuilt_book"])
    put("joinsFirst", c["joined_after_unnumbered_snapshot"])
    put("joinsEpoch", c["epoch_switches"])
    put("joins", c["joins_confirmed_by_hash"])
    put("mirrorChecked", c["mirror_best_checked"])
    put("mirrorDepth", c["mirror_depth_checked"])
    put("midMessage", c["mid_message_changes"])
    put("midMessageDiffers", c["mid_message_best_differs"])
    put("midMessageShare", percent(c["mid_message_best_differs"] / c["mid_message_changes"]))
    put("trades", c["trades"])
    put("tradeLevels", c["trade_levels_checked"])
    put("tradeLevelsExact", c["trade_levels_exact"])
    put("tradeLevelsOff", c["trade_level_differs"])
    put("tradeWorst", f"{q['trade_level_difference_micro']['max'] / 1e6:g}")
    require(q["trade_level_difference_micro"]["max"] < 10_000, "only dust is left unexplained")
    put("identicalTrades", c["identical_trades"])
    put("equalLevels", c["equal_trade_levels_checked"])
    put("equalLevelsExact", c["equal_trade_levels_exact"])
    put("kalshiBooks", c["kalshi_books"])
    put("kalshiDiffers", c["kalshi_book_vs_listing_differs"])
    for name, quantile in (("lagMedian", "p50"), ("lagHigh", "p99"), ("lagWorst", "max")):
        put(name, q["lag_ms"][quantile])
    put("downMedian", f"{q['book_down_ms']['p50'] / 1000:.0f}")
    require(len(q["epoch_switches"]) == 1, "exactly one restart of the venue's numbering")
    (epoch,) = q["epoch_switches"].values()
    put("epochAssets", epoch["assets"])
    require(epoch["survived"] == epoch["assets"], "every book survived the epoch switch")
    require(epoch["not_from_one"] == 0, "numbers restarted from one")
    put("quietSeconds", f"{q['longest_quiet_s']:.1f}")
    require((end - start) / 60e9 < 120, "under two hours")
    require(c["feed_quiet"] == 1, "one silence of the feed")
    require(c["best_matches"] == c["best_checked"] == c["book_states"], "all best prices match")
    require(c["hash_matches"] == c["hash_checked"], "all hashes match")
    require(c["joins_confirmed_by_hash"] == c["joined_after_unnumbered_snapshot"]
            + c["epoch_switches"], "every join was confirmed by a hash")  # fmt: skip
    require(q["schemas"]["price_change"] == c["mirror_best_checked"],
            "every price_change message carries both outcomes")  # fmt: skip
    require(c["trade_levels_checked"] - c["trade_levels_exact"] == c["trade_level_differs"], "sum")
    for name in (
        "sequence_gap", "duplicate_or_late_change", "crossed", "quarantined", "unknown_schema",
        "hash_mismatch", "best_mismatch", "mirror_best_mismatch", "mirror_depth_mismatch",
        "snapshot_differs_from_rebuilt_book", "stale_snapshot", "price_off_grid", "torn_bytes",
        "disconnects_unplanned", "tick_size_changes", "venue_time_went_back", "hash_unchecked",
        "missing_segments", "trade_without_book_change", "removed_unknown_level",
    ):  # fmt: skip
        require(c.get(name, 0) == 0, f"no {name}")


def ever(fault: dict[str, Any], check: str, of: str = "all") -> list[float]:
    """Share of wrong books that a check ever notices, and its interval.

    ``of`` is "all", or "lasting" for the books that the next message did not repair.
    """
    if check == "mirror":
        return fault["yes_against_no"][f"of_{of}"]["share"]
    if of == "all":
        return fault["noticed_of_all"][check]["share"]
    return fault["noticed"][check]["ever"]["share"]


# Cells that follow from what the fault is. A level that is there cannot move the best price, an error
# of the consumer cannot change the venue's numbers, and an error in one book breaks the mirror.
DEFINED = {
    ("ignored removal", "sequence"): 0, ("wrong size", "sequence"): 0,
    ("wrong size", "best price"): 0,
    ("ignored removal", "mirror"): 1, ("wrong size", "mirror"): 1,
}  # fmt: skip


def detection(d: dict[str, Any]) -> None:
    put("sitesPerFault", next(iter(d["faults"].values()))["sites"])
    put("eligible", d["eligible"]["lost message"])
    put("eligibleMarkets", d["eligible_markets"])
    put("eligibleEvents", d["eligible_events"])
    for tag, share in d["messages_by_tag"].items():
        put("tag" + "".join(word.capitalize() for word in tag.split("-")), percent(share))
    rows, ends = [], []
    for fault, f in d["faults"].items():
        key = "".join(word.capitalize() for word in fault.split())
        put(f"damaged{key}", f["damaged"])
        put(f"lasting{key}", f["wrong_books"])
        put(f"markets{key}", f["markets"])
        put(f"events{key}", f["events"])
        put(f"unchecked{key}", f["outcomes"].get("no later message", 0))
        put(f"nothing{key}", f["outcomes"].get("changed nothing", 0))
        put(f"repaired{key}", f["endings"].get(REPAIRED, 0))

        def cells(of: str, fault: str = fault, f: dict[str, Any] = f) -> list[str]:
            out = []
            for check in CHECKS:
                share, low, high = ever(f, check, of)
                text = percent(share)
                if (fault, check) in DEFINED:
                    require(share == DEFINED[fault, check], f"{fault}, {check} is by definition")
                    text += r"\rlap{$^\dagger$}"
                elif 0.001 < share < 0.999:
                    text += rf" {{\scriptsize [{100 * low:.1f}, {100 * high:.1f}]}}"
                out.append(text)
            return out

        rows.append([fault, macro_int(f["damaged"]), *cells("all")])
        if fault.startswith("lost"):
            rows.append([r"\quad not repaired at once", macro_int(f["wrong_books"]),
                         *cells("lasting")])  # fmt: skip
            fixed = f["repaired_at_once_seconds"]
            put(f"repairedMedian{key}", f"{fixed['p50']:.2g}")
            put(f"repairedHigh{key}", f"{fixed['p90']:.2g}")
        else:
            require(f["damaged"] == f["wrong_books"] == f["sites"], "checked at once")
        for check, name in (("sequence", "seq"), ("best price", "best"), ("mirror", "mirror"),
                            ("hash", "hash")):  # fmt: skip
            for of in ("all", "lasting"):
                share, low, high = ever(f, check, of)
                put(f"{name}{of.capitalize()}{key}", percent(share))
                put(
                    f"{name}{of.capitalize()}Range{key}",
                    f"{100 * low:.1f}\\% to {100 * high:.1f}\\%",
                )
        mirror = f["yes_against_no"]
        if fault.startswith("lost"):
            require(mirror["noticed"] == mirror["noticed_with_a_snapshot"],
                    "YES against NO notices a loss only when a snapshot repairs one book")  # fmt: skip
        else:
            require(mirror["noticed_at_once"] == f["wrong_books"],
                    "YES against NO notices every error in one book at once")  # fmt: skip
        best = f["noticed"]["best price"]
        put(f"bestFirst{key}", percent(best["1"]["share"][0]))
        put(f"bestEqual{key}", percent(best["ever"]["markets_equal"][0]))
        unseen = f["unnoticed_by_best_price_wrong_seconds"]
        put(f"unseenMedian{key}", f"{unseen['p50']:.0f}")
        shown = ("noticed", REPAIRED, "overwritten", "replaced by a snapshot", "time over")
        require(sum(f["endings"].get(k, 0) for k in shown) == f["damaged"], "every ending is shown")
        ends.append([fault, *(percent(f["endings"].get(k, 0) / f["damaged"]) for k in shown),
                     f"{unseen['p50']:.0f}", f"{unseen['p90']:.0f}"])  # fmt: skip
        require(f["noticed"]["hash"]["1"]["share"] == f["noticed"]["hash"]["ever"]["share"],
                "the hash notices at the first message or not at all")  # fmt: skip
    missed = {fault: f["missed_by_hash"] for fault, f in d["faults"].items()}
    require(all(m["n"] == m["blank_hash"] == m["noticed_by_best_price"] for m in missed.values()),
            "the hash misses only where it is blank, and the best price sees those")  # fmt: skip
    require(all(m["n"] == 0 for fault, m in missed.items() if fault != "ignored removal"),
            "only leftover levels are missed")  # fmt: skip
    put("hashMissed", missed["ignored removal"]["n"])
    table("detection", rows)
    table("endings", ends)


def macro_int(value: int) -> str:
    return f"{value:,}".replace(",", "{,}")


def spread(values: list[float], digits: int = 1) -> str:
    """Median, with the range of all runs."""
    low, high = min(values), max(values)
    middle = f"{statistics.median(values):,.{digits}f}"
    text = rf"{middle} {{\footnotesize ({low:,.{digits}f}--{high:,.{digits}f})}}"
    return text.replace(",", "{,}")


def speed(s: dict[str, Any]) -> None:
    m, runs = s["machine"], s["runs"]
    put("cpu", m["cpu"])
    put("cpuCores", m["cores"])
    put("memoryGB", round(m["memory_bytes"] / 2**30))
    put("python", m["python"])
    put("compiler", m["compiler"].split(" (")[0])
    put("pyarrow", m["packages"]["pyarrow"])
    put("repeats", s["repeats"])
    put("speedSegments", s["input"]["segments"])
    fast, slow = runs["checker fast"], runs["checker reference"]
    put("speedChanges", fast[0]["changes"])
    put("speedHashes", fast[0]["hash_checked"])
    require(all(r["hash_matches"] == r["hash_checked"] for r in fast + slow), "hashes match")
    require(len({r["report_sha256"] for r in fast + slow}) == 1, "identical reports")

    def mid(job: str, *path: str) -> float:
        values = []
        for r in runs[job]:
            for step in path:
                r = r[step]
            values.append(r)
        return statistics.median(values)

    rate_fast = fast[0]["changes"] / mid("checker fast", "seconds")
    rate_slow = slow[0]["changes"] / mid("checker reference", "seconds")
    put("rateFast", int(round(rate_fast, -2)))
    put("rateSlow", int(round(rate_slow, -1)))
    put("checkerSpeedup", f"{rate_fast / rate_slow:.1f}")
    put("parseSeconds", f"{mid('stages', 'normalize_seconds'):.1f}")
    put("readSeconds", f"{mid('stages', 'read_seconds'):.1f}")
    put("checkerSeconds", f"{mid('checker fast', 'seconds'):.1f}")
    put("parseShare", percent(
        mid("stages", "normalize_seconds") / mid("checker fast", "seconds"), 0))  # fmt: skip
    put("bookMessages", runs["book fast"][0]["messages"])
    put("bookLevels", f"{runs['book fast'][0]['mean_levels_at_end']:.0f}")
    put("clockStep", f"{runs['book fast'][0]['clock_overhead_ns']:.0f}")
    for part in ("update", "hash"):
        ratio = mid("book reference", part, "mean_ns") / mid("book fast", part, "mean_ns")
        put(f"{part}Speedup", f"{ratio:.1f}")
    put("hashFast", f"{mid('book fast', 'hash', 'mean_ns') / 1000:.1f}")
    put("hashQuick", f"{mid('book quick', 'hash', 'mean_ns') / 1000:.1f}")
    ratio = mid("book quick", "hash", "mean_ns") / mid("book fast", "hash", "mean_ns")
    put("hashSpeedupQuick", f"{ratio:.1f}")

    def both(job: str, get: Any, digits: int) -> list[str]:
        return [spread([get(r) for r in runs[f"{job} {engine}"]], digits)
                for engine in ("reference", "fast")]  # fmt: skip

    rows = []
    for part, what in (("update", "Update and best prices"), ("hash", "Hash of the whole book")):
        for stat, name in (("mean_ns", "mean"), ("p50_ns", "p50"), ("p99_ns", "p99")):
            rows.append([f"{what}, {name}", r"$\mu$s",
                         *both("book", lambda r, p=part, k=stat: r[p][k] / 1000, 2)])  # fmt: skip
    rows.append(["Whole checker", "s", *both("checker", lambda r: r["seconds"], 1)])
    rows.append(["Whole checker, level changes", "1/s",
                 *both("checker", lambda r: r["changes"] / r["seconds"], 0)])  # fmt: skip
    rows.append(
        ["Whole checker, peak memory", "MB", *both("checker", lambda r: r["peak_bytes"] / 1e6, 0)]
    )
    table("speed", rows)
    store = runs["store"]
    put("storeSeconds", f"{mid('store', 'seconds'):.1f}")
    put("storePeak", round(mid("store", "peak_bytes") / 1e6))
    put("storeMB", f"{store[0]['parquet_bytes'] / 1e6:.0f}")
    put("storeRawMB", f"{fast[0]['raw_bytes'] / 1e6:.0f}")
    put("storeFiles", store[0]["files"])
    require(len({r["sha256"] for r in store}) == 1, "equal bytes from every build")


def tests(t: dict[str, Any], mutations: list[dict[str, Any]]) -> None:
    require(set(t["outcome"].values()) <= {"passed", "skipped"}, "all tests pass")
    put("testFunctions", len(t["outcome"]))
    put("testCases", t["cases"])
    rows, group = [], ""
    failures = json.loads((ROOT / "bench" / "failures.json").read_text())
    for f in failures:
        for name in f["tests"]:
            require(t["outcome"].get(name) == "passed", f"{name} passed")
        rows.append([f["group"] if f["group"] != group else "", f["fault"], f["response"]])
        group = f["group"]
    put("failureKinds", len(failures))
    table("failures", rows)
    caught = [m for m in mutations if m["caught"]]
    put("mutations", len(mutations))
    put("mutationsFirst", 21)  # history, not a result: the errors planted in the very first run
    put("mutationsCaught", len(caught))
    require(len(caught) == len(mutations), "every mutation is caught")
    # Breakable after an underscore, or the long names run out of the column.
    names = [m["by"].split("::")[1].split("[")[0].removeprefix("test_") for m in mutations]
    table("mutations", [[m["mutation"], n.replace("_", r"\_\allowbreak ")]
                        for m, n in zip(mutations, names, strict=True)])  # fmt: skip


def readme() -> None:
    """The same numbers as in the paper, between two markers."""
    m = {k: v.replace("{,}", ",").replace("\\", "") for k, v in macros.items()}
    text = f"""
**Answer.** In {m["captureMinutes"]} minutes of live data, every rebuilt book had the venue's best bid and \
ask ({m["bestChecked"]} checks) and the venue's hash of all its levels ({m["hashRebuilt"]} checks). These are two \
books per message, each the mirror image of the other, in {m["messages"]} messages. That would be weak \
evidence if the checks could not see errors, so this project also damages books on purpose and counts \
what each check notices. After **one lost message**, of {m["damagedLostMessage"]} wrong books:

- Comparing the **best bid and ask** ever notices {m["bestAllLostMessage"]} (95% interval {m["bestAllRangeLostMessage"]}).
- Comparing the **YES book with the NO book** notices {m["mirrorAllLostMessage"]}: the venue sends both \
outcomes in one message, so a loss damages both alike.
- The venue's **hash of the whole book** notices {m["hashAllLostMessage"]}. Nearly all the others were repaired by \
the next message before any hash could show them, after a median of {m["repairedMedianLostMessage"]} seconds.
- **Sequence numbers** notice {m["seqAllLostMessage"]}, but they cannot see an error that the consumer makes, and \
they prove nothing across a restart of the venue's numbering.

For errors made by the consumer it is the other way round: the hash notices nearly all of them at once, the \
best prices {m["bestAllIgnoredRemoval"]} of the levels that should have been removed, and never a wrong size. \
So use the sequence numbers *and* the hash.

With a C++ book the whole check runs {m["checkerSpeedup"]} times faster than with the plain Python reference it is \
tested against, at about {m["rateFast"]} level changes per second on an {m["cpu"]}, and writes an identical report. \
{m["testCases"]} tests; {m["mutationsCaught"]} of {m["mutations"]} errors planted in the code are caught.
"""
    path = ROOT / "README.md"
    start, end = "<!-- results: written by paper/make.py -->\n", "<!-- end of results -->"
    before, rest = path.read_text().split(start)
    path.write_text(before + start + text.lstrip("\n") + end + rest.split(end)[1])


# -- figures --------------------------------------------------------------------------------------


def style(axis: Any) -> None:
    axis.spines[["top", "right", "left"]].set_visible(False)
    axis.spines["bottom"].set_color(GRID)
    axis.tick_params(colors=MUTED, length=0)
    axis.set_axisbelow(True)


def save(figure: Any, name: str) -> None:
    (HERE / "figures").mkdir(exist_ok=True)
    figure.savefig(HERE / "figures" / f"{name}.pdf", metadata={"CreationDate": None})
    figure.savefig(HERE / "figures" / f"{name}.png", dpi=200, metadata={"Software": None})
    plt.close(figure)


def figure_detection(d: dict[str, Any]) -> None:
    """One panel per check: share of wrong books it ever notices."""
    faults = list(d["faults"])
    figure, axes = plt.subplots(
        1, len(CHECKS), figsize=(7.0, 1.9), sharey=True, layout="constrained"
    )
    figure.get_layout_engine().set(wspace=0.08)
    for axis, (check, color) in zip(axes, CHECKS.items(), strict=True):
        for row, fault in enumerate(faults):
            share, low, high = ever(d["faults"][fault], check)
            axis.barh(row, 100 * share, height=0.5, color=color)
            inside = share > 0.5
            if 0.001 < share < 0.999:
                axis.plot([100 * low, 100 * high], [row, row], color=INK, lw=1)
            label = percent(share).replace("\\", "")
            x = (
                min(97, 100 * low - 3)
                if inside and share < 0.999
                else 97
                if inside
                else 100 * high + 3
            )
            axis.text(x, row, label, va="center", ha="right" if inside else "left",
                      color="white" if inside and color == BLUE else INK, fontsize=8)  # fmt: skip
        axis.set_xlim(0, 100)
        axis.set_xticks([0, 50, 100], ["0", "50", "100%"])
        axis.set_title(NAMES[check], loc="left", fontsize=9, color=INK)
        axis.grid(axis="x", color=GRID, lw=0.6)
        style(axis)
    axes[0].set_yticks(range(len(faults)), faults, color=INK)
    axes[0].invert_yaxis()
    save(figure, "detection")


def figure_curve(d: dict[str, Any]) -> None:
    """How long the best-price check takes, in messages."""
    figure, axis = plt.subplots(figsize=(5.2, 2.5), layout="constrained")
    colors = dict(zip(d["faults"], (BLUE, ORANGE, AQUA, YELLOW), strict=True))
    for fault, f in d["faults"].items():
        n = [point[0] for point in f["best_price_curve"] if point[0] <= 1000]
        share = [100 * point[1] for point in f["best_price_curve"] if point[0] <= 1000]
        axis.plot(n, share, color=colors[fault], lw=2, solid_capstyle="round", clip_on=False)
        axis.text(1120, max(share[-1], 0.6), fault, va="center", fontsize=8, color=INK)
    axis.set_xscale("log")
    axis.set_xlim(1, 1000)
    axis.set_ylim(0, 30)
    axis.set_xticks([1, 10, 100, 1000], ["1", "10", "100", "1,000"])
    axis.set_yticks([0, 10, 20, 30], ["0", "10", "20", "30%"])
    axis.set_xlabel("messages received after the fault", color=MUTED)
    axis.set_ylabel("wrong books noticed", color=MUTED)
    axis.grid(axis="y", color=GRID, lw=0.6)
    style(axis)
    save(figure, "curve")


def main() -> None:
    plt.rcParams.update({"font.family": "sans-serif", "font.size": 8, "pdf.fonttype": 42})
    d = load("detection.json")
    quality(load("quality.json"))
    detection(d)
    speed(load("speed.json"))
    tests(load("tests.json"), load("mutations.json"))
    lines = [rf"\newcommand{{\{name}}}{{{value}}}" for name, value in sorted(macros.items())]
    head = "% Written by paper/make.py from results/*.json. Do not edit.\n"
    (HERE / "results.tex").write_text(head + "\n".join(lines) + "\n")
    readme()
    figure_detection(d)
    figure_curve(d)
    print(f"{len(macros)} numbers, 2 figures")


if __name__ == "__main__":
    main()
