"""Every result in the paper, from one raw capture.

    python bench/reproduce.py RAW [--segments N] [--results results]

The input is frozen first: a folder with links to the first N sealed segments and a manifest that
names only those. A recorder may keep writing to RAW meanwhile, and all results still describe the
same data.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any
from xml.etree import ElementTree

import detection
import listing
import speed

from eventbook import rawlog
from eventbook.quality import Checker

# The speed test repeats everything ten times over, so it uses the first few segments only.
SPEED_SEGMENTS = 4


def freeze(raw: Path, target: Path, count: int | None) -> Path:
    target.mkdir()
    manifest = rawlog.read_manifest(raw)
    names = sorted(manifest)[:count]
    lines = []
    for line in (raw / "manifest.jsonl").read_text().splitlines():
        if any(json.dumps(name) in line for name in names):
            lines.append(line)
    (target / "manifest.jsonl").write_text("\n".join(lines) + "\n")
    for name in names:
        (target / name).symlink_to((raw / name).resolve())
    return target


def identity(raw: Path) -> dict[str, Any]:
    entries = list(rawlog.read_manifest(raw).values())
    joined = "".join(sorted(entry.raw_sha256 for entry in entries))
    return {
        "segments": len(entries),
        "sha256_of_segment_hashes": hashlib.sha256(joined.encode()).hexdigest(),
    }


def quality(raw: Path) -> dict[str, Any]:
    """The report of ``eventbook quality``, and what the listing says about the odd tokens."""
    checker = Checker()
    for entry, records in rawlog.iter_segments(raw):
        checker.segment(entry, records)
    report = checker.report()
    quiet = [case["seconds"] for case in report["examples"].get("feed_quiet", [])]
    report["longest_quiet_s"] = max(quiet, default=0.0)
    # Single cases hold the venue's own values. Their number is enough here.
    report["examples"] = {name: len(cases) for name, cases in report["examples"].items()}
    listed = listing.read(raw)
    silent = checker.subscribed - checker.had_snapshot
    report["silent_and_inactive"] = sum(not listed[token].active for token in silent)
    blank = {listed[token].market: listed[token].question for token in checker.blank_hash}
    report["blank_hash_markets"] = len(blank)
    report["blank_hash_temperature_markets"] = sum("temperature" in q for q in blank.values())
    return report


def tests() -> dict[str, Any]:
    """Runs the test suite. Outcome per test function: parametrised cases count as one."""
    with tempfile.TemporaryDirectory() as folder:
        xml = Path(folder) / "junit.xml"
        subprocess.run(
            [sys.executable, "-m", "pytest", "-q", f"--junitxml={xml}"],
            cwd=Path(__file__).parents[1],
        )
        cases = list(ElementTree.parse(xml).iter("testcase"))
    outcome: dict[str, str] = {}
    for case in cases:
        name = case.attrib["classname"].split(".")[-1] + "::" + case.attrib["name"].split("[")[0]
        kinds = {child.tag for child in case} & {"failure", "error", "skipped"}
        if kinds or name not in outcome:
            outcome[name] = kinds.pop() if kinds else "passed"
    return {"cases": len(cases), "outcome": outcome}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("raw", type=Path)
    parser.add_argument("--segments", type=int, help="default: all that are sealed now")
    parser.add_argument("--results", type=Path, default=Path("results"))
    parser.add_argument("--repeats", type=int, default=speed.REPEATS)
    arguments = parser.parse_args()
    arguments.results.mkdir(parents=True, exist_ok=True)

    def write(name: str, value: dict[str, Any]) -> None:
        (arguments.results / name).write_text(json.dumps(value, indent=1) + "\n")
        print("wrote", arguments.results / name, flush=True)

    write("tests.json", tests())
    with tempfile.TemporaryDirectory() as folder:
        everything = freeze(arguments.raw, Path(folder) / "all", arguments.segments)
        first = freeze(arguments.raw, Path(folder) / "first", SPEED_SEGMENTS)
        write("quality.json", {"input": identity(everything), **quality(everything)})
        write("detection.json", detection.run(everything))
        write("speed.json", {"input": identity(first), **speed.run(first, arguments.repeats)})


if __name__ == "__main__":
    main()
