"""Can the tests fail? Break the code in known ways and see whether they notice.

    python bench/mutations.py results/mutations.json

Each mutation replaces one piece of text in a copy of the repository, installs the copy in a virtual
environment of its own and runs the tests there until the first failure. Needs ``uv``.
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import tempfile
from pathlib import Path

REPOSITORY = Path(__file__).parents[1]

# What breaks, file, old text, new text. The old text has to be there exactly once.
MUTATIONS = [
    ("record checksum not verified", "src/eventbook/rawlog.py",
     "if zlib.crc32(view[offset + RECORD_PREFIX.size : end]) != crc:", "if False:"),
    ("torn manifest line not closed off", "src/eventbook/rawlog.py",
     'torn = handle.read(1) != b"\\n"', "torn = False"),
    ("half-written record left in the log", "src/eventbook/rawlog.py",
     "            self._file.truncate(self._size)\n", ""),
    ("failed background seal kept quiet", "src/eventbook/rawlog.py",
     "self.seal_errors.append((path, error))", "pass"),
    ("drive cache not flushed (macOS)", "src/eventbook/rawlog.py",
     "    if full is not None:", "    if False:"),
    ("price rounded instead of refused", "src/eventbook/normalize.py",
     'if fraction[6:].strip("0"):', "if False:"),
    ("best prices read as valid after every item", "src/eventbook/normalize.py",
     'last[item["asset_id"]] == position,', "True,"),
    ("unparsable message dropped in silence", "src/eventbook/normalize.py",
     'out.events.append(Quarantined(f"{type(error).__name__}: {error}"))\n\n\ndef _levels',
     "pass\n\n\ndef _levels"),
    ("sequence gap ignored", "src/eventbook/quality.py",
     "if event.seq != asset.seq + 1:", "if False:"),
    ("epoch switch trusted without the hash", "src/eventbook/quality.py",
     "asset.needs_hash = asset.switched = True", "asset.switched = True"),
    ("blank hash accepted for a book with orders", "src/eventbook/quality.py",
     "if venue_hash is None and asset.book.is_empty():", "if venue_hash is None:"),
    ("disconnect does not invalidate books", "src/eventbook/quality.py",
     'self._invalidate(self.assets[name], "disconnected", since=self._now_ns)', "pass"),
    ("equal trades counted once", "src/eventbook/quality.py",
     "        self._trades.add(key)\n",
     "            asset.trades.pop()\n        self._trades.add(key)\n"),
    ("output written in place, not renamed", "src/eventbook/store.py",
     "        temporary = final.with_name(final.name + \".tmp\")\n        pq.write_table",
     "        temporary = final\n        pq.write_table"),
    ("outputs not checked before reuse", "src/eventbook/store.py",
     "                and not _intact(store, have)\n", ""),
    ("code version left out of file names", "src/eventbook/store.py",
     "{stem}.{code}.parquet", "{stem}.parquet"),
    ("as-of cut one nanosecond early", "src/eventbook/dataset.py",
     "WHERE received_ns <= {as_of_ns}", "WHERE received_ns < {as_of_ns}"),
    ("book read across a sequence gap", "src/eventbook/dataset.py",
     "if its_seq != seq + 1:", "if False:"),
    ("book read after the recording ended", "src/eventbook/dataset.py",
     "if self.as_of_ns > _last_ns(newest) and", "if False and"),
    ("bitset: upper layers never cleared", "cpp/include/eventbook/bitset.hpp",
     "if ((layer[i / 64] &= ~bit(i)) != 0) return;", "layer[i / 64] &= ~bit(i); return;"),
    ("book: off-grid price rounded", "cpp/include/eventbook/book.hpp",
     "if (price % tick_ != 0) {\n            throw", "if (false) {\n            throw"),
    ("rendering: trailing zero of a size kept", "cpp/include/eventbook/render.hpp",
     "for (; fraction % 10 == 0; fraction /= 10) --places;",
     "for (; fraction % 100 == 0; fraction /= 10) --places;"),
]  # fmt: skip


def run(copy: Path) -> tuple[bool, str]:
    """Whether the tests pass, and the first test that does not."""
    python = copy / ".venv/bin/python"
    subprocess.run(
        ["uv", "pip", "install", "-q", "-p", str(python), "--reinstall-package", "eventbook",
         f"{copy}[dev,bench]"],
        check=True,
    )  # fmt: skip
    done = subprocess.run(
        [str(python), "-m", "pytest", "-x", "-q", "-p", "no:cacheprovider", "tests"],
        cwd=copy, capture_output=True, text=True,
    )  # fmt: skip
    if done.returncode < 0:
        return False, "::the test process crashed"
    failed = [line for line in done.stdout.splitlines() if line.startswith("FAILED")]
    if done.returncode not in (0, 1) or (done.returncode == 1 and not failed):
        raise SystemExit(f"the tests did not run:\n{done.stdout}\n{done.stderr}")
    return done.returncode == 0, failed[0].split(" ")[1] if failed else ""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("output", type=Path)
    arguments = parser.parse_args()
    results = []
    with tempfile.TemporaryDirectory() as folder:
        copy = Path(folder) / "copy"
        listed = subprocess.check_output(
            ["git", "ls-files", "-co", "--exclude-standard"], cwd=REPOSITORY, text=True
        )
        for name in listed.splitlines():
            (copy / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(REPOSITORY / name, copy / name)
        subprocess.run(["uv", "venv", "-q", "-p", "3.12", str(copy / ".venv")], check=True)
        passed, first = run(copy)
        if not passed:
            raise SystemExit(f"the tests fail without any mutation: {first}")
        for what, name, old, new in MUTATIONS:
            path = copy / name
            original = path.read_text()
            if original.count(old) != 1:
                raise SystemExit(f"{name}: expected once, found {original.count(old)}: {old!r}")
            path.write_text(original.replace(old, new))
            passed, first = run(copy)
            path.write_text(original)
            results.append({"mutation": what, "file": name, "caught": not passed, "by": first})
            print("CAUGHT  " if not passed else "SURVIVED", what, first, flush=True)
    arguments.output.write_text(json.dumps(results, indent=1) + "\n")


if __name__ == "__main__":
    main()
