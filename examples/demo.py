"""A small synthetic capture with known damage, and what the checker says about it.

    python examples/demo.py demo

Writes a raw log of a model venue (no real market data) to the folder, then checks it. Afterwards
the same folder works with the command line: ``eventbook quality demo`` and
``eventbook build demo demo-store``.
"""

import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parents[1] / "tests"))

from venue_model import Tape, VenueModel, write_capture

from eventbook.quality import check_directory


def write_demo(directory: Path) -> None:
    venue, tape = VenueModel(seed=7), Tape()
    tape.frame(venue.first_frame())
    for step in range(2_000):
        message = venue.change(count=1 + step % 3)
        if step == 500:
            continue  # one message never arrives
        if step == 600:
            tape.frame([venue.book(asset, numbered=True) for asset in ("11", "22")])
        if step == 1_000:
            venue.restart()  # new epoch, numbers from one, nothing lost
        if step == 1_500:
            venue.change(forced=[("BUY", 3, 77)])  # lost just before a new epoch, so the
            venue.restart()  # sequence numbers cannot show it; only the hash can
        tape.frame(message)
    write_capture(directory, [tape])


def main() -> None:
    directory = Path(sys.argv[1])
    if directory.exists():
        raise SystemExit(f"{directory} exists already")
    write_demo(directory)
    report = check_directory(directory)
    counts = report["counts"]
    for name in ("changes", "best_checked", "best_matches", "hash_checked", "hash_matches",
                 "sequence_gap", "epoch_switches", "hash_mismatch"):  # fmt: skip
        print(f"{name:15} {counts.get(name, 0):6}")
    for name, count in counts.items():
        if name.startswith("changes_skipped"):
            print(f"{name}: {count}")


if __name__ == "__main__":
    main()
