"""Command line entry point."""

from __future__ import annotations

import argparse
import asyncio
import logging
from pathlib import Path

from .recorder import Config, Recorder


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="eventbook")
    commands = parser.add_subparsers(dest="command", required=True)
    record = commands.add_parser("record", help="capture live order books into a raw log")
    record.add_argument("directory", type=Path)
    record.add_argument("--duration", type=float, help="seconds; default is until stopped")
    arguments = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    stats = asyncio.run(Recorder(Config(arguments.directory, duration_s=arguments.duration)).run())
    logging.info("done: frames=%d rest=%d", stats.frames, stats.rest)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
