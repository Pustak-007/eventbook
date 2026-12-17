"""Command line entry point."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
from dataclasses import asdict
from pathlib import Path

from . import store
from .quality import check_directory
from .recorder import Config, LowDisk, Recorder


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="eventbook")
    commands = parser.add_subparsers(dest="command", required=True)
    record = commands.add_parser("record", help="capture live order books into a raw log")
    record.add_argument("directory", type=Path)
    record.add_argument("--duration", type=float, help="seconds; default is until stopped")
    quality = commands.add_parser("quality", help="replay a raw log and report every anomaly")
    quality.add_argument("directory", type=Path)
    quality.add_argument(
        "--engine",
        choices=["fast", "reference"],
        default="fast",
        help="C++ book, or the slow Python one it is tested against",
    )
    build = commands.add_parser("build", help="turn sealed segments into Parquet tables")
    verify = commands.add_parser("verify", help="check that the tables match the raw log")
    for command in (build, verify):
        command.add_argument("directory", type=Path)
        command.add_argument("store", type=Path)
    arguments = parser.parse_args(argv)
    if arguments.command == "quality":
        report = check_directory(arguments.directory, arguments.engine)
        print(json.dumps(report, indent=1, ensure_ascii=False))
        return 0
    if arguments.command == "build":
        result = store.build(arguments.directory, arguments.store)
        print(json.dumps(asdict(result), indent=1))
        return 1 if result.failed else 0
    if arguments.command == "verify":
        problems = store.verify(arguments.directory, arguments.store)
        print("\n".join(problems) or "ok")
        return 1 if problems else 0
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    config = Config(arguments.directory, duration_s=arguments.duration)
    try:
        stats = asyncio.run(Recorder(config).run())
    except LowDisk as error:
        logging.error("%s", error)
        return 3  # lets a supervisor wait instead of restarting at once
    logging.info("done: frames=%d rest=%d", stats.frames, stats.rest)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
