"""What the venue's listing says about each token of a capture: its market, event and topic."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from eventbook import rawlog
from eventbook.rawlog import Kind, Source


@dataclass(frozen=True, slots=True)
class Listed:
    market: str
    event: str
    tag: str  # the first one it was listed under: one event can have several
    question: str
    active: bool


def read(directory: Path) -> dict[str, Listed]:
    """By token, as first listed."""
    found: dict[str, Listed] = {}
    for record in rawlog.iter_records(directory):
        if record.kind != Kind.REST or record.source != Source.POLYMARKET_REST:
            continue
        head, _, body = record.payload.partition(b"\n")
        request = json.loads(head)
        address = urlsplit(request["url"])
        if request["status"] != 200 or not address.path.endswith("/events"):
            continue
        (tag,) = parse_qs(address.query)["tag_slug"]
        for event in json.loads(body):
            for market in event.get("markets") or []:
                for token in json.loads(market.get("clobTokenIds") or "[]"):
                    listed = Listed(
                        market["conditionId"], str(event["id"]), tag, market["question"],
                        bool(market["active"]),
                    )  # fmt: skip
                    found.setdefault(token, listed)
    return found
