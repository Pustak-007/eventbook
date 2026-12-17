"""Live capture: websocket streams plus REST polling into one raw log.

The recorder does as little as possible. It timestamps bytes and stores them; it does not parse
market data. The only parsing is of metadata, to decide what to subscribe to.
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import json
import logging
import random
import secrets
import shutil
import signal
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

import httpx
import websockets

from . import rawlog
from .rawlog import Kind, Source

log = logging.getLogger("eventbook.recorder")

GAMMA = "https://gamma-api.polymarket.com"
CLOB_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
KALSHI = "https://api.elections.kalshi.com/trade-api/v2"


@dataclass(frozen=True)
class Config:
    directory: Path
    polymarket_tags: tuple[str, ...] = ("geopolitics", "weather", "natural-disasters", "earthquakes")
    polymarket_max_events: int = 60
    polymarket_max_tokens: int = 600
    tokens_per_connection: int = 150
    kalshi_series: tuple[str, ...] = (
        "KXBIGGESTQUAKE",
        "KXBIGGESTQUAKEMONTH",
        "KXBIGGESTQUAKEY",
        "KXTORNADO",
    )
    kalshi_poll_s: float = 60.0
    universe_refresh_s: float = 1800.0
    ping_s: float = 10.0
    silence_s: float = 30.0
    min_free_bytes: int = 8 * 1024**3
    duration_s: float | None = None


@dataclass
class Stats:
    frames: int = 0
    frame_bytes: int = 0
    rest: int = 0
    rest_errors: int = 0
    connects: int = 0
    disconnects: int = 0
    tokens: set[str] = field(default_factory=set)


def rest_payload(url: str, status: int, sent_wall_ns: int, body: bytes) -> bytes:
    """One JSON header line, then the body verbatim. Knowing when a poll was *sent* bounds its age."""
    head = json.dumps({"url": url, "status": status, "sent_wall_ns": sent_wall_ns}, sort_keys=True)
    return head.encode() + b"\n" + body


def backoff(attempt: int, *, base: float = 0.5, cap: float = 60.0) -> float:
    """Full-jitter exponential backoff, so many connections do not retry in lockstep."""
    return random.uniform(0.0, min(cap, base * 2**attempt))


class Recorder:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.stats = Stats()
        self._stop = asyncio.Event()
        self._sealer = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sealer")
        self._tasks: set[asyncio.Task] = set()
        self._next_connection = 0

    # -- life cycle ---------------------------------------------------------------------------

    async def run(self) -> Stats:
        directory = self.config.directory
        directory.mkdir(parents=True, exist_ok=True)
        with open(directory / "LOCK", "w") as lock:
            # Two writers in one directory would break recovery, so refuse to start a second one.
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            for entry in rawlog.recover(directory):
                log.warning("recovered %s: %d records, %d torn bytes",
                            entry.name, entry.records, entry.torn_bytes)
            self._writer = rawlog.SegmentWriter(
                directory, secrets.randbits(64), submit=self._sealer.submit
            )
            loop = asyncio.get_running_loop()
            for name in (signal.SIGINT, signal.SIGTERM):
                with contextlib.suppress(NotImplementedError, RuntimeError):
                    loop.add_signal_handler(name, self._stop.set)
            try:
                async with httpx.AsyncClient(timeout=30.0, follow_redirects=True) as client:
                    self._spawn(self._universe_loop(client))
                    self._spawn(self._kalshi_loop(client))
                    self._spawn(self._watchdog())
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(self._stop.wait(), self.config.duration_s)
                    for task in list(self._tasks):
                        task.cancel()
                    await asyncio.gather(*self._tasks, return_exceptions=True)
            finally:
                self._writer.close()
                self._sealer.shutdown(wait=True)
        return self.stats

    def _spawn(self, coroutine) -> None:
        task = asyncio.create_task(coroutine)
        self._tasks.add(task)

        def finished(done: asyncio.Task) -> None:
            self._tasks.discard(done)
            if not done.cancelled() and done.exception() is not None:
                # A silently dead task would look like a quiet market. Stop loudly instead.
                log.error("task failed, stopping", exc_info=done.exception())
                self._stop.set()

        task.add_done_callback(finished)

    def _note(self, kind: Kind, **payload: object) -> None:
        self._writer.append(kind, Source.RECORDER, json.dumps(payload, sort_keys=True).encode())

    async def _watchdog(self) -> None:
        while True:
            free = shutil.disk_usage(self.config.directory).free
            s = self.stats
            log.info("frames=%d bytes=%d rest=%d rest_errors=%d tokens=%d disconnects=%d free_gb=%.1f",
                     s.frames, s.frame_bytes, s.rest, s.rest_errors, len(s.tokens), s.disconnects,
                     free / 1e9)
            if free < self.config.min_free_bytes:
                self._note(Kind.NOTE, event="stopped", reason="low disk", free_bytes=free)
                log.error("low disk, stopping")
                self._stop.set()
                return
            await asyncio.sleep(60)

    # -- REST ---------------------------------------------------------------------------------

    async def _get(
        self, client: httpx.AsyncClient, source: Source, url: str, params: dict | None = None,
        attempts: int = 4,
    ) -> object | None:
        """GET, store the verbatim body (also of failures), return parsed JSON or ``None``."""
        for attempt in range(attempts):
            sent = time.time_ns()
            try:
                response = await client.get(url, params=params)
            except httpx.HTTPError as error:
                self.stats.rest_errors += 1
                self._note(Kind.NOTE, event="rest_error", url=url, error=repr(error))
            else:
                self._writer.append(Kind.REST, source, rest_payload(
                    str(response.url), response.status_code, sent, response.content))
                self.stats.rest += 1
                if response.status_code == 200:
                    try:
                        return response.json()
                    except json.JSONDecodeError:
                        pass
                self.stats.rest_errors += 1
                if 400 <= response.status_code < 500 and response.status_code != 429:
                    return None  # retrying a client error cannot help
            await asyncio.sleep(backoff(attempt, base=1.0))
        return None

    async def _universe_loop(self, client: httpx.AsyncClient) -> None:
        while True:
            fresh = [t for t in await self._polymarket_tokens(client) if t not in self.stats.tokens]
            fresh = fresh[: max(0, self.config.polymarket_max_tokens - len(self.stats.tokens))]
            self.stats.tokens.update(fresh)
            size = self.config.tokens_per_connection
            for start in range(0, len(fresh), size):
                self._spawn(self._stream(self._next_connection, fresh[start : start + size]))
                self._next_connection += 1
            await asyncio.sleep(self.config.universe_refresh_s)

    async def _polymarket_tokens(self, client: httpx.AsyncClient) -> list[str]:
        tokens: list[str] = []
        for tag in self.config.polymarket_tags:
            events = await self._get(client, Source.POLYMARKET_REST, f"{GAMMA}/events", {
                "tag_slug": tag, "closed": "false", "order": "volume24hr", "ascending": "false",
                "limit": self.config.polymarket_max_events})
            for event in events if isinstance(events, list) else []:
                for market in event.get("markets", []):
                    if market.get("closed") or not market.get("enableOrderBook"):
                        continue
                    with contextlib.suppress(ValueError, TypeError):
                        tokens.extend(json.loads(market["clobTokenIds"]))
        return list(dict.fromkeys(tokens))

    async def _kalshi_loop(self, client: httpx.AsyncClient) -> None:
        while True:
            started = time.monotonic()
            for series in self.config.kalshi_series:
                page = await self._get(client, Source.KALSHI_REST, f"{KALSHI}/markets", {
                    "series_ticker": series, "status": "open", "limit": 200})
                for market in (page or {}).get("markets", []):
                    await self._get(client, Source.KALSHI_REST,
                                    f"{KALSHI}/markets/{market['ticker']}/orderbook")
                    await asyncio.sleep(0.12)  # about 8 requests/s at most
            await asyncio.sleep(max(1.0, self.config.kalshi_poll_s - (time.monotonic() - started)))

    # -- websocket ----------------------------------------------------------------------------

    async def _stream(self, connection: int, tokens: list[str]) -> None:
        attempt = 0
        while True:
            reason = "unknown"
            opened = time.monotonic()
            try:
                async with websockets.connect(CLOB_WS, max_size=None, ping_interval=None) as socket:
                    await socket.send(json.dumps({"assets_ids": tokens, "type": "market"}))
                    self.stats.connects += 1
                    self._note(Kind.CONNECT, connection=connection, assets_ids=tokens)
                    pinger = asyncio.create_task(self._ping(socket))
                    try:
                        while True:
                            frame = await asyncio.wait_for(socket.recv(), self.config.silence_s)
                            data = frame.encode() if isinstance(frame, str) else frame
                            if data == b"PONG":
                                continue
                            self._writer.append(Kind.FRAME, Source.POLYMARKET_WS, data)
                            self.stats.frames += 1
                            self.stats.frame_bytes += len(data)
                    finally:
                        pinger.cancel()
            except asyncio.CancelledError:
                self._note(Kind.DISCONNECT, connection=connection, reason="shutdown")
                raise
            except asyncio.TimeoutError:
                reason = f"silent for {self.config.silence_s}s"
            except (OSError, websockets.WebSocketException) as error:
                reason = repr(error)
            self.stats.disconnects += 1
            self._note(Kind.DISCONNECT, connection=connection, reason=reason)
            log.warning("connection %d lost: %s", connection, reason)
            attempt = 0 if time.monotonic() - opened > 60 else attempt + 1
            await asyncio.sleep(backoff(attempt))

    async def _ping(self, socket) -> None:
        with contextlib.suppress(websockets.WebSocketException):
            while True:
                await asyncio.sleep(self.config.ping_s)
                await socket.send("PING")
