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
from collections.abc import Coroutine, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import websockets

from . import rawlog
from .rawlog import Kind, Source

log = logging.getLogger("eventbook.recorder")

GAMMA = "https://gamma-api.polymarket.com"
CLOB_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
TOKENS_PER_QUERY = 40  # a token id has about 77 digits, and a URL should stay below 4 kB


@dataclass(frozen=True)
class Config:
    directory: Path
    # In priority order: the token cap is filled from the first tag down.
    polymarket_tags: tuple[str, ...] = (
        "geopolitics",
        "earthquakes",
        "natural-disasters",
        "weather",
    )
    polymarket_max_events: int = 60
    polymarket_max_tokens: int = 900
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
    watchdog_s: float = 60.0
    backoff_base_s: float = 0.5
    gamma_url: str = GAMMA
    clob_ws_url: str = CLOB_WS
    kalshi_url: str = KALSHI


class Silent(Exception):
    """Nothing arrived, not even a PONG, so the connection is dead even if TCP has not noticed."""


class CaptureFailed(RuntimeError):
    """The recorder can no longer guarantee that what it receives is stored."""


@dataclass
class Stats:
    frames: int = 0
    frame_bytes: int = 0
    rest: int = 0
    rest_errors: int = 0
    connects: int = 0
    disconnects: int = 0
    tokens: set[str] = field(default_factory=set)


class LowDisk(CaptureFailed):
    """Refusing to start: the disk is nearly full."""


def rest_payload(url: str, status: int, sent_wall_ns: int, body: bytes) -> bytes:
    """One JSON header line, then the body verbatim. The send time bounds its age."""
    head = json.dumps({"url": url, "status": status, "sent_wall_ns": sent_wall_ns}, sort_keys=True)
    return head.encode() + b"\n" + body


def backoff(attempt: int, *, base: float = 0.5, cap: float = 60.0) -> float:
    """Full-jitter exponential backoff, so many connections do not retry in lockstep."""
    return random.uniform(0.0, min(cap, base * 2**attempt))


def _tokens(market: dict[str, Any]) -> list[str]:
    tokens = json.loads(market["clobTokenIds"])
    if not isinstance(tokens, list) or not all(isinstance(token, str) for token in tokens):
        raise ValueError(f"token ids are {tokens!r}")
    return tokens


class Recorder:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.stats = Stats()
        self._stop = asyncio.Event()
        self._sealer = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sealer")
        self._tasks: set[asyncio.Task] = set()
        self._next_connection = 0
        self._closed: set[str] = set()  # subscribed tokens whose market is known to have closed
        self._failure: BaseException | None = None

    # -- life cycle ---------------------------------------------------------------------------

    async def run(self) -> Stats:
        directory = self.config.directory
        directory.mkdir(parents=True, exist_ok=True)
        with open(directory / "LOCK", "w") as lock:
            # Two writers in one directory would break recovery, so refuse to start a second one.
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            free = shutil.disk_usage(directory).free
            if free < self.config.min_free_bytes:
                # Checked before opening a segment, or a supervisor that restarts us would fill the
                # rest of the disk with tiny files.
                raise LowDisk(f"low disk: {free} bytes free")
            for entry in rawlog.recover(directory):
                log.warning(
                    "recovered %s: %d records, %d torn bytes",
                    entry.name,
                    entry.records,
                    entry.torn_bytes,
                )
            for aside in rawlog.set_aside(directory):
                log.warning("%s holds bytes that no reader sees", aside)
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
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(self._stop.wait(), self.config.duration_s)
                    for task in list(self._tasks):
                        task.cancel()
                    await asyncio.gather(*self._tasks, return_exceptions=True)
            finally:
                try:
                    self._writer.close()
                finally:
                    self._sealer.shutdown(wait=True)
        if self._failure is not None:
            raise CaptureFailed("a capture task failed") from self._failure
        self._writer.raise_seal_errors()
        return self.stats

    def _spawn(self, coroutine: Coroutine[object, object, None]) -> None:
        task = asyncio.create_task(coroutine)
        self._tasks.add(task)

        def finished(done: asyncio.Task) -> None:
            self._tasks.discard(done)
            if not done.cancelled() and done.exception() is not None:
                # A silently dead task would look like a quiet market. Stop loudly instead.
                log.error("task failed, stopping", exc_info=done.exception())
                self._failure = self._failure or done.exception()
                self._stop.set()

        task.add_done_callback(finished)

    def _append(self, kind: Kind, source: Source, payload: bytes) -> None:
        # A disk error is an OSError, and so is a dropped connection. Keep them apart, or a full
        # disk would be handled as a network problem and retried for ever.
        try:
            self._writer.append(kind, source, payload)
        except OSError as error:
            raise CaptureFailed("cannot write to the raw log") from error

    def _note(self, kind: Kind, **payload: object) -> None:
        self._append(kind, Source.RECORDER, json.dumps(payload, sort_keys=True).encode())

    async def _watchdog(self) -> None:
        while True:
            free = shutil.disk_usage(self.config.directory).free
            s = self.stats
            log.info(
                "frames=%d bytes=%d rest=%d rest_errors=%d tokens=%d disconnects=%d free_gb=%.1f",
                s.frames,
                s.frame_bytes,
                s.rest,
                s.rest_errors,
                len(s.tokens),
                s.disconnects,
                free / 1e9,
            )
            self._writer.raise_seal_errors()
            if free < self.config.min_free_bytes:
                self._note(Kind.NOTE, event="stopped", reason="low disk", free_bytes=free)
                log.error("low disk, stopping")
                self._stop.set()
                return
            await asyncio.sleep(self.config.watchdog_s)

    # -- REST ---------------------------------------------------------------------------------

    async def _get(
        self,
        client: httpx.AsyncClient,
        source: Source,
        url: str,
        params: dict | None = None,
        attempts: int = 4,
    ) -> Any:
        """GET and store the verbatim body, also of failures. Returns parsed JSON or ``None``."""
        for attempt in range(attempts):
            sent = time.time_ns()
            try:
                response = await client.get(url, params=params)
            except httpx.HTTPError as error:
                self.stats.rest_errors += 1
                self._note(Kind.NOTE, event="rest_error", url=url, error=repr(error))
            else:
                self._append(
                    Kind.REST,
                    source,
                    rest_payload(str(response.url), response.status_code, sent, response.content),
                )
                self.stats.rest += 1
                if response.status_code == 200:
                    try:
                        return response.json()
                    except ValueError:
                        pass
                self.stats.rest_errors += 1
                if 400 <= response.status_code < 500 and response.status_code != 429:
                    return None  # retrying a client error cannot help
            await asyncio.sleep(backoff(attempt, base=2 * self.config.backoff_base_s))
        return None

    async def _universe_loop(self, client: httpx.AsyncClient) -> None:
        while True:
            events = await self._polymarket_events(client)
            listed = {token for event in events for token in event}
            # Tokens of closed markets do not count, or daily markets would use up the cap within
            # days. Being gone from the listing proves nothing, because it has only the busiest
            # events, so the venue is asked. Its answer, with the outcome, is in the raw log too.
            gone = sorted(self.stats.tokens - self._closed - listed)
            self._closed |= await self._closed_among(client, gone)
            room = self.config.polymarket_max_tokens - len(self.stats.tokens - self._closed)
            fresh: list[str] = []
            for event in events:
                # All of an event or none of it: its markets only make sense together, for example
                # when their prices have to add up to one.
                new = [token for token in event if token not in self.stats.tokens]
                if len(new) <= room:
                    fresh += new
                    room -= len(new)
                    self.stats.tokens.update(new)
            size = self.config.tokens_per_connection
            for start in range(0, len(fresh), size):
                self._spawn(self._stream(self._next_connection, fresh[start : start + size]))
                self._next_connection += 1
            await asyncio.sleep(self.config.universe_refresh_s)

    async def _polymarket_events(self, client: httpx.AsyncClient) -> list[list[str]]:
        """The tokens that can be traded now, by event, in order of priority."""
        found: list[list[str]] = []
        for tag in self.config.polymarket_tags:
            url = f"{self.config.gamma_url}/events"
            events = await self._get(
                client,
                Source.POLYMARKET_REST,
                url,
                {
                    "tag_slug": tag,
                    "closed": "false",
                    "order": "volume24hr",
                    "ascending": "false",
                    "limit": self.config.polymarket_max_events,
                },
            )
            for event in events if isinstance(events, list) else []:
                tokens: list[str] = []
                markets = event.get("markets") if isinstance(event, dict) else None
                for market in markets or []:
                    # Inactive markets are unnamed placeholders ("Will bf be head of state ...").
                    # They accept a subscription and then never send a single message.
                    with self._odd_metadata(url):
                        tradable = market.get("active") and market.get("enableOrderBook")
                        if tradable and not market.get("closed"):
                            tokens.extend(_tokens(market))
                found.append(list(dict.fromkeys(tokens)))
        return found

    async def _closed_among(self, client: httpx.AsyncClient, tokens: list[str]) -> set[str]:
        """Those tokens whose market the venue lists as closed."""
        url, closed = f"{self.config.gamma_url}/markets", set()
        for start in range(0, len(tokens), TOKENS_PER_QUERY):
            asked = tokens[start : start + TOKENS_PER_QUERY]
            page = await self._get(
                client,
                Source.POLYMARKET_REST,
                url,
                {"closed": "true", "limit": len(asked), "clob_token_ids": asked},
            )
            for market in page if isinstance(page, list) else []:
                with self._odd_metadata(url):
                    if market.get("closed"):
                        closed.update(_tokens(market))
        return closed & set(tokens)

    @contextlib.contextmanager
    def _odd_metadata(self, url: str) -> Iterator[None]:
        """Skips one market that makes no sense. That must not stop the order books."""
        try:
            yield
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            self._note(Kind.NOTE, event="odd_metadata", url=url, error=repr(error))

    async def _kalshi_loop(self, client: httpx.AsyncClient) -> None:
        while True:
            started = time.monotonic()
            url = f"{self.config.kalshi_url}/markets"
            for series in self.config.kalshi_series:
                page = await self._get(
                    client,
                    Source.KALSHI_REST,
                    url,
                    {"series_ticker": series, "status": "open", "limit": 200},
                )
                tickers: list[str] = []
                with self._odd_metadata(url):
                    for market in (page or {}).get("markets") or []:
                        with self._odd_metadata(url):
                            tickers.append(market["ticker"])
                for ticker in tickers:
                    await self._get(client, Source.KALSHI_REST, f"{url}/{ticker}/orderbook")
                    await asyncio.sleep(0.12)  # about 8 requests/s at most
            await asyncio.sleep(max(1.0, self.config.kalshi_poll_s - (time.monotonic() - started)))

    # -- websocket ----------------------------------------------------------------------------

    async def _stream(self, connection: int, tokens: list[str]) -> None:
        attempt = 0
        while True:
            reason = "unknown"
            opened = time.monotonic()
            try:
                async with websockets.connect(
                    self.config.clob_ws_url, max_size=None, ping_interval=None
                ) as socket:
                    await socket.send(json.dumps({"assets_ids": tokens, "type": "market"}))
                    self.stats.connects += 1
                    self._note(Kind.CONNECT, connection=connection, assets_ids=tokens)
                    pinger = asyncio.create_task(self._ping(socket))
                    try:
                        while True:
                            try:
                                frame = await asyncio.wait_for(socket.recv(), self.config.silence_s)
                            except TimeoutError:
                                raise Silent(f"silent for {self.config.silence_s}s") from None
                            data = frame.encode() if isinstance(frame, str) else frame
                            if data == b"PONG":
                                continue
                            self._append(Kind.FRAME, Source.POLYMARKET_WS, data)
                            self.stats.frames += 1
                            self.stats.frame_bytes += len(data)
                    finally:
                        pinger.cancel()
            except asyncio.CancelledError:
                self._note(Kind.DISCONNECT, connection=connection, reason="shutdown")
                raise
            except Silent as error:
                reason = str(error)
            except (OSError, websockets.WebSocketException) as error:
                reason = repr(error)
            self.stats.disconnects += 1
            self._note(Kind.DISCONNECT, connection=connection, reason=reason)
            log.warning("connection %d lost: %s", connection, reason)
            attempt = 0 if time.monotonic() - opened > 60 else attempt + 1
            await asyncio.sleep(backoff(attempt, base=self.config.backoff_base_s))

    async def _ping(self, socket: websockets.ClientConnection) -> None:
        with contextlib.suppress(websockets.WebSocketException):
            while True:
                await asyncio.sleep(self.config.ping_s)
                await socket.send("PING")
