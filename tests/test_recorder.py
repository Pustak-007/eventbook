"""The recorder against a local venue that misbehaves on purpose."""

import asyncio
import contextlib
import fcntl
import http.server
import json
import threading
from collections import namedtuple
from concurrent.futures import ThreadPoolExecutor

import pytest
import websockets

from eventbook import rawlog, recorder
from eventbook.rawlog import Kind, Source
from eventbook.recorder import CaptureFailed, Config, LowDisk, Recorder


def market(*tokens, **changes):
    return {"active": True, "enableOrderBook": True, "clobTokenIds": json.dumps(tokens)} | changes


EVENTS = [
    {"markets": [market("yes", "no")]},
    {"markets": [market("old", closed=True), market("placeholder", active=False)]},
    {"markets": None},
]


class Venue:
    """HTTP and websocket server. ``script`` is one coroutine function per accepted connection;
    the last one is reused for any later connection."""

    def __init__(self, *script, http_answers=None):
        self.script = list(script)
        self.subscriptions = []
        self.refuse = 0  # refuse this many websocket handshakes first
        self.http_answers = http_answers or {}  # path -> list of (status, body), last one repeats
        self.requests = []

    async def _socket(self, socket):
        self.subscriptions.append(json.loads(await socket.recv()))
        step = self.script.pop(0) if len(self.script) > 1 else self.script[0]
        await step(socket)

    def _handshake(self, connection, _request):
        if self.refuse > 0:
            self.refuse -= 1
            return connection.respond(503, "busy")
        return None

    def _answer(self, path):
        self.requests.append(path)
        answers = self.http_answers.get(path, [])
        if answers:
            return answers.pop(0) if len(answers) > 1 else answers[0]
        return 200, json.dumps(EVENTS if path == "/events" else {"markets": []}).encode()

    async def __aenter__(self):
        venue = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                status, body = venue._answer(self.path.partition("?")[0])
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        self._http = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self._http.serve_forever, daemon=True).start()
        self._ws = await websockets.serve(
            self._socket, "127.0.0.1", 0, process_request=self._handshake, ping_interval=None
        )
        return self

    async def __aexit__(self, *_):
        self._http.shutdown()
        self._http.server_close()
        self._ws.close()

    def config(self, directory, **changes):
        port = self._ws.sockets[0].getsockname()[1]
        web = f"http://127.0.0.1:{self._http.server_address[1]}"
        settings = {
            "polymarket_tags": ("t",),
            "kalshi_series": (),
            "duration_s": 1.5,
            "ping_s": 0.05,
            "silence_s": 0.5,
            "watchdog_s": 0.05,
            "backoff_base_s": 0.01,
            "min_free_bytes": 0,
            "gamma_url": web,
            "kalshi_url": web,
            "clob_ws_url": f"ws://127.0.0.1:{port}",
        }
        return Config(directory, **(settings | changes))


def sends(*frames, then="pong"):
    """Send the frames, then answer pings, hang up, or go silent."""

    async def step(socket):
        for frame in frames:
            await socket.send(frame)
        if then == "close":
            await socket.close()
        elif then == "silent":
            await asyncio.sleep(60)
        else:
            async for message in socket:
                assert message == "PING"
                await socket.send("PONG")

    return step


def capture(venue, directory, **changes):
    async def go():
        async with venue:
            return await Recorder(venue.config(directory, **changes)).run()

    return asyncio.run(go())


def timeline(directory):
    """Websocket-related records only, as short strings, in capture order."""
    out = []
    for r in rawlog.iter_records(directory):
        if r.kind == Kind.FRAME:
            out.append(r.payload.decode())
        elif r.kind in (Kind.CONNECT, Kind.DISCONNECT):
            out.append(Kind(r.kind).name)
    return out


def reasons(directory):
    return [
        json.loads(r.payload)["reason"]
        for r in rawlog.iter_records(directory)
        if r.kind == Kind.DISCONNECT
    ]


def test_reconnects_after_hang_up_and_marks_the_gap(tmp_path):
    venue = Venue(sends("a", "b", then="close"), sends("c"))
    stats = capture(venue, tmp_path)
    assert timeline(tmp_path) == ["CONNECT", "a", "b", "DISCONNECT", "CONNECT", "c", "DISCONNECT"]
    assert (stats.connects, stats.disconnects, stats.frames) == (2, 1, 3)
    assert reasons(tmp_path)[-1] == "shutdown"
    # the second connection must ask for the same tokens; closed markets are never asked for
    assert [s["assets_ids"] for s in venue.subscriptions] == [["yes", "no"]] * 2


def test_silent_connection_is_dropped_and_replaced(tmp_path):
    venue = Venue(sends("a", then="silent"), sends("b"))
    capture(venue, tmp_path, silence_s=0.3)
    assert timeline(tmp_path)[:5] == ["CONNECT", "a", "DISCONNECT", "CONNECT", "b"]
    assert reasons(tmp_path)[0] == "silent for 0.3s"


def test_quiet_market_with_pongs_is_not_silence(tmp_path):
    stats = capture(Venue(sends("a")), tmp_path, silence_s=0.3)
    assert stats.disconnects == 0
    assert timeline(tmp_path) == ["CONNECT", "a", "DISCONNECT"]  # PONGs are not stored


def test_refused_handshakes_are_retried(tmp_path):
    venue = Venue(sends("a"))
    venue.refuse = 3
    stats = capture(venue, tmp_path)
    assert stats.disconnects == 3
    assert "a" in timeline(tmp_path)
    assert all("503" in r for r in reasons(tmp_path)[:3])


def test_backoff_is_bounded_and_grows():
    for attempt in (0, 3, 50):
        draws = [recorder.backoff(attempt, base=0.5, cap=60) for _ in range(2000)]
        limit = min(60, 0.5 * 2**attempt)
        assert min(draws) >= 0 and limit * 0.9 < max(draws) <= limit


def test_rest_errors_are_stored_and_retried_but_client_errors_are_not(tmp_path):
    good = json.dumps({"markets": [{"ticker": "GONE"}]}).encode()
    venue = Venue(
        sends("a"),
        http_answers={
            "/markets": [(500, b"oops"), (200, b"not json"), (200, good)],
            "/markets/GONE/orderbook": [(404, b"no such market")],
        },
    )
    stats = capture(venue, tmp_path, kalshi_series=("S",), kalshi_poll_s=60)
    bodies = [
        r.payload.partition(b"\n")[2]
        for r in rawlog.iter_records(tmp_path)
        if r.source == Source.KALSHI_REST
    ]
    assert bodies == [b"oops", b"not json", good, b"no such market"]
    assert venue.requests.count("/markets/GONE/orderbook") == 1
    assert stats.rest_errors == 3


def test_second_recorder_is_refused_and_touches_nothing(tmp_path):
    leftover = tmp_path / "1-000000.seg.open"  # would be sealed by recovery if it got that far
    leftover.write_bytes(rawlog.encode_segment_header(1, 2, 0))
    with open(tmp_path / "LOCK", "w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        with pytest.raises(BlockingIOError):
            capture(Venue(sends()), tmp_path)
    assert leftover.exists()
    assert not (tmp_path / "manifest.jsonl").exists()


def test_start_recovers_what_a_dead_recorder_left(tmp_path):
    blob = rawlog.encode_segment_header(1, 2, 0)
    blob += rawlog.encode_record(rawlog.Record(1, 1, Kind.FRAME, Source.POLYMARKET_WS, 0, b"old"))
    (tmp_path / f"{1:020d}-000000.seg.open").write_bytes(blob + b"torn tail")
    capture(Venue(sends("new")), tmp_path)
    assert timeline(tmp_path)[:3] == ["old", "CONNECT", "new"]


def test_low_disk_at_start_writes_no_segment(tmp_path):
    with pytest.raises(LowDisk):
        capture(Venue(sends()), tmp_path, min_free_bytes=1 << 62)
    assert not list(tmp_path.glob("*.seg*"))


def test_low_disk_while_running_stops_cleanly(tmp_path, monkeypatch):
    usage = namedtuple("usage", "total used free")
    answers = [100, 100, 100, 1]
    monkeypatch.setattr(
        recorder.shutil,
        "disk_usage",
        lambda _: usage(0, 0, answers.pop(0) if len(answers) > 1 else answers[0]),
    )
    capture(Venue(sends("a")), tmp_path, min_free_bytes=50, duration_s=20)
    notes = [json.loads(r.payload) for r in rawlog.iter_records(tmp_path) if r.kind == Kind.NOTE]
    assert notes[-1]["reason"] == "low disk"
    assert not list(tmp_path.glob("*.open"))


def test_failed_background_seal_stops_the_recorder_and_is_retried(tmp_path, monkeypatch):
    """The failure happens in an executor job, where an exception is silent by default."""
    real, calls = rawlog.seal, []

    def flaky(path, **options):
        calls.append(path)
        if len(calls) == 1:
            raise OSError(28, "No space left on device")
        return real(path, **options)

    monkeypatch.setattr(rawlog, "seal", flaky)
    venue = Venue(sends("x" * 500, "y" * 500))
    real_writer = rawlog.SegmentWriter
    monkeypatch.setattr(
        rawlog, "SegmentWriter", lambda *a, **k: real_writer(*a, max_bytes=800, **k)
    )
    with pytest.raises(CaptureFailed):
        capture(venue, tmp_path, duration_s=20)
    left = list(tmp_path.glob("*.open"))
    assert left == [calls[0]]
    rawlog.recover(tmp_path)
    frames = [r.payload for r in rawlog.iter_records(tmp_path) if r.kind == Kind.FRAME]
    assert frames == [b"x" * 500, b"y" * 500]


def test_disk_write_error_is_not_mistaken_for_a_network_error(tmp_path, monkeypatch):
    real = rawlog.SegmentWriter.append

    def append(self, kind, source, payload, **options):
        if kind == Kind.FRAME:
            raise OSError(28, "No space left on device")
        return real(self, kind, source, payload, **options)

    monkeypatch.setattr(rawlog.SegmentWriter, "append", append)
    with pytest.raises(CaptureFailed) as caught:
        capture(Venue(sends("a")), tmp_path, duration_s=20)
    assert "cannot write" in str(caught.value.__cause__)


def test_background_sealing_keeps_every_record_in_order(tmp_path):
    with ThreadPoolExecutor(max_workers=1) as pool:
        writer = rawlog.SegmentWriter(tmp_path, 1, max_bytes=2_000, submit=pool.submit)
        for i in range(500):
            writer.append(Kind.FRAME, Source.POLYMARKET_WS, str(i).encode())
        writer.close()
    writer.raise_seal_errors()
    assert len(writer.sealed) > 5
    assert [int(r.payload) for r in rawlog.iter_records(tmp_path)] == list(range(500))
    assert rawlog.unlisted_segments(tmp_path) == []


def test_half_written_record_does_not_hide_later_ones(tmp_path):
    """A full disk accepts part of a record, then errors. Space is freed; capture goes on."""
    writer = rawlog.SegmentWriter(tmp_path, 1)
    writer.append(Kind.FRAME, Source.POLYMARKET_WS, b"before")
    real = writer._file

    class FullDisk:
        calls = 0

        def write(self, data):
            self.calls += 1
            if self.calls > 1:
                raise OSError(28, "No space left on device")
            return real.write(data[:10])

        def __getattr__(self, name):
            return getattr(real, name)

    writer._file = FullDisk()
    with pytest.raises(OSError):
        writer.append(Kind.FRAME, Source.POLYMARKET_WS, b"lost")
    writer._file = real
    assert rawlog.scan(writer._path.read_bytes())[1] == writer._path.stat().st_size
    writer.append(Kind.FRAME, Source.POLYMARKET_WS, b"after")
    writer.close()
    assert [r.payload for r in rawlog.iter_records(tmp_path)] == [b"before", b"after"]


def test_torn_manifest_line_does_not_swallow_the_next_one(tmp_path):
    for i in range(2):
        blob = rawlog.encode_segment_header(1, 2, i)
        blob += rawlog.encode_record(
            rawlog.Record(1, 1, Kind.FRAME, Source.POLYMARKET_WS, 0, str(i).encode())
        )
        (tmp_path / f"1-00000{i}.seg.open").write_bytes(blob)
    rawlog.seal(tmp_path / "1-000000.seg.open")
    manifest = tmp_path / "manifest.jsonl"
    whole = manifest.read_bytes()
    manifest.write_bytes(whole + whole[:40])  # power cut in the middle of the next append
    rawlog.seal(tmp_path / "1-000001.seg.open")
    assert [r.payload for r in rawlog.iter_records(tmp_path)] == [b"0", b"1"]
    with contextlib.suppress(FileNotFoundError):
        manifest.unlink()
    assert len(rawlog.unlisted_segments(tmp_path)) == 2


@pytest.mark.parametrize("closed, then", [(True, [["a", "b"], ["d"]]), (False, [["a", "b"]])])
def test_only_closed_markets_free_their_place_under_the_cap(tmp_path, closed, then):
    """Token a leaves the listing. That alone can just mean that its event trades less now."""
    days = [
        json.dumps([{"markets": [market(token)]} for token in tokens]).encode()
        for tokens in (["a", "b", "c"], ["b", "d"])
    ]
    answer = json.dumps([market("a", closed=True)] if closed else []).encode()
    answers = {"/events": [(200, d) for d in days], "/markets": [(200, answer)]}
    venue = Venue(sends(), http_answers=answers)
    capture(venue, tmp_path, polymarket_max_tokens=2, universe_refresh_s=0.3)
    assert [s["assets_ids"] for s in venue.subscriptions] == then


def test_an_event_is_taken_whole_or_not_at_all(tmp_path):
    events = [
        {"markets": [market("a1", "a2")]},
        {"markets": [market("b1", "b2"), market("b3", "b4")]},  # does not fit any more
        {"markets": [market("c1", "c2")]},
    ]
    venue = Venue(sends(), http_answers={"/events": [(200, json.dumps(events).encode())]})
    capture(venue, tmp_path, polymarket_max_tokens=5)
    assert [s["assets_ids"] for s in venue.subscriptions] == [["a1", "a2", "c1", "c2"]]


def test_odd_metadata_is_noted_and_does_not_stop_the_capture(tmp_path):
    no_tokens = market("x")
    del no_tokens["clobTokenIds"]
    numbers = market("x") | {"clobTokenIds": "[1, 2]"}
    events = [7, {"markets": ["text", no_tokens, numbers, market("good")]}]
    venue = Venue(
        sends("a"),
        http_answers={
            "/events": [(200, json.dumps(events).encode())],
            "/markets": [(200, b'["a list"]'), (200, b'{"markets": [{"no": "ticker"}]}')],
        },
    )
    capture(venue, tmp_path, kalshi_series=("S", "T"))
    assert venue.subscriptions[0]["assets_ids"] == ["good"]
    assert "a" in timeline(tmp_path)
    notes = [json.loads(r.payload) for r in rawlog.iter_records(tmp_path) if r.kind == Kind.NOTE]
    assert [n["event"] for n in notes] == ["odd_metadata"] * 5
