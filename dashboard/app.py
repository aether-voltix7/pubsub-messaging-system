"""
Live control dashboard for the publish-subscribe system.

    python -m dashboard            # from the repository root; opens your browser

It runs the real system and lets you drive every function from a browser:

  * the real broker (python -m broker) as a separate process, so "crash broker"
    is a genuine kill and the SQLite store has to bring everything back;
  * real PublisherClient and SubscriberClient objects from this repository,
    with two small hooks for fault injection: a subscriber can drop its ACKs
    (lost-ACK test) and a publisher can lose one PUBACK (retry/idempotency test);
  * a raw protocol console that sends hand-written frames to the broker.

Everything the broker logs and every frame the clients send or receive is
streamed to the page (Server-Sent Events), where it is drawn as a live diagram.

Standard library only. The browser page is dashboard/static/index.html and
needs no internet connection.
"""
from __future__ import annotations

import argparse
import ast
import contextlib
import io
import json
import logging
import os
import queue
import random
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import webbrowser
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent.parent           # repository root
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from broker.router import topic_matches                    # noqa: E402  (real routing rule)
from common import protocol as P                           # noqa: E402
from common.protocol import FrameStream, ProtocolError     # noqa: E402
from publisher.client import PublisherClient               # noqa: E402
from subscriber.client import SubscriberClient             # noqa: E402
from demo.feeds import crypto_assets, stock_assets         # noqa: E402

STATE_DIR = ROOT / ".dashboard"        # demo database + subscribers' seen-ID files
STATIC = Path(__file__).resolve().parent / "static"
IS_WINDOWS = os.name == "nt"

DEFAULT_SUBSCRIBERS = [
    ("tech-investor", ["stocks.tech"]),
    ("bank-analyst", ["stocks.banking", "crypto"]),
    ("crypto-trader", ["crypto"]),
]
FEEDS = {"stock-exchange": stock_assets, "crypto-feed": crypto_assets}


# ===================================================================== events

class Hub:
    """Collects events and fans them out to every open browser (SSE)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._clients: List["queue.Queue[str]"] = []
        self._recent: deque = deque(maxlen=400)
        self._seq = 0

    def emit(self, kind: str, **data: Any) -> None:
        with self._lock:
            self._seq += 1
            evt = {"seq": self._seq, "t": int(time.time() * 1000), "kind": kind, **data}
            line = json.dumps(evt, default=str)
            self._recent.append(line)
            clients = list(self._clients)
        for q in clients:
            try:
                q.put_nowait(line)
            except queue.Full:
                pass                                   # slow browser: drop, never block the system
        STATS.on_event(evt)

    def register(self) -> "queue.Queue[str]":
        q: "queue.Queue[str]" = queue.Queue(maxsize=2000)
        with self._lock:
            for line in list(self._recent)[-150:]:
                q.put_nowait(line)
            self._clients.append(q)
        return q

    def unregister(self, q: "queue.Queue[str]") -> None:
        with self._lock:
            if q in self._clients:
                self._clients.remove(q)


class Stats:
    """Counters derived from the event stream (shown as the headline figures)."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.reset()

    def reset(self) -> None:
        self.published = 0            # new messages stored by the broker
        self.deliveries = 0           # DELIVER frames sent (including retransmits)
        self.acks = 0                 # ACKs that reached the broker
        self.retransmits = 0
        self.dup_publishes = 0        # PUBLISH with a known msg_id (not stored twice)
        self.dup_skipped = 0          # duplicates a subscriber refused to show twice
        self.latencies: deque = deque(maxlen=60)
        self.connected: Dict[str, str] = {}          # client_id -> role, from broker log
        self.subscriptions: Dict[str, List[str]] = {}

    def on_event(self, e: Dict[str, Any]) -> None:
        k = e["kind"]
        with self.lock:
            if k == "routed":
                self.published += 1
            elif k == "deliver":
                self.deliveries += 1
            elif k == "broker_ack":
                self.acks += 1
            elif k == "retransmit":
                self.retransmits += 1
            elif k == "publish_dup":
                self.dup_publishes += 1
            elif k == "duplicate":
                self.dup_skipped += 1
            elif k == "display" and e.get("latency_ms") is not None and not e.get("backlog"):
                self.latencies.append(e["latency_ms"])
            elif k == "connect":
                self.connected[e["client"]] = e["role"]
            elif k in ("disconnect", "detach"):
                self.connected.pop(e["client"], None)
            elif k in ("broker_down", "broker_listening"):
                self.connected.clear()
                if k == "broker_listening":
                    self.subscriptions = {c: list(p) for c, p in e.get("restored", {}).items()}
            elif k == "subscribe":
                lst = self.subscriptions.setdefault(e["client"], [])
                if e["pattern"] not in lst:
                    lst.append(e["pattern"])
            elif k == "unsubscribe":
                lst = self.subscriptions.get(e["client"], [])
                if e["pattern"] in lst:
                    lst.remove(e["pattern"])

    def snapshot(self) -> Dict[str, Any]:
        with self.lock:
            lat = sorted(self.latencies)
            return {
                "published": self.published, "deliveries": self.deliveries, "acks": self.acks,
                "retransmits": self.retransmits, "dup_publishes": self.dup_publishes,
                "dup_skipped": self.dup_skipped,
                "latency_ms": lat[len(lat) // 2] if lat else None,
                "connected": dict(self.connected),
                "subscriptions": {c: list(p) for c, p in self.subscriptions.items() if p},
            }


HUB = None  # type: Optional[Hub]
STATS = Stats()


# ============================================== capture the clients' console output

_tl = threading.local()


class _StdoutRouter(io.TextIOBase):
    """sys.stdout replacement: text printed by a thread that registered a sink
    (a subscriber or publisher worker) goes to that sink; everything else goes
    to the real console. This keeps the real clients' print() output, which is
    exactly what their terminal would show, and puts it on the dashboard."""

    def __init__(self, real) -> None:
        self.real = real

    def write(self, s: str) -> int:
        sink = getattr(_tl, "sink", None)
        if sink is not None:
            sink(s)
        else:
            self.real.write(s)
        return len(s)

    def flush(self) -> None:
        self.real.flush()

    @property
    def encoding(self):                       # some libraries ask for it
        return getattr(self.real, "encoding", "utf-8")

    def isatty(self) -> bool:
        return getattr(self.real, "isatty", lambda: False)()


@contextlib.contextmanager
def captured(sink: Callable[[str], None]):
    old = getattr(_tl, "sink", None)
    _tl.sink = sink
    try:
        yield
    finally:
        _tl.sink = old


class LineBuffer:
    """Turns write() fragments into whole lines."""

    def __init__(self, on_line: Callable[[str], None]) -> None:
        self.buf = ""
        self.on_line = on_line

    def __call__(self, s: str) -> None:
        self.buf += s
        while "\n" in self.buf:
            line, self.buf = self.buf.split("\n", 1)
            if line.strip():
                self.on_line(line.rstrip())


class ClientLogHandler(logging.Handler):
    """Log records from the real clients (reconnect warnings etc.) -> events."""

    def emit(self, record: logging.LogRecord) -> None:
        name = threading.current_thread().name
        who = name.split(":", 1)[1] if name.startswith(("sub:", "pub:")) else record.name
        HUB.emit("client_log", client=who, level=record.levelname, text=record.getMessage())


# ===================================================================== broker

LOG_RE = re.compile(r"^(\d\d:\d\d:\d\d\.\d{3}) (\w+)\s+([\w.]+): (.*)$")
PATTERNS = [
    ("broker_listening", re.compile(r"broker listening on (\S+):(\d+) \((\d+) durable subscriber\(s\) restored(.*)\)$")),
    ("connect", re.compile(r"CONNECT (\S+) as (\w+) from")),
    ("disconnect", re.compile(r"DISCONNECT (\S+) \((\w+)\)")),
    ("takeover", re.compile(r"TAKEOVER (\S+):")),
    ("subscribe", re.compile(r"SUBSCRIBE (\S+) -> (\S+)")),
    ("unsubscribe", re.compile(r"UNSUBSCRIBE (\S+) -x (\S+)")),
    ("publish_dup", re.compile(r"PUBLISH (\S+) dup msg_id=(\S+)")),
    ("routed", re.compile(r"PUBLISH (\S+) \[(\S+)\] msg_id=(\S+) -> (.*)$")),
    ("deliver", re.compile(r"DELIVER (\S+) msg_id=(\S+) attempt=(\d+)")),
    ("broker_ack", re.compile(r"ACK (\S+) msg_id=(\S+) \((\S+)\)")),
    ("retransmit", re.compile(r"RETRANSMIT (\S+) msg_id=(\S+) attempt=(\d+)")),
    ("detach", re.compile(r"DETACH (\S+): (\d+) in flight \+ (\d+) queued")),
    ("catchup", re.compile(r"CATCH-UP (\S+): (\d+) pending message\(s\) queued in order \(seq (\d+)\.\.(\d+)\)")),
    ("broker_error", re.compile(r"ERROR to (.*?): (\S+) (.*)$")),
]


def parse_broker_line(msg: str) -> Optional[Dict[str, Any]]:
    for kind, rx in PATTERNS:
        m = rx.search(msg)
        if not m:
            continue
        g = m.groups()
        if kind == "broker_listening":
            restored = {}
            for part in g[3].split("; "):
                if "=" in part:
                    cid, pats = part.split("=", 1)
                    try:
                        restored[cid.strip()] = list(ast.literal_eval(pats))
                    except (ValueError, SyntaxError):
                        pass
            return {"kind": kind, "port": int(g[1]), "restored": restored}
        if kind == "connect":
            return {"kind": kind, "client": g[0], "role": g[1]}
        if kind == "disconnect":
            return {"kind": kind, "client": g[0], "role": g[1]}
        if kind == "takeover":
            return {"kind": kind, "client": g[0]}
        if kind in ("subscribe", "unsubscribe"):
            return {"kind": kind, "client": g[0], "pattern": g[1]}
        if kind == "publish_dup":
            return {"kind": kind, "publisher": g[0], "msg_id": g[1]}
        if kind == "routed":
            rec = [] if g[3].strip() == "(no subscribers)" else [r.strip() for r in g[3].split(",")]
            return {"kind": kind, "publisher": g[0], "topic": g[1], "msg_id": g[2], "recipients": rec}
        if kind in ("deliver", "retransmit"):
            return {"kind": kind, "client": g[0], "msg_id": g[1], "attempt": int(g[2])}
        if kind == "broker_ack":
            return {"kind": kind, "client": g[0], "msg_id": g[1], "new": g[2] == "new"}
        if kind == "detach":
            return {"kind": kind, "client": g[0], "inflight": int(g[1]), "queued": int(g[2])}
        if kind == "catchup":
            return {"kind": kind, "client": g[0], "count": int(g[1]), "from_seq": int(g[2]),
                    "to_seq": int(g[3])}
        if kind == "broker_error":
            return {"kind": kind, "peer": g[0], "code": g[1], "text": g[2]}
    return None


class BrokerProcess:
    """The real broker, started as `python -m broker` in its own process."""

    def __init__(self, host: str, port: int) -> None:
        self.host, self.port = host, port
        self.proc: Optional[subprocess.Popen] = None
        self.store = "sqlite"
        self.ack_timeout = 3.0
        self.max_inflight = 32
        self.started_at: Optional[float] = None
        self.lock = threading.Lock()

    @property
    def db(self) -> Path:
        return STATE_DIR / "dashboard.db"

    def running(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def start(self, store: Optional[str] = None, ack_timeout: Optional[float] = None) -> None:
        with self.lock:
            if self.running():
                raise ValueError("the broker is already running")
            if store:
                self.store = store
            if ack_timeout:
                self.ack_timeout = float(ack_timeout)
            cmd = [sys.executable, "-m", "broker", "--host", self.host, "--port", str(self.port),
                   "--store", self.store, "--db", str(self.db),
                   "--ack-timeout", str(self.ack_timeout),
                   "--max-inflight", str(self.max_inflight), "--log-level", "DEBUG"]
            env = os.environ.copy()
            env["PYTHONUNBUFFERED"] = "1"
            env["PYTHONIOENCODING"] = "utf-8"
            kwargs: Dict[str, Any] = {}
            if IS_WINDOWS:
                kwargs["creationflags"] = subprocess.CREATE_NO_WINDOW
            self.proc = subprocess.Popen(cmd, cwd=ROOT, env=env, stdin=subprocess.DEVNULL,
                                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                         text=True, encoding="utf-8", errors="replace",
                                         bufsize=1, **kwargs)
            self.started_at = time.time()
            threading.Thread(target=self._pump, args=(self.proc,), name="broker-log",
                             daemon=True).start()
        HUB.emit("broker_starting", store=self.store, ack_timeout=self.ack_timeout)
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if port_open(self.host, self.port):
                return
            if not self.running():
                break
            time.sleep(0.1)
        raise RuntimeError("the broker did not start; see the broker log")

    def _pump(self, proc: subprocess.Popen) -> None:
        assert proc.stdout is not None
        for raw in proc.stdout:
            line = raw.rstrip()
            if not line:
                continue
            m = LOG_RE.match(line)
            level, msg = (m.group(2), m.group(4)) if m else ("INFO", line)
            if not (level == "DEBUG" and msg.startswith("accepted")):
                HUB.emit("broker_log", level=level, text=line)
            evt = parse_broker_line(msg)
            if evt:
                kind = evt.pop("kind")
                HUB.emit(kind, **evt)
        code = proc.wait()
        HUB.emit("broker_down", code=code, crashed=getattr(proc, "_crashed", False))

    def crash(self) -> None:
        """Hard kill (SIGKILL / TerminateProcess): nothing is flushed or closed
        politely, exactly like a power cut. Only what SQLite committed survives."""
        with self.lock:
            if not self.running():
                raise ValueError("the broker is not running")
            self.proc._crashed = True                       # type: ignore[attr-defined]
            self.proc.kill()
            self.proc.wait(timeout=5)
            self.started_at = None

    def shutdown(self) -> None:
        if self.running():
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()


# ===================================================================== clients

def payload_label(payload: Any) -> str:
    """Short text for a packet in the diagram: the symbol, or the start of the text."""
    if isinstance(payload, dict):
        for key in ("symbol", "name", "id", "title"):
            if key in payload:
                return str(payload[key])[:10]
        return "{...}"
    text = str(payload)
    return text if len(text) <= 10 else text[:9] + "\u2026"


class _AckTap:
    """Stands between SubscriberClient._on_deliver and the socket. ACKs pass
    through unless the subscriber is set to drop them (lost-ACK fault)."""

    def __init__(self, stream: FrameStream, sub: "DashSubscriber") -> None:
        self.stream, self.sub = stream, sub
        self.after: List[Callable[[], None]] = []

    def send(self, frame: Dict[str, Any]) -> None:
        if frame.get("type") == P.ACK:
            mid = frame.get("msg_id")
            if self.sub.drop_acks:
                self.sub.acks_lost += 1
                self.after.append(lambda: HUB.emit("ack_lost", client=self.sub.client_id, msg_id=mid))
                return                                  # never reaches the broker
            self.stream.send(frame)
            self.sub.acks_sent += 1
            self.after.append(lambda: HUB.emit("ack", client=self.sub.client_id, msg_id=mid))
            return
        self.stream.send(frame)


class DashSubscriber(SubscriberClient):
    """The real SubscriberClient. Its own _on_deliver runs unchanged (display,
    seen-ID file, duplicate check, ACK); the dashboard only watches it."""

    def __init__(self, client_id: str, topics: List[str]) -> None:
        super().__init__(client_id, topics)
        self.drop_acks = False
        self.crashed = False
        self.displayed = 0
        self.duplicates = 0
        self.acks_sent = 0
        self.acks_lost = 0
        self.lines: deque = deque(maxlen=60)
        self.thread: Optional[threading.Thread] = None

    def start_background(self, host: str = P.DEFAULT_HOST, port: int = P.DEFAULT_PORT):
        self.thread = threading.Thread(target=self.run, args=(host, port),
                                       name=f"sub:{self.client_id}", daemon=True)
        self.thread.start()
        return self.thread

    def _on_deliver(self, frame: Dict[str, Any], stream: FrameStream) -> None:
        msg_id = frame.get("msg_id")
        was_seen = isinstance(msg_id, str) and msg_id in self.seen
        out: List[str] = []
        tap = _AckTap(stream, self)
        with captured(out.append):
            super()._on_deliver(frame, tap)              # the real subscriber logic
        text = "".join(out).strip()
        if text:
            self.lines.append(text)
        ts = frame.get("timestamp")
        latency = int(time.time() * 1000) - ts if isinstance(ts, int) else None
        if was_seen:
            self.duplicates += 1
            HUB.emit("duplicate", client=self.client_id, msg_id=msg_id, topic=frame.get("topic"),
                     attempt=frame.get("attempt"), line=text)
        else:
            self.displayed += 1
            HUB.emit("display", client=self.client_id, msg_id=msg_id, topic=frame.get("topic"),
                     payload=frame.get("payload"), publisher=frame.get("publisher_id"),
                     backlog=bool(frame.get("backlog")), attempt=frame.get("attempt", 1),
                     latency_ms=latency, line=text)
        for fn in tap.after:
            fn()

    def crash(self) -> None:
        """Like killing the process: the socket just disappears, no DISCONNECT."""
        self.crashed = True
        self._stop.set()
        stream = self._stream
        if stream is not None:
            stream.close()


class DashPublisher(PublisherClient):
    """The real PublisherClient, run by a worker thread so the page never waits.
    lose_next_puback makes the next PUBACK vanish on its way back, so the real
    retry logic has to resend the same msg_id."""

    def __init__(self, client_id: str, host: str, port: int) -> None:
        super().__init__(client_id, host=host, port=port, ack_timeout=2.0, max_retries=3,
                         retry_delay=0.25)
        self.lose_next_puback = False
        self._label = ""
        self.sent = 0
        self.acked = 0
        self.failed = 0
        self.jobs: "queue.Queue[tuple]" = queue.Queue()
        self.feed_assets = FEEDS[client_id]() if client_id in FEEDS else None
        self.worker = threading.Thread(target=self._work, name=f"pub:{client_id}", daemon=True)
        self.worker.start()

    def _next_response(self, timeout: float) -> Dict[str, Any]:
        t0 = time.monotonic()
        resp = super()._next_response(timeout)
        if resp.get("type") == P.PUBACK and self.lose_next_puback:
            self.lose_next_puback = False
            HUB.emit("puback_lost", publisher=self.client_id, msg_id=resp.get("msg_id"))
            time.sleep(max(0.0, timeout - (time.monotonic() - t0)))   # wait out the timeout
            raise TimeoutError("PUBACK timeout.")
        return resp

    def submit(self, topic: str, payload: Any, lose_puback: bool = False) -> None:
        self.jobs.put((topic, payload, lose_puback))

    def _work(self) -> None:
        buf = LineBuffer(self._on_line)
        while True:
            topic, payload, lose = self.jobs.get()
            self.lose_next_puback = lose
            self._label = payload_label(payload)
            with captured(buf):
                ok = self.publish(topic, payload)        # the real publish + retry logic
            self.sent += 1
            if ok:
                self.acked += 1
            else:
                self.failed += 1

    def _on_line(self, line: str) -> None:
        cid = self.client_id
        m = re.match(r"\[PUBLISH\] topic=(\S+) msg_id=(\S+) attempt=(\d+)/(\d+)", line)
        if m:
            HUB.emit("publish_attempt", publisher=cid, topic=m.group(1), msg_id=m.group(2),
                     attempt=int(m.group(3)), of=int(m.group(4)), label=self._label)
        m = re.match(r"\[PUBACK\] msg_id=(\S+) recipients=(\d+) duplicate=(\w+)", line)
        if m:
            HUB.emit("puback", publisher=cid, msg_id=m.group(1), recipients=int(m.group(2)),
                     duplicate=m.group(3) == "True")
        if line.startswith("[RETRY]"):
            HUB.emit("publish_retry", publisher=cid, reason=line[8:])
        if line.startswith("[PUBLISH FAILED]"):
            HUB.emit("publish_failed", publisher=cid, text=line)
        if line.startswith("[PUBLISH REJECTED]"):
            HUB.emit("publish_rejected", publisher=cid, text=line[19:])
        HUB.emit("client_log", client=cid, level="INFO", text=line)


# ===================================================================== system

class System:
    """Owns the broker process and every client the dashboard runs."""

    def __init__(self, host: str, port: int) -> None:
        self.host, self.port = host, port
        self.broker = BrokerProcess(host, port)
        self.subs: Dict[str, DashSubscriber] = {}
        self.pubs: Dict[str, DashPublisher] = {}
        self.feeds_on = False
        self.feed_interval = 2.5
        self.lock = threading.RLock()
        threading.Thread(target=self._feed_loop, name="feeds", daemon=True).start()

    # ---- subscribers
    def add_subscriber(self, cid: str, patterns: List[str]) -> None:
        P.validate_client_id(cid)
        patterns = P.validate_patterns(patterns)
        with self.lock:
            if cid in self.subs:
                raise ValueError(f"a subscriber called {cid!r} already exists")
            if cid in self.pubs:
                raise ValueError(f"{cid!r} is already used by a publisher")
            self.subs[cid] = self._spawn(cid, patterns)
        HUB.emit("sub_added", client=cid, patterns=patterns)

    def _spawn(self, cid: str, patterns: List[str]) -> DashSubscriber:
        s = DashSubscriber(cid, patterns)
        s.start_background(self.host, self.port)
        return s

    def _retire(self, s: DashSubscriber) -> None:
        if s.thread:
            s.thread.join(timeout=4)

    def sub_action(self, cid: str, action: str, body: Dict[str, Any]) -> None:
        with self.lock:
            s = self.subs.get(cid)
            if s is None:
                raise ValueError(f"no subscriber called {cid!r}")
            if action == "crash":
                if s._stop.is_set():
                    raise ValueError(f"{cid} is already offline")
                s.crash()
                HUB.emit("sub_crashed", client=cid)
            elif action == "disconnect":
                if s._stop.is_set():
                    raise ValueError(f"{cid} is already offline")
                s.stop()
                HUB.emit("sub_stopped", client=cid)
            elif action == "connect":
                if not s._stop.is_set():
                    raise ValueError(f"{cid} is already running")
                self._retire(s)
                new = self._spawn(cid, list(s.topics))
                new.drop_acks = s.drop_acks
                for k in ("displayed", "duplicates", "acks_sent", "acks_lost"):
                    setattr(new, k, getattr(s, k))
                new.lines = s.lines
                self.subs[cid] = new
                HUB.emit("sub_restarted", client=cid)
            elif action == "drop_acks":
                s.drop_acks = bool(body.get("on"))
                HUB.emit("sub_fault", client=cid, drop_acks=s.drop_acks)
            elif action == "subscribe":
                pats = P.validate_patterns(body.get("patterns"))
                s.subscribe(pats)
            elif action == "unsubscribe":
                pats = P.validate_patterns(body.get("patterns"))
                s.unsubscribe(pats)
            elif action == "remove":
                if s.topics and not s._stop.is_set():
                    s.unsubscribe(list(s.topics))
                    time.sleep(0.2)
                if not s._stop.is_set():
                    s.stop()
                self._retire(s)
                del self.subs[cid]
                HUB.emit("sub_removed", client=cid)
            else:
                raise ValueError(f"unknown action {action!r}")

    # ---- publishers
    def publisher(self, cid: str) -> DashPublisher:
        with self.lock:
            p = self.pubs.get(cid)
            if p is None:
                P.validate_client_id(cid)
                if cid in self.subs:
                    raise ValueError(f"{cid!r} is already used by a subscriber")
                p = self.pubs[cid] = DashPublisher(cid, self.host, self.port)
                HUB.emit("pub_added", publisher=cid)
            return p

    def publish(self, cid: str, topic: str, payload: Any, count: int, lose_puback: bool) -> None:
        P.validate_topic(topic)
        pub = self.publisher(cid)
        for i in range(max(1, min(count, 50))):
            body = payload
            if isinstance(payload, dict) and "price" in payload and count > 1 and i:
                body = dict(payload)                     # a burst moves the price a little
                body["price"] = round(float(payload["price"]) * (1 + random.uniform(-0.01, 0.01)), 2)
            pub.submit(topic, body, lose_puback and i == 0)

    def _feed_loop(self) -> None:
        while True:
            time.sleep(self.feed_interval)
            if not self.feeds_on:
                continue
            for cid in FEEDS:
                pub = self.publisher(cid)
                if pub.jobs.qsize() > 8:                 # broker down: do not pile up
                    continue
                for symbol, a in pub.feed_assets.items():
                    old = a["price"]
                    chg = random.uniform(-2.0, 2.0)
                    a["price"] = round(max(0.01, old * (1 + chg / 100)), 2)
                    pub.submit(a["topic"], {"symbol": symbol, "price": a["price"],
                                            "change_pct": round(chg, 4)})

    # ---- whole system
    def boot(self, feeds: bool) -> None:
        self.broker.start()
        for cid, pats in DEFAULT_SUBSCRIBERS:
            self.add_subscriber(cid, pats)
        for cid in FEEDS:
            self.publisher(cid)
        time.sleep(0.8)
        self.feeds_on = feeds

    def reset(self) -> None:
        """Back to the starting scenario with empty storage."""
        with self.lock:
            self.feeds_on = False
            for s in list(self.subs.values()):
                if not s._stop.is_set():
                    s.stop()
                self._retire(s)
            self.subs.clear()
            for p in self.pubs.values():
                with captured(lambda _s: None):
                    p.disconnect()
            self.pubs.clear()
            if self.broker.running():
                self.broker.crash()
            time.sleep(0.3)
            clean_state()
            STATS.reset()
        HUB.emit("reset")
        self.boot(feeds=False)

    def shutdown(self) -> None:
        self.feeds_on = False
        for s in list(self.subs.values()):
            if not s._stop.is_set():
                s.stop()
        for p in self.pubs.values():
            with captured(lambda _s: None):
                p.disconnect()
        time.sleep(0.3)
        self.broker.shutdown()

    def state(self) -> Dict[str, Any]:
        st = STATS.snapshot()
        storage = read_storage_summary(self.broker) if self.broker.store == "sqlite" else {}
        subs = []
        for cid, s in list(self.subs.items()):
            if cid in st["connected"]:
                status = "online"
            elif s.crashed:
                status = "crashed"
            elif s._stop.is_set():
                status = "offline"
            else:
                status = "connecting"
            per = storage.get("per_client", {}).get(cid, {})
            subs.append({"id": cid, "patterns": list(s.topics), "status": status,
                         "drop_acks": s.drop_acks, "displayed": s.displayed,
                         "duplicates": s.duplicates, "acks_sent": s.acks_sent,
                         "acks_lost": s.acks_lost, "pending": per.get("pending"),
                         "routed": per.get("routed"), "lines": list(s.lines)[-8:]})
        pubs = [{"id": cid, "connected": p.connected and cid in st["connected"],
                 "sent": p.sent, "acked": p.acked, "failed": p.failed,
                 "queued": p.jobs.qsize(), "feed": cid in FEEDS,
                 "topics": sorted({a["topic"] for a in p.feed_assets.values()}) if p.feed_assets else []}
                for cid, p in list(self.pubs.items())]
        b = self.broker
        return {
            "broker": {"running": b.running(), "store": b.store, "port": b.port,
                       "ack_timeout": b.ack_timeout,
                       "uptime_s": int(time.time() - b.started_at) if b.started_at and b.running() else 0},
            "feeds": {"on": self.feeds_on, "interval": self.feed_interval},
            "subscribers": subs, "publishers": pubs, "metrics": st,
            "storage": {k: v for k, v in storage.items() if k != "per_client"},
        }


# ===================================================================== storage

def _ro(db: Path) -> sqlite3.Connection:
    return sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)


def read_storage_summary(broker: BrokerProcess) -> Dict[str, Any]:
    if not broker.db.exists():
        return {}
    try:
        con = _ro(broker.db)
        try:
            total = con.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
            rows = con.execute("SELECT client_id, COUNT(*), COALESCE(SUM(acked),0) FROM deliveries "
                               "GROUP BY client_id").fetchall()
        finally:
            con.close()
    except sqlite3.Error:
        return {}
    per = {c: {"routed": r, "acked": a, "pending": r - a} for c, r, a in rows}
    return {"messages": total, "pending": sum(v["pending"] for v in per.values()), "per_client": per}


def read_storage_detail(broker: BrokerProcess, limit: int = 40) -> Dict[str, Any]:
    if broker.store != "sqlite":
        return {"available": False,
                "reason": "The broker is using the in-memory store, which lives inside the broker "
                          "process and is lost when it stops. Restart the broker with SQLite to inspect it."}
    if not broker.db.exists():
        return {"available": False, "reason": "No database yet. Start the broker."}
    try:
        con = _ro(broker.db)
        try:
            msgs = con.execute("SELECT seq, msg_id, topic, payload, publisher_id, timestamp FROM messages "
                               "ORDER BY seq DESC LIMIT ?", (limit,)).fetchall()
            ids = [m[1] for m in msgs]
            dl: Dict[str, List[Dict[str, Any]]] = {}
            if ids:
                q = ",".join("?" * len(ids))
                for cid, mid, acked in con.execute(
                        f"SELECT client_id, msg_id, acked FROM deliveries WHERE msg_id IN ({q})", ids):
                    dl.setdefault(mid, []).append({"client": cid, "acked": bool(acked)})
            subs = con.execute("SELECT client_id, pattern FROM subscriptions ORDER BY client_id, pattern").fetchall()
            per = con.execute("SELECT client_id, COUNT(*), COALESCE(SUM(acked),0) FROM deliveries "
                              "GROUP BY client_id ORDER BY client_id").fetchall()
            total = con.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        finally:
            con.close()
    except sqlite3.Error as exc:
        return {"available": False, "reason": f"Could not read the database: {exc}"}
    out_msgs = []
    for seq, mid, topic, payload, pub, ts in msgs:
        try:
            payload = json.loads(payload)
        except (TypeError, ValueError):
            pass
        out_msgs.append({"seq": seq, "msg_id": mid, "topic": topic, "payload": payload,
                         "publisher": pub, "timestamp": ts,
                         "deliveries": sorted(dl.get(mid, []), key=lambda d: d["client"])})
    subs_map: Dict[str, List[str]] = {}
    for c, p in subs:
        subs_map.setdefault(c, []).append(p)
    return {"available": True, "file": str(broker.db.relative_to(ROOT)), "total_messages": total,
            "messages": out_msgs, "subscriptions": subs_map,
            "per_client": [{"client": c, "routed": r, "acked": a, "pending": r - a} for c, r, a in per]}


# ===================================================================== raw protocol

def raw_exchange(host: str, port: int, lines: List[str], wait: float = 0.6) -> List[Dict[str, Any]]:
    """Send hand-written lines to the broker on a fresh connection and record
    everything that comes back. Lines are sent as typed, so invalid JSON is
    allowed: that is how you see the broker's validation errors."""
    transcript: List[Dict[str, Any]] = []
    try:
        sock = socket.create_connection((host, port), timeout=2)
    except OSError as exc:
        return [{"dir": "info", "text": f"cannot reach the broker on {host}:{port} ({exc})"}]
    sock.settimeout(0.05)
    buf = b""

    def drain(seconds: float) -> None:
        nonlocal buf
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            try:
                chunk = sock.recv(65536)
            except socket.timeout:
                continue
            except OSError:
                transcript.append({"dir": "info", "text": "connection closed by the broker"})
                return
            if not chunk:
                transcript.append({"dir": "info", "text": "connection closed by the broker"})
                return
            buf += chunk
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                text = line.decode("utf-8", "replace")
                try:
                    transcript.append({"dir": "in", "frame": json.loads(text)})
                except ValueError:
                    transcript.append({"dir": "in", "text": text})

    try:
        for line in lines:
            line = line.strip()
            if not line:
                continue
            try:
                sock.sendall(line.encode("utf-8") + b"\n")
            except OSError:
                transcript.append({"dir": "info", "text": "connection closed by the broker"})
                break
            try:
                transcript.append({"dir": "out", "frame": json.loads(line)})
            except ValueError:
                transcript.append({"dir": "out", "text": line})
            drain(0.25)
        drain(wait)
    finally:
        sock.close()
    return transcript


# ===================================================================== http

def port_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=0.3):
            return True
    except OSError:
        return False


def clean_state() -> None:
    """Empty the dashboard's state folder (database and seen-ID files). The
    folder itself stays, because it is this process's working directory."""
    STATE_DIR.mkdir(exist_ok=True)
    for child in STATE_DIR.iterdir():
        try:
            if child.is_dir():
                shutil.rmtree(child, ignore_errors=True)
            else:
                child.unlink()
        except OSError:
            pass


SYSTEM = None  # type: Optional[System]


class Handler(BaseHTTPRequestHandler):
    server_version = "PubSubDashboard/1.0"

    def log_message(self, fmt: str, *args: Any) -> None:     # keep the console quiet
        pass

    def _json(self, code: int, obj: Any) -> None:
        body = json.dumps(obj, default=str).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self) -> Dict[str, Any]:
        n = int(self.headers.get("Content-Length") or 0)
        if not n:
            return {}
        data = json.loads(self.rfile.read(n).decode("utf-8"))
        return data if isinstance(data, dict) else {}

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        if path in ("/", "/index.html"):
            body = (STATIC / "index.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif path == "/api/state":
            self._json(200, SYSTEM.state())
        elif path == "/api/storage":
            self._json(200, read_storage_detail(SYSTEM.broker))
        elif path == "/api/events":
            self._events()
        else:
            self._json(404, {"ok": False, "error": "not found"})

    def _events(self) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        q = HUB.register()
        try:
            while True:
                try:
                    line = q.get(timeout=15)
                    self.wfile.write(f"data: {line}\n\n".encode("utf-8"))
                except queue.Empty:
                    self.wfile.write(b": keep-alive\n\n")
                self.wfile.flush()
        except (OSError, ValueError):
            pass
        finally:
            HUB.unregister(q)

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        try:
            b = self._body()
            result = self._route(path, b)
            self._json(200, {"ok": True, **(result or {})})
        except (ValueError, ProtocolError) as exc:
            msg = exc.message if isinstance(exc, ProtocolError) else str(exc)
            self._json(400, {"ok": False, "error": msg})
        except RuntimeError as exc:
            self._json(409, {"ok": False, "error": str(exc)})

    def _route(self, path: str, b: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        s = SYSTEM
        if path == "/api/publish":
            payload = b.get("payload")
            if isinstance(payload, str):
                text = payload.strip()
                try:
                    payload = json.loads(text) if text[:1] in "{[\"" else text
                except ValueError:
                    raise ValueError("the payload starts like JSON but is not valid JSON")
            if payload in (None, ""):
                raise ValueError("enter a payload")
            s.publish(str(b.get("publisher") or "stock-exchange"), str(b.get("topic", "")),
                      payload, int(b.get("count") or 1), bool(b.get("lose_puback")))
            return None
        if path == "/api/subscriber/add":
            pats = b.get("patterns")
            if isinstance(pats, str):
                pats = [p for p in re.split(r"[,\s]+", pats) if p]
            s.add_subscriber(str(b.get("id", "")).strip(), pats or [])
            return None
        m = re.fullmatch(r"/api/subscriber/([\w-]+)", path)
        if m:
            pats = b.get("patterns")
            if isinstance(pats, str):
                b["patterns"] = [p for p in re.split(r"[,\s]+", pats) if p]
            s.sub_action(str(b.get("id", "")), m.group(1), b)
            return None
        if path == "/api/broker/crash":
            s.broker.crash()
            return None
        if path == "/api/broker/start":
            store = b.get("store") or s.broker.store
            if store not in ("sqlite", "memory"):
                raise ValueError("store must be sqlite or memory")
            if store != s.broker.store and b.get("wipe"):
                clean_state()
            s.broker.start(store=store, ack_timeout=b.get("ack_timeout"))
            return None
        if path == "/api/feeds":
            s.feeds_on = bool(b.get("on"))
            if b.get("interval"):
                s.feed_interval = max(0.5, min(10.0, float(b["interval"])))
            HUB.emit("feeds", on=s.feeds_on, interval=s.feed_interval)
            return None
        if path == "/api/match":
            topic = P.validate_topic(b.get("topic"))
            subs = STATS.snapshot()["subscriptions"]
            hits = {c: [p for p in pats if topic_matches(p, topic)] for c, pats in subs.items()}
            return {"topic": topic, "matches": {c: p for c, p in hits.items() if p}}
        if path == "/api/raw":
            lines = b.get("lines")
            if isinstance(lines, str):
                lines = lines.splitlines()
            if not lines:
                raise ValueError("type at least one frame")
            return {"transcript": raw_exchange(s.host, s.port, [str(x) for x in lines][:20])}
        if path == "/api/reset":
            s.reset()
            return None
        raise ValueError("unknown request")


# ===================================================================== main

def main(argv: Optional[List[str]] = None) -> int:
    global HUB, SYSTEM
    ap = argparse.ArgumentParser(prog="python -m dashboard",
                                 description="Live control dashboard for the publish-subscribe system.")
    ap.add_argument("--port", type=int, default=5555, help="broker port (default 5555)")
    ap.add_argument("--web-port", type=int, default=8765, help="dashboard web port (default 8765)")
    ap.add_argument("--no-feeds", action="store_true", help="start with the price feeds paused")
    ap.add_argument("--no-browser", action="store_true", help="do not open the browser")
    args = ap.parse_args(argv)

    host = "127.0.0.1"
    if port_open(host, args.port):
        print(f"Something is already listening on {host}:{args.port} (another broker or the demo "
              f"launcher?). Close it, or use --port.")
        return 1

    HUB = Hub()
    clean_state()
    os.chdir(STATE_DIR)                       # subscribers keep their seen-ID files here
    sys.stdout = _StdoutRouter(sys.stdout)
    handler = ClientLogHandler()
    for name in ("subscriber", "publisher"):
        lg = logging.getLogger(name)
        lg.setLevel(logging.INFO)
        lg.addHandler(handler)
        lg.propagate = False

    try:
        web = ThreadingHTTPServer((host, args.web_port), Handler)
    except OSError:
        print(f"The dashboard web port {args.web_port} is in use. Use --web-port.")
        return 1
    web.daemon_threads = True
    SYSTEM = System(host, args.port)
    threading.Thread(target=web.serve_forever, name="web", daemon=True).start()
    url = f"http://{host}:{args.web_port}/"

    try:
        SYSTEM.boot(feeds=not args.no_feeds)
    except RuntimeError as exc:
        print(f"Could not start the broker: {exc}")
        web.shutdown()
        return 1
    print(f"\n  Pub/Sub dashboard running at {url}\n"
          f"  Broker on {host}:{args.port} (SQLite: {STATE_DIR.name}{os.sep}dashboard.db)\n"
          f"  Press Ctrl+C here to stop everything.\n", flush=True)
    if not args.no_browser:
        webbrowser.open(url)
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\n  Stopping...", flush=True)
    finally:
        SYSTEM.shutdown()
        web.shutdown()
    return 0
