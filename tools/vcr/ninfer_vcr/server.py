"""Bounded local JSONL tailer and same-origin HTTP viewer, using only stdlib."""

from __future__ import annotations

import json
import mimetypes
import threading
import time
from collections import Counter, OrderedDict, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from .trace import MAX_LINE_BYTES, TERMINAL, TraceError, decode_event, perfetto, read_events


class CaptureStore:
    def __init__(self, source: Path, *, max_events: int = 50_000,
                 max_bytes: int = 64 << 20, max_checkpoints: int = 4096,
                 source_mode: str = "live"):
        if max_events < 16 or max_bytes < 4096 or max_checkpoints < 16:
            raise ValueError("capture bounds must be positive and usable")
        self.source = source
        if source_mode not in {"live", "offline", "simulation"}:
            raise ValueError("source_mode must be live, offline, or simulation")
        self.source_mode = source_mode
        self.max_events, self.max_bytes = max_events, max_bytes
        self.max_checkpoints = max_checkpoints
        self.lock = threading.RLock()
        self.events: deque[tuple[int, dict[str, Any], int]] = deque()
        self.retained_capture_counts: Counter[str] = Counter()
        self.cursor = self.floor = self.bytes = self.evicted = 0
        self.checkpoints: OrderedDict[tuple[str, ...], dict[str, Any]] = OrderedDict()
        self.captures: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self.capture_clock: dict[str, tuple[float, float]] = {}
        self.ended: set[str] = set()
        self.loss_count = self.parse_errors = self.checkpoint_losses = 0
        self.error = ""
        self.file_present = False
        self.last_ingest: float | None = None
        self.stop = threading.Event()
        self.thread: threading.Thread | None = None
        self.rotation_count = 0
        self.io_error = False
        self.source_truncated = False

    def _checkpoint_key(self, event: dict[str, Any]) -> tuple[str, ...] | None:
        cid, kind = event["capture_id"], event["type"]
        eid = event.get("engine_id", "")
        if kind == "request_state":
            return cid, eid, "request", event["request_id"]
        if kind in {"step_begin", "step_end"}:
            return cid, eid, "step", event["step_id"]
        if kind in {"counters", "engine_start"}:
            return cid, eid, kind
        return None

    def _evict(self, event: dict[str, Any]) -> None:
        """Retain only the state at the ring's left edge, never future state."""
        kind, cid = event["type"], event["capture_id"]
        if kind in {"loss", "capture_end"}:
            for key in list(self.checkpoints):
                if key[0] == cid:
                    del self.checkpoints[key]
            return
        key = self._checkpoint_key(event)
        if key is None:
            return
        if kind == "step_end" or (kind == "request_state" and event["state"] in TERMINAL):
            self.checkpoints.pop(key, None)
        else:
            # A valid event can omit unchanged optional correlation fields. Keep the
            # latest state and earlier labels together at the retention boundary.
            self.checkpoints[key] = ({**self.checkpoints.get(key, {}), **event}
                                     if kind == "request_state" else event)
            self.checkpoints.move_to_end(key)
        while len(self.checkpoints) > self.max_checkpoints:
            self.checkpoints.popitem(last=False)
            self.checkpoint_losses += 1

    def append(self, event: dict[str, Any]) -> None:
        size = len(json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode())
        with self.lock:
            self.cursor += 1
            self.source_truncated = self.source_truncated or bool(event.get("snapshot") or event.get("truncated"))
            self.events.append((self.cursor, event, size))
            self.retained_capture_counts[event["capture_id"]] += 1
            self.bytes += size
            now = time.monotonic()
            self.last_ingest = now
            cid, kind = event["capture_id"], event["type"]
            if kind == "capture_start":
                self.captures[cid] = event
                wall = event.get("wall_unix_us")
                base = (max(event["ts_us"], time.time() * 1_000_000 - wall)
                        if self.source_mode != "offline" and isinstance(wall, (int, float))
                        else event["ts_us"])
                self.capture_clock[cid] = base, now
                self.ended.discard(cid)
            if cid not in self.capture_clock:
                self.capture_clock[cid] = event["ts_us"], now
            base, at = self.capture_clock[cid]
            if self.source_mode == "offline":
                self.capture_clock[cid] = max(base, event["ts_us"]), now
            elif event["ts_us"] > base + max(0, now - at) * 1_000_000:
                self.capture_clock[cid] = event["ts_us"], now
            if kind == "capture_end":
                self.ended.add(cid)
                self.capture_clock[cid] = event["ts_us"], now
            if kind == "loss":
                self.loss_count += int(event.get("dropped", event.get("count", 1)))
            while self.events and (len(self.events) > self.max_events or self.bytes > self.max_bytes):
                cursor, previous, previous_size = self.events.popleft()
                self._evict(previous)
                self.retained_capture_counts[previous["capture_id"]] -= 1
                if self.retained_capture_counts[previous["capture_id"]] == 0:
                    del self.retained_capture_counts[previous["capture_id"]]
                self.floor = cursor
                self.bytes -= previous_size
                self.evicted += 1
            # Captures/clock maps must also be bounded across repeated model/server restarts.
            retained_captures = set(self.retained_capture_counts)
            retained_captures.update(key[0] for key in self.checkpoints)
            for old in list(self.captures):
                if old not in retained_captures:
                    self.captures.pop(old, None)
                    self.capture_clock.pop(old, None)
                    self.ended.discard(old)

    def _status(self) -> dict[str, Any]:
        now = time.monotonic()
        clocks = {cid: ts + (0 if cid in self.ended or self.source_mode == "offline"
                            else max(0, now - at) * 1_000_000)
                  for cid, (ts, at) in self.capture_clock.items()}
        live = bool(self.captures) and any(cid not in self.ended for cid in self.captures)
        age = None if self.last_ingest is None else (now - self.last_ingest) * 1000
        source_state = "error" if self.error else ("offline" if self.source_mode == "offline" and self.file_present else
                       "live" if live and self.file_present else
                       "ended" if self.captures and not live else "waiting")
        return {"source": str(self.source), "source_state": source_state,
                "source_mode": self.source_mode,
                "connected": self.file_present and not self.error,
                "last_event_age_ms": age,
                "stale": bool(self.source_mode != "offline" and live and age is not None and age > 5000),
                "capture_now_us": clocks, "loss_count": self.loss_count,
                "parse_errors": self.parse_errors, "error": self.error,
                "truncated": bool(self.evicted or self.source_truncated),
                "source_truncated": self.source_truncated, "evicted_events": self.evicted,
                "retained_events": len(self.events), "retained_bytes": self.bytes,
                "checkpoint_losses": self.checkpoint_losses, "rotation_count": self.rotation_count,
                "demo": self.source_mode == "simulation"}

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            present_starts = {e["capture_id"] for _, e, _ in self.events if e["type"] == "capture_start"}
            prefix = [dict(e, snapshot=True) for cid, e in self.captures.items() if cid not in present_starts]
            prefix.extend(dict(e, snapshot=True) for e in self.checkpoints.values())
            # The checkpoint is from evicted records only, so it precedes every retained record.
            prefix.sort(key=lambda e: (e["capture_id"], e["ts_us"], e.get("seq", 0)))
            return {"schema_version": 1, "cursor": self.cursor,
                    "captures": list(self.captures.values()),
                    "events": prefix + [e for _, e, _ in self.events], "status": self._status()}

    def since(self, cursor: int, limit: int = 4096) -> dict[str, Any]:
        with self.lock:
            reset = cursor < self.floor or cursor > self.cursor
            if reset:
                return {"schema_version": 1, "cursor": self.cursor, "reset": True,
                        "events": [], "status": self._status()}
            found = [(c, e) for c, e, _ in self.events if c > cursor][:limit]
            return {"schema_version": 1, "cursor": found[-1][0] if found else cursor,
                    "reset": False, "events": [e for _, e in found], "status": self._status()}

    def _invalid_line(self, message: str) -> None:
        with self.lock:
            self.parse_errors += 1
            self.error = message
            # Invalid records can hide transitions. Emit a visible discontinuity per open capture.
            clocks = self._status()["capture_now_us"]
            active = [(cid, clocks[cid]) for cid in self.capture_clock if cid not in self.ended]
        for cid, ts in active:
            self.append({"schema_version": 1, "capture_id": cid, "type": "loss",
                         "ts_us": ts, "dropped": 1, "reason": "invalid_record", "message": message})

    def _tail(self) -> None:
        stream = None
        identity = None
        pending = b""
        discard_line = False
        try:
            while not self.stop.is_set():
                try:
                    stat = self.source.stat()
                    current_identity = stat.st_dev, stat.st_ino
                    replaced = stream is not None and (current_identity != identity or stat.st_size < stream.tell())
                    if stream is None or replaced:
                        if stream is not None:
                            stream.close()
                            self._invalid_line("source was rotated or truncated; prior open intervals are incomplete")
                            with self.lock:
                                self.rotation_count += 1
                        stream = self.source.open("rb")
                        identity = current_identity
                        pending, discard_line = b"", False
                    with self.lock:
                        self.file_present = True
                    chunk = stream.read(256 << 10)
                    with self.lock:
                        if self.io_error:
                            self.error = ""
                            self.io_error = False
                    if not chunk:
                        self.stop.wait(0.05)
                        continue
                    pending += chunk
                    while b"\n" in pending:
                        line, pending = pending.split(b"\n", 1)
                        if discard_line:
                            discard_line = False
                            continue
                        if not line.strip():
                            continue
                        try:
                            event = decode_event(line)
                        except TraceError as exc:
                            self._invalid_line(str(exc))
                            continue
                        self.append(event)
                        with self.lock:
                            # Historical parse/loss counters remain visible. A recovered
                            # source must not stay permanently disconnected in the UI.
                            self.error = ""
                    if len(pending) > MAX_LINE_BYTES:
                        self._invalid_line("record exceeds the maximum line size")
                        pending = b""
                        discard_line = True
                except FileNotFoundError:
                    with self.lock:
                        self.file_present = False
                    self.stop.wait(0.1)
                except OSError as exc:
                    with self.lock:
                        self.error = str(exc)
                        self.io_error = True
                    self.stop.wait(0.5)
        finally:
            if stream is not None:
                stream.close()

    def start(self) -> None:
        if self.source_mode == "offline":
            raise RuntimeError("offline recordings are loaded once; use load_offline")
        if self.thread is not None:
            raise RuntimeError("tailer already started")
        self.thread = threading.Thread(target=self._tail, name="ninfer-vcr-tail", daemon=True)
        self.thread.start()

    def load_offline(self) -> None:
        """Read a bounded JSONL/gzip window and freeze its clock without inventing closure."""
        if self.source_mode != "offline" or self.thread is not None or self.cursor:
            raise RuntimeError("load_offline needs a fresh offline store")
        for event in read_events(self.source):
            self.append(event)
        self.file_present = True

    def close(self) -> None:
        self.stop.set()
        if self.thread is not None:
            self.thread.join(timeout=2)


def make_server(store: CaptureStore, host: str = "127.0.0.1", port: int = 8765,
                assets: Path | None = None, *, telemetry: Any = None) -> ThreadingHTTPServer:
    root = (assets or Path(__file__).resolve().parent.parent / "web").resolve()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:
            pass

        def send_bytes(self, body: bytes, content_type: str, *, filename: str = "",
                       code: int = 200) -> None:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if filename:
                self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def send_json(self, obj: Any, *, filename: str = "", code: int = 200) -> None:
            self.send_bytes(json.dumps(obj, ensure_ascii=False, separators=(",", ":"),
                                       allow_nan=False).encode(), "application/json; charset=utf-8",
                            filename=filename, code=code)

        def do_GET(self) -> None:
            url = urlsplit(self.path)
            if url.path == "/api/snapshot":
                self.send_json(store.snapshot())
            elif url.path == "/api/events":
                try:
                    after = int(parse_qs(url.query).get("after", ["0"])[0])
                    if after < 0:
                        raise ValueError("negative cursor")
                except ValueError:
                    self.send_json({"error": "after must be a nonnegative integer"}, code=400)
                    return
                self.send_json(store.since(after))
            elif url.path == "/api/export":
                snap = store.snapshot()
                self.send_json(perfetto(snap["events"], now_us=snap["status"]["capture_now_us"],
                                        truncated=snap["status"]["truncated"]),
                               filename="ninfer-trace.perfetto.json")
            elif url.path == "/api/raw":
                snap = store.snapshot()
                # Keep the retained-window scope in the downloaded data, including
                # when older captures were evicted entirely and no checkpoint remains.
                records = [dict(e, export_scope="retained_window",
                                truncated=snap["status"]["truncated"])
                           if e["type"] == "capture_start" else e for e in snap["events"]]
                raw = "".join(json.dumps(e, ensure_ascii=False, separators=(",", ":")) + "\n"
                              for e in records)
                self.send_bytes(raw.encode(), "application/x-ndjson; charset=utf-8",
                                filename="ninfer-trace-window.jsonl")
            elif url.path == "/api/health":
                self.send_json({"ok": True, "schema_version": 1})
            elif url.path == "/api/telemetry":
                self.send_json(telemetry.snapshot() if telemetry is not None else {
                    "schema_version": 1, "mode": "off", "state": "disabled", "simulated": False,
                    "sampled_at_unix_ms": None, "last_attempt_at_unix_ms": None,
                    "age_ms": None, "stale": False, "error": None, "devices": [], "history": [],
                })
            else:
                names = {"/": "index.html", "/index.html": "index.html", "/app.mjs": "app.mjs",
                         "/model.mjs": "model.mjs", "/style.css": "style.css"}
                name = names.get(url.path)
                if not name or not (root / name).is_file():
                    self.send_json({"error": "not found"}, code=404)
                    return
                content_type = "text/javascript" if name.endswith(".mjs") else (
                    mimetypes.guess_type(name)[0] or "application/octet-stream")
                self.send_bytes((root / name).read_bytes(), content_type + "; charset=utf-8")

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    return server
