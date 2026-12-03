#!/usr/bin/env python3
"""Browser acceptance checks against the real companion HTTP server.

Run with a Python environment containing Playwright and its Chromium browser:
    python tools/vcr/web/browser_checks.py
Use --browser /path/to/chrome for an existing browser. --native-trace FILE also
loads a trace produced by the native scheduler harness. All other test events
are deliberately synthetic; these checks do not establish CUDA execution.
"""

from __future__ import annotations

import argparse
import copy
import json
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ninfer_vcr.server import CaptureStore, make_server


def event(kind: str, ts: int, **fields):
    return {"schema_version": 1, "capture_id": "browser-synthetic-capture",
            "engine_id": "e1", "type": kind, "ts_us": ts, **fields}


def state(ts, request, name, lane=-1, **fields):
    return event("request_state", ts, request_id=request, state=name, lane=lane, **fields)


class Viewer:
    def __init__(self, browser, events, *, max_events=50000, telemetry=None, wait_events=True, source_mode="live"):
        self.directory = tempfile.TemporaryDirectory(prefix="ninfer-vcr-browser-")
        self.path = Path(self.directory.name) / "synthetic.jsonl"
        self.path.write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
        self.store = CaptureStore(self.path, max_events=max_events, source_mode=source_mode)
        if source_mode == "offline":
            self.store.load_offline()
        else:
            self.store.start()
        self.server = make_server(self.store, port=0, telemetry=telemetry)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.page = browser.new_page(viewport={"width": 1440, "height": 1100})
        self.errors = []
        self.page.on("pageerror", lambda error: self.errors.append(str(error)))
        self.page.add_init_script("""
            window.__paintedText = [];
            const originalClear = CanvasRenderingContext2D.prototype.clearRect;
            CanvasRenderingContext2D.prototype.clearRect = function(...args) {
              window.__paintedText = []; return originalClear.apply(this, args);
            };
            const originalText = CanvasRenderingContext2D.prototype.fillText;
            CanvasRenderingContext2D.prototype.fillText = function(text,...args) {
              window.__paintedText.push(String(text)); return originalText.call(this,text,...args);
            };
        """)
        self.page.goto(self.url)
        if wait_events:
            self.page.wait_for_function("document.getElementById('metric-events').textContent.includes('retained')")

    def append(self, events):
        with self.path.open("a", encoding="utf-8") as stream:
            for e in events:
                stream.write(json.dumps(e) + "\n")

    def close(self):
        self.page.close()
        self.server.shutdown()
        self.server.server_close()
        self.store.close()
        self.thread.join(timeout=2)
        self.directory.cleanup()


def finished_events(*, scope="exact"):
    return [event("capture_start", 0, wall_unix_us=int(time.time() * 1e6)),
            event("engine_start", 0, family="synthetic-browser-test", max_concurrency=2),
            state(100000, "a", "queued", agent_id="Research agent", external_id="request-a", session_id="session-1"),
            state(200000, "b", "queued", agent_id="Coding agent", external_id="request-b", session_id="session-1"),
            state(400000, "a", "prefill_ready", 0),
            event("step_begin", 500000, step_id="prefill-a", phase="prefill", scope="exact", members=[{"request_id": "a", "lane": 0}]),
            event("step_end", 1100000, step_id="prefill-a", success=True, prompt_tokens=2048),
            state(1100000, "a", "decode_ready", 0), state(1200000, "b", "prefill_ready", 1),
            event("step_begin", 1300000, step_id="prefill-b", phase="prefill", scope="exact", members=[{"request_id": "b", "lane": 1}]),
            event("step_end", 1800000, step_id="prefill-b", success=True, prompt_tokens=1024),
            state(1800000, "b", "decode_ready", 1),
            event("step_begin", 2100000, step_id="decode-ab", phase="decode", scope=scope, members=[{"request_id": "a", "lane": 0}, {"request_id": "b", "lane": 1}]),
            event("step_end", 2900000, step_id="decode-ab", success=True, generated_tokens=4),
            state(3100000, "a", "completed", 0, generated_tokens=3), state(3300000, "b", "completed", 1, generated_tokens=3),
            event("capture_end", 3500000, complete=True)]


def check_finished(browser, screenshot=None):
    viewer = Viewer(browser, finished_events())
    try:
        page = viewer.page
        page.wait_for_function("document.getElementById('metric-completed').textContent==='2'")
        assert page.locator("#demo-badge").is_visible()
        assert page.locator("#request-select option").count() == 3
        # Hit the actual shared decode bar, then follow its member to a request.
        box = page.locator("#timeline").bounding_box()
        label_width = 205 if box["width"] >= 900 else 185
        x = label_width + 10 + (2500000 - 15000) / 3570000 * (box["width"] - label_width - 20)
        page.locator("#timeline").click(position={"x": x, "y": 90})
        page.wait_for_function("document.getElementById('details').textContent.includes('Batch membership')")
        assert page.locator("#details .member-list button").count() == 2
        page.locator("#details .member-list button").first.focus()
        page.wait_for_timeout(700)
        assert page.evaluate("document.activeElement.textContent.includes('Research agent')"), "polling replaced focused inspector control"
        page.keyboard.press("Enter")
        page.wait_for_function("document.getElementById('details').textContent.includes('Research agent')")
        page.select_option("#request-select", index=1)
        page.wait_for_function("document.getElementById('details').textContent.includes('Research agent')")
        assert "session-1" in page.locator("#details").inner_text()
        assert "Observed lifecycle states" in page.locator("#details").text_content()
        assert "Exact recorded work" in page.locator("#details").text_content()
        assert "600.0 ms" in page.locator("#details .phase-totals").nth(1).inner_text()
        page.select_option("#request-sort", "queue")
        page.wait_for_function("document.querySelector('#request-rows tr')?.dataset.requestId==='b'")
        assert page.locator("#request-rows tr").count() == 2
        page.locator("#request-rows tr").first.locator(".jump-button").click()
        page.wait_for_function("document.getElementById('details').textContent.includes('Coding agent')")
        assert page.locator("#live-button").get_attribute("aria-pressed") == "false"
        assert page.locator("#view-agents").get_attribute("aria-pressed") == "true"
        page.click("#live-button")
        page.click("#view-lanes")
        assert page.locator("#view-lanes").get_attribute("aria-pressed") == "true"
        page.fill("#filter", "Coding")
        page.wait_for_function("document.getElementById('request-select').options.length===2")
        page.wait_for_function("document.querySelectorAll('#request-rows tr').length===1")
        assert page.locator("#request-rows").inner_text().startswith("Coding agent")
        page.fill("#filter", "")
        page.click("#pause-button")
        assert page.locator("#live-button").get_attribute("aria-pressed") == "false"
        page.click("#zoom-in")
        assert page.locator("#window-select").input_value() != "all"
        page.click("#live-button")
        assert page.locator("#live-button").get_attribute("aria-pressed") == "true"
        with page.expect_download() as response:
            page.click("[data-testid=export]")
        export = json.loads(Path(response.value.path()).read_text())
        assert export["traceEvents"]
        assert any(e.get("ph") == "X" and "decode" in e.get("name", "").lower() for e in export["traceEvents"])
        assert not viewer.errors, viewer.errors
        if screenshot:
            page.select_option("#window-select", "all")
            page.click("#view-agents")
            page.wait_for_timeout(200)
            page.screenshot(path=str(screenshot), full_page=True)
        page.set_viewport_size({"width": 390, "height": 844})
        page.wait_for_timeout(200)
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1"), "mobile horizontal overflow"
        assert page.locator("[data-testid=export]").is_visible()
    finally:
        viewer.close()


def check_large_capture_jump(browser):
    events = [event("capture_start", 0), event("engine_start", 0, family="synthetic-browser-test", max_concurrency=2)]
    events.extend(state(i + 1, f"request-{i}", "queued", agent_id="Burst agent", external_id=f"request-{i}")
                  for i in range(1010))
    events.append(event("capture_end", 1000000, complete=False))
    viewer = Viewer(browser, events)
    try:
        page = viewer.page
        page.wait_for_function("document.querySelector('#request-rows tr')?.dataset.requestId==='request-1009'")
        assert page.locator("#request-rows tr").count() == 200
        assert "Showing 200 of 1,010" in page.locator("#request-limit").inner_text()
        page.locator("#request-rows tr").first.locator(".jump-button").click()
        page.wait_for_function("window.__paintedText.includes('request-1009')")
        assert "request-1009" in page.locator("#details").inner_text()
        assert "request-1009" in page.locator("#request-select option:checked").inner_text()
        assert page.locator("#live-button").get_attribute("aria-pressed") == "false"
        assert not viewer.errors, viewer.errors
    finally:
        viewer.close()


def check_live(browser):
    viewer = Viewer(browser, [event("capture_start", 0, wall_unix_us=int(time.time() * 1e6)),
                             event("engine_start", 1, family="synthetic-browser-test", max_concurrency=1),
                             state(2, "live-a", "queued", agent_id="Live agent")], max_events=16)
    try:
        page = viewer.page
        page.wait_for_function("document.getElementById('metric-queued').textContent==='1'")
        assert page.locator("#queue-list").inner_text().startswith("Live agent")
        assert page.locator("#lane-cards").inner_text().count("Unoccupied") == 1
        page.click("#pause-button")
        page.wait_for_timeout(200)
        before = page.locator("#metric-time").inner_text()
        viewer.append([state(1000, "live-a", "prefill_ready", 0),
                       event("step_begin", 1100, step_id="live-prefill", phase="prefill", scope="exact", members=[{"request_id": "live-a", "lane": 0}])])
        page.wait_for_function("document.getElementById('metric-events').textContent.startsWith('5 ')")
        assert page.locator("#metric-time").inner_text() == before, "paused cursor advanced"
        page.click("#live-button")
        page.wait_for_function("document.getElementById('metric-active').textContent==='1'")
        page.wait_for_function("document.getElementById('lane-cards').textContent.includes('Live agent')")
        assert "Prefill ready" in page.locator("#lane-cards").inner_text()
        page.route("**/api/events?*", lambda route: route.abort())
        page.wait_for_function("document.getElementById('connection').textContent.includes('Disconnected')")
        assert page.locator("#request-select option").count() == 2, "disconnect erased capture"
        # Overflow the companion's bounded ring while disconnected. Reconnection must
        # consume an authoritative snapshot, including carry-in state, not silently skip.
        replacement = []
        for i in range(20):
            replacement.extend([state(200000 + i * 1000, f"later-{i}", "queued"),
                                state(200100 + i * 1000, f"later-{i}", "cancelled")])
        viewer.append(replacement)
        page.unroute("**/api/events?*")
        page.wait_for_function("!document.getElementById('connection').textContent.includes('Disconnected')", timeout=10000)
        page.wait_for_function("document.getElementById('notice').textContent.includes('Earlier history')")
        assert page.locator("#request-select option").filter(has_text="Live agent").count() == 1
        viewer.append([event("loss", 400000, count=3)])
        page.wait_for_function("document.getElementById('notice').textContent.includes('3 events lost')")
        page.wait_for_function("document.getElementById('lane-cards').textContent.includes('Unconfirmed')")
        assert not viewer.errors, viewer.errors
    finally:
        viewer.close()


def check_round_membership(browser):
    for phase in ("decode", "draft"):
        events = finished_events(scope="round")
        for e in events:
            if e.get("phase") == "decode":
                e["phase"] = phase
        viewer = Viewer(browser, events)
        try:
            page = viewer.page
            label = phase.title() + " round"
            page.wait_for_function("label=>window.__paintedText.some(t=>t.includes(label))", arg=label)
            rendered = page.evaluate("label=>window.__paintedText.filter(t=>t.includes(label))", label)
            assert len(rendered) == 1, f"broad round painted as per-request execution: {rendered}"
            page.click("#view-lanes")
            page.wait_for_timeout(200)
            rendered = page.evaluate("label=>window.__paintedText.filter(t=>t.includes(label))", label)
            assert len(rendered) == 1, f"broad round painted as per-lane execution: {rendered}"
            page.select_option("#request-select", index=1)
            page.wait_for_function("document.getElementById('details').textContent.includes('Broader rounds')")
            phases = page.locator("#details .phase-totals").nth(1).inner_text()
            assert phase.title() not in phases, f"round became exact phase total: {phases}"
            assert not viewer.errors, viewer.errors
        finally:
            viewer.close()


class ScriptedTelemetry:
    """Browser-only provider: production collector parsing has separate tests."""
    def __init__(self):
        self.packet = {
            "schema_version": 1, "mode": "simulated", "state": "ok", "simulated": True,
            "sampled_at_unix_ms": int(time.time() * 1000), "age_ms": 10, "stale": False, "error": None,
            "devices": [
                {"uuid": "GPU-A", "index": 0, "name": "RTX 4090 test fixture", "utilization_percent": 0,
                 "memory_used_mib": 24576, "memory_total_mib": 49152, "temperature_c": None,
                 "power_w": 0, "power_limit_w": 450, "sm_clock_mhz": 210},
                {"uuid": "GPU-B", "index": 1, "name": "RTX 5070 Ti test fixture", "utilization_percent": 42,
                 "memory_used_mib": 2048, "memory_total_mib": 16384, "temperature_c": 43,
                 "power_w": 61.5, "power_limit_w": None, "sm_clock_mhz": 1800},
            ], "history": [],
        }
        first = {"ts_unix_ms": 1000, "valid": True, "devices": copy.deepcopy(self.packet["devices"])}
        gap = {"ts_unix_ms": 2000, "valid": False, "devices": []}
        recovered = {"ts_unix_ms": 3000, "valid": True, "devices": copy.deepcopy(self.packet["devices"])}
        self.packet["history"] = [first, gap, recovered]

    def snapshot(self):
        return copy.deepcopy(self.packet)


def check_request_navigation_and_telemetry(browser):
    provider = ScriptedTelemetry()
    viewer = Viewer(browser, finished_events(), telemetry=provider)
    try:
        page = viewer.page
        page.wait_for_function("document.querySelectorAll('.gpu-card').length===2")
        assert page.locator("#gpu-source").inner_text() == "SIMULATED GPU"
        assert "48.0 GiB" in page.locator('[data-uuid="GPU-A"]').inner_text()
        assert "0 %" in page.locator('[data-uuid="GPU-A"]').inner_text(), "genuine zero hidden"
        assert "0.0 W" in page.locator('[data-uuid="GPU-A"]').inner_text()
        assert page.locator('[data-uuid="GPU-A"] .gpu-stats dd').nth(2).inner_text() == "—", "unsupported temperature became zero"
        assert "not the hardware history" in page.locator("#gpu-status").inner_text()
        assert page.locator('[data-uuid="GPU-A"] .gpu-sparkline polyline').count() == 2, "telemetry line bridged collection gap"
        provider.packet.update(state="error", stale=True, error="Simulated driver timeout", age_ms=9000)
        page.wait_for_function("document.getElementById('gpu-status').textContent.includes('STALE')")
        assert "48.0 GiB" in page.locator('[data-uuid="GPU-A"]').inner_text()
        assert page.locator("#connection").inner_text() == "Capture ended", "telemetry failure disconnected trace"
        provider.packet["devices"].reverse()
        provider.packet["devices"][1]["index"] = 1
        provider.packet["devices"][1]["utilization_percent"] = 81
        provider.packet.update(state="ok", stale=False, error=None, age_ms=5)
        page.wait_for_function("document.querySelector('[data-uuid=\"GPU-A\"]').textContent.includes('81 %')")
        assert "48.0 GiB" in page.locator('[data-uuid="GPU-A"]').inner_text(), "enumeration change swapped identities"
        assert "STALE" not in page.locator("#gpu-status").inner_text()
        page.check("#active-only")
        page.wait_for_function("document.querySelectorAll('#request-rows tr').length===0")
        assert "No active requests" in page.locator("#request-empty").inner_text()
        page.uncheck("#active-only")
        page.select_option("#request-sort", "agent")
        page.wait_for_function("document.querySelector('#request-rows tr')?.dataset.requestId==='b'")
        page.locator("#request-rows .text-button").first.focus()
        page.wait_for_timeout(650)
        assert page.evaluate("document.activeElement.textContent==='Coding agent'"), "poll replaced focused table button"
        page.keyboard.press("Enter")
        assert "Coding agent" in page.locator("#details").inner_text()
        page.set_viewport_size({"width": 390, "height": 844})
        page.wait_for_timeout(200)
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth + 1"), "new panels caused mobile overflow"
        assert not viewer.errors, viewer.errors
    finally:
        viewer.close()


def check_empty_state(browser):
    viewer = Viewer(browser, [], wait_events=False)
    try:
        page = viewer.page
        page.wait_for_function("document.getElementById('connection').textContent.includes('Waiting')")
        assert page.locator("#empty-state").is_visible()
        assert "--scheduler-trace-jsonl" in page.locator("#empty-state").inner_text()
        assert "demo --open" in page.locator("#empty-state").inner_text()
        page.wait_for_function("document.getElementById('gpu-source').textContent==='OFF'")
        assert "--gpu-telemetry auto" in page.locator("#gpu-status").inner_text()
        assert not viewer.errors, viewer.errors
    finally:
        viewer.close()


def check_capture_follow_and_offline(browser):
    viewer = Viewer(browser, finished_events())
    try:
        page = viewer.page
        original = page.locator("#capture-select").input_value()
        page.click("#pause-button")
        viewer.append([event("capture_start", 0, capture_id="next-cycle", wall_unix_us=int(time.time() * 1e6)),
                       event("engine_start", 0, capture_id="next-cycle", max_concurrency=2, family="synthetic-cycle"),
                       state(1, "next", "queued", capture_id="next-cycle")])
        page.wait_for_function("document.getElementById('capture-select').options.length===2")
        assert page.locator("#capture-select").input_value() == original, "new cycle changed paused capture"
        page.click("#live-button")
        page.wait_for_function("document.getElementById('capture-select').value==='next-cycle'")
        page.select_option("#capture-select", original)
        viewer.append([event("capture_start", 0, capture_id="third-cycle", wall_unix_us=int(time.time() * 1e6)),
                       event("engine_start", 0, capture_id="third-cycle", max_concurrency=2, family="synthetic-cycle"),
                       state(1, "third", "queued", capture_id="third-cycle")])
        page.wait_for_function("document.getElementById('capture-select').options.length===3")
        assert page.locator("#capture-select").input_value() == original, "manual history selection was overridden"
        page.click("#live-button")
        page.wait_for_function("document.getElementById('capture-select').value==='third-cycle'")
        assert not viewer.errors, viewer.errors
    finally:
        viewer.close()
    viewer = Viewer(browser, finished_events()[:-3], source_mode="offline")
    try:
        page = viewer.page
        page.wait_for_function("document.getElementById('connection').textContent==='Offline capture'")
        before = page.locator("#metric-time").inner_text()
        page.wait_for_timeout(650)
        assert page.locator("#metric-time").inner_text() == before, "offline incomplete capture clock advanced"
        assert "frozen" in page.locator("#mode-label").text_content()
        assert "no clean end" in page.locator("#notice").inner_text()
        assert not viewer.errors, viewer.errors
    finally:
        viewer.close()


def check_demo_cli(browser):
    """Exercise the shipped demo command, file producer, real API and browser together."""
    with tempfile.TemporaryDirectory(prefix="ninfer-vcr-demo-acceptance-") as directory:
        root = Path(directory)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        command = [sys.executable, str(Path(__file__).resolve().parents[1] / "ninfer-vcr.py"),
                   "demo", "--scenario", "recovery", "--duration", "2", "--once", "--port", str(port),
                   "--save", str(root / "demo.jsonl")]
        with (root / "server.log").open("w") as log:
            process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
            page = None
            try:
                url = f"http://127.0.0.1:{port}"
                deadline = time.monotonic() + 12
                while time.monotonic() < deadline:
                    if process.poll() is not None:
                        raise AssertionError((root / "server.log").read_text())
                    try:
                        with urllib.request.urlopen(url + "/api/health", timeout=.3):
                            break
                    except (OSError, urllib.error.URLError):
                        time.sleep(.05)
                else:
                    raise AssertionError("demo CLI did not start its HTTP service")
                page = browser.new_page(viewport={"width": 1440, "height": 1100})
                errors = []
                page.on("pageerror", lambda error: errors.append(str(error)))
                page.goto(url)
                page.wait_for_function("document.querySelectorAll('.gpu-card').length===2")
                page.wait_for_function("document.getElementById('connection').textContent==='Capture ended'")
                assert page.locator("#demo-badge").is_visible()
                assert page.locator("#gpu-source").inner_text() == "SIMULATED GPU"
                assert "events lost" in page.locator("#notice").inner_text()
                assert page.locator("#request-rows tr").count() == 5
                assert page.locator("#request-select option").count() == 6
                assert process.poll() is None, "--once must keep the completed viewer available"
                with urllib.request.urlopen(url + "/api/export") as response:
                    exported = json.load(response)
                assert "simulation" in json.dumps(exported), "export lost simulation provenance"
                assert not errors, errors
            finally:
                if page:
                    page.close()
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def check_native(browser, path, screenshot=None):
    events = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    viewer = Viewer(browser, events)
    try:
        page = viewer.page
        requests = {e["request_id"] for e in events if e["type"] == "request_state"}
        page.wait_for_function("document.getElementById('request-select').options.length > 1")
        assert page.locator("#request-select option").count() == len(requests) + 1
        page.select_option("#request-select", index=1)
        page.wait_for_function("document.getElementById('details').textContent.includes('Request ID')")
        assert not viewer.errors, viewer.errors
        if screenshot:
            page.screenshot(path=str(screenshot), full_page=True)
    finally:
        viewer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--browser", type=Path)
    parser.add_argument("--native-trace", type=Path)
    parser.add_argument("--screenshot", type=Path)
    args = parser.parse_args()
    try:
        from playwright.sync_api import sync_playwright
    except ImportError as error:
        parser.error(f"Playwright is required for browser checks: {error}")
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=str(args.browser) if args.browser else None,
                                            headless=True)
        try:
            print(f"Browser: Chromium {browser.version}")
            check_finished(browser, args.screenshot if not args.native_trace else None)
            print("PASS finished capture: selection, filter, lanes, pause, zoom, export, mobile layout")
            check_large_capture_jump(browser)
            print("PASS large capture: recent-request Jump reaches timeline and inspector beyond 500/1000 row limits")
            check_live(browser)
            print("PASS live ingestion: paused viewport, reconnect, expired cursor, carry-in labels, explicit loss")
            check_round_membership(browser)
            print("PASS decode/draft round candidates: engine-only work, no false request/lane execution")
            check_request_navigation_and_telemetry(browser)
            print("PASS request sorting/drilldown and GPU telemetry: 48GiB, zero/N/A, UUID identity, gaps, timeout/recovery, source labels")
            check_empty_state(browser)
            print("PASS empty capture: recording/demo guidance and optional telemetry setup")
            check_capture_follow_and_offline(browser)
            print("PASS capture navigation: paused/manual selection survives new cycles, live follows newest, offline clock stays frozen")
            check_demo_cli(browser)
            print("PASS shipped demo CLI: realtime native-fixture replay, simulated GPU, loss recovery, API/export and completed viewer")
            if args.native_trace:
                check_native(browser, args.native_trace, args.screenshot)
                print("PASS native-produced trace: requests and inspector")
        finally:
            browser.close()


if __name__ == "__main__":
    main()
