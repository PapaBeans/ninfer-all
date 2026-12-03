from __future__ import annotations

import gzip
import json
import queue
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from urllib.request import urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ninfer_vcr.demo import DemoProducer, scenario_events
from ninfer_vcr.server import CaptureStore, make_server
from ninfer_vcr.telemetry import TelemetryCollector
from ninfer_vcr.trace import perfetto, read_events, validate


def wait_for(predicate, timeout=5):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError("timed out waiting for observable condition")


class SimulationTests(unittest.TestCase):
    def test_retimed_native_scenario_keeps_membership_and_truthful_provenance(self):
        events = scenario_events(duration=3, capture_id="demo-1", wall_unix_us=100)
        result = validate(events, require_complete=True)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["requests"], 5)
        self.assertEqual(result["counts"]["step_begin"], 21)
        self.assertEqual(events[-1]["ts_us"], 3_000_000)
        self.assertEqual(events[0]["source_mode"], "simulation")
        self.assertTrue(events[0]["simulated"])
        self.assertIn("retimed", events[0]["timing"])
        self.assertEqual([e["seq"] for e in events], list(range(len(events))))
        self.assertEqual([e["ts_us"] for e in events], sorted(e["ts_us"] for e in events))
        self.assertTrue(any(e["type"] == "step_begin" and len(e["members"]) == 2 for e in events))
        self.assertTrue(any(e.get("state") == "cancelled" and e.get("lane") == -1 for e in events))
        self.assertTrue(any(e.get("state") == "error" for e in events))
        exported = perfetto(events)
        self.assertTrue(exported["otherData"]["captures"][0]["simulated"])
        self.assertEqual(exported["otherData"]["captures"][0]["source_mode"], "simulation")
        names = [e["args"]["name"] for e in exported["traceEvents"] if e["name"] == "process_name"]
        self.assertTrue(names and all("SIMULATED" in name for name in names))

    def test_recovery_scenario_exposes_loss_and_resnapshot_without_claiming_complete(self):
        events = scenario_events(scenario="recovery", duration=3)
        result = validate(events)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["lost_events"], 1)
        self.assertFalse(validate(events, require_complete=True)["ok"])
        loss_index = next(i for i, e in enumerate(events) if e["type"] == "loss")
        self.assertTrue(events[loss_index + 1]["resnapshot"])
        self.assertFalse(events[-1]["complete"])
        known = events[loss_index - 1]["ts_us"]
        converted = perfetto(events)
        lost = [e for e in converted["traceEvents"] if e["ph"] == "X" and e.get("args", {}).get("lost")]
        self.assertTrue(lost)
        self.assertTrue(all(e["ts"] + e["dur"] <= known for e in lost))

    def test_file_tailer_http_telemetry_and_export_use_production_pipeline(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "demo.jsonl"
            producer = DemoProducer(path, duration=0.3, once=True)
            store = CaptureStore(path, source_mode="simulation")
            telemetry = TelemetryCollector(mode="simulated", interval=0.05)
            server = make_server(store, port=0, telemetry=telemetry)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{server.server_port}"
            store.start()
            telemetry.start()
            producer.start()
            try:
                self.assertTrue(producer.finished.wait(3))
                self.assertIsNone(producer.error)
                wait_for(lambda: store.snapshot()["status"]["source_state"] == "ended")
                with urlopen(base + "/api/snapshot", timeout=2) as response:
                    snapshot = json.load(response)
                self.assertTrue(snapshot["status"]["demo"])
                self.assertTrue(validate(snapshot["events"], require_complete=True)["ok"])
                with urlopen(base + "/api/telemetry", timeout=2) as response:
                    gpu = json.load(response)
                self.assertTrue(gpu["simulated"])
                self.assertEqual(gpu["devices"][0]["memory_total_mib"], 49152)
                with urlopen(base + "/api/export", timeout=2) as response:
                    exported = json.load(response)
                self.assertTrue(any(e["name"] == "decode B2" for e in exported["traceEvents"]))
                with urlopen(base + "/api/raw", timeout=2) as response:
                    raw = [json.loads(line) for line in response.read().decode().splitlines()]
                self.assertTrue(validate(raw, require_complete=True)["ok"])
            finally:
                producer.close()
                telemetry.close()
                store.close()
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_demo_refuses_to_overwrite_and_invalid_duration(self):
        for duration in (0, -1, float("nan"), float("inf")):
            with self.subTest(duration=duration), self.assertRaises(ValueError):
                scenario_events(duration=duration)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "real.jsonl"
            path.write_text("keep this real capture", encoding="utf-8")
            producer = DemoProducer(path, duration=0.1)
            with self.assertRaises(FileExistsError):
                producer.start()
            self.assertEqual(path.read_text(), "keep this real capture")

    def test_multiple_demo_cycles_have_independent_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "demo.jsonl"
            producer = DemoProducer(path, duration=0.1)
            producer.start()
            wait_for(lambda: producer.cycles >= 2)
            producer.close()
            rows = list(read_events(path))
            self.assertTrue(validate(rows, require_complete=True)["ok"])
            starts = [e for e in rows if e["type"] == "capture_start"]
            self.assertGreaterEqual(len(starts), 2)
            self.assertEqual(len(starts), len({e["capture_id"] for e in starts}))


class OfflineAndRecoveryTests(unittest.TestCase):
    def test_complete_gate_honors_end_loss_and_retention_provenance(self):
        rows = scenario_events(duration=3)
        rows[-1].update(complete=False, dropped_events=2)
        report = validate(rows, require_complete=True)
        self.assertFalse(report["ok"])
        self.assertEqual(report["lost_events"], 2)
        self.assertIn("simulation", report["incomplete_captures"])
        exported = perfetto(rows)
        self.assertFalse(exported["otherData"]["captures"][0]["complete"])
        self.assertEqual(exported["otherData"]["captures"][0]["dropped_events"], 2)
        recovery = scenario_events(scenario="recovery", duration=3)
        self.assertEqual(validate(recovery)["lost_events"], 1)  # marker + summary count once
        store = CaptureStore(Path("unused"), max_events=16, source_mode="offline")
        for event in scenario_events(duration=3):
            store.append(event)
        self.assertTrue(store.snapshot()["status"]["truncated"])
        report = validate(store.snapshot()["events"], require_complete=True)
        self.assertFalse(report["ok"])
        self.assertTrue(report["truncated"])
        self.assertTrue(perfetto(store.snapshot()["events"])["otherData"]["truncated"])

    def test_download_retains_truncation_even_after_whole_capture_eviction(self):
        store = CaptureStore(Path("unused"), max_events=len(scenario_events(duration=3)), source_mode="offline")
        for cid in ("old", "new"):
            for event in scenario_events(duration=3, capture_id=cid):
                store.append(event)
        server = make_server(store, port=0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urlopen(f"http://127.0.0.1:{server.server_port}/api/raw", timeout=2) as response:
                rows = [json.loads(line) for line in response.read().decode().splitlines()]
            starts = [e for e in rows if e["type"] == "capture_start"]
            self.assertEqual([e["capture_id"] for e in starts], ["new"])
            self.assertFalse(any(e.get("snapshot") for e in rows))
            self.assertTrue(starts and all(e["truncated"] for e in starts))
            self.assertTrue(all(e["export_scope"] == "retained_window" for e in starts))
            self.assertFalse(validate(rows, require_complete=True)["ok"])
            self.assertTrue(perfetto(rows)["otherData"]["truncated"])
            with tempfile.TemporaryDirectory() as directory:
                imported = Path(directory) / "downloaded-window.jsonl"
                imported.write_text("".join(json.dumps(e) + "\n" for e in rows), encoding="utf-8")
                reopened = CaptureStore(imported, source_mode="offline")
                reopened.load_offline()
                status = reopened.snapshot()["status"]
                self.assertTrue(status["truncated"])
                self.assertTrue(status["source_truncated"])
                self.assertEqual(status["evicted_events"], 0)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_offline_gzip_open_intervals_freeze_without_becoming_complete(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "open.jsonl.gz"
            rows = scenario_events(duration=3)[:10]
            with gzip.open(path, "wt", encoding="utf-8") as output:
                output.writelines(json.dumps(event) + "\n" for event in rows)
            store = CaptureStore(path, source_mode="offline")
            store.load_offline()
            status = store.snapshot()["status"]
            self.assertEqual(status["source_state"], "offline")
            self.assertEqual(status["capture_now_us"]["simulation"], rows[-1]["ts_us"])
            time.sleep(0.02)
            self.assertEqual(store.snapshot()["status"]["capture_now_us"], status["capture_now_us"])
            self.assertFalse(status["stale"])
            self.assertFalse(validate(store.snapshot()["events"], require_complete=True)["ok"])
            with self.assertRaises(RuntimeError):
                store.start()

    def test_valid_record_recovers_from_bad_record_without_erasing_loss(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "live.jsonl"
            rows = scenario_events(duration=3)
            path.write_text(json.dumps(rows[0]) + "\nnot-json\n", encoding="utf-8")
            store = CaptureStore(path)
            store.start()
            try:
                wait_for(lambda: store.snapshot()["status"]["parse_errors"] == 1)
                self.assertEqual(store.snapshot()["status"]["source_state"], "error")
                with path.open("a", encoding="utf-8") as output:
                    output.write(json.dumps(rows[1]) + "\n")
                wait_for(lambda: store.snapshot()["status"]["source_state"] == "live")
                status = store.snapshot()["status"]
                self.assertTrue(status["connected"])
                self.assertEqual(status["error"], "")
                self.assertEqual(status["parse_errors"], 1)
                self.assertEqual(status["loss_count"], 1)
            finally:
                store.close()

    def test_missing_gpu_command_never_interrupts_trace_http(self):
        store = CaptureStore(Path("not-used"), source_mode="offline")
        for event in scenario_events(duration=3):
            store.append(event)
        telemetry = TelemetryCollector(mode="auto", command="/missing/nvidia-smi")
        telemetry.poll_once()
        server = make_server(store, port=0, telemetry=telemetry)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_port}"
        try:
            with urlopen(base + "/api/telemetry", timeout=2) as response:
                self.assertEqual(json.load(response)["state"], "unavailable")
            with urlopen(base + "/api/snapshot", timeout=2) as response:
                self.assertTrue(validate(json.load(response)["events"], require_complete=True)["ok"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    @unittest.skipIf(sys.platform == "win32", "POSIX signal lifecycle check; Windows manual/browser gate remains separate")
    def test_one_command_demo_launches_and_serves_real_http(self):
        cli = Path(__file__).resolve().parents[1] / "ninfer-vcr.py"
        with tempfile.TemporaryDirectory() as directory:
            capture = Path(directory) / "saved-demo.jsonl"
            process = subprocess.Popen([sys.executable, str(cli), "demo", "--port", "0", "--duration", "0.2",
                                        "--once", "--save", str(capture)], stdout=subprocess.PIPE,
                                       stderr=subprocess.PIPE, text=True)
            lines = queue.Queue()
            reader = threading.Thread(target=lambda: [lines.put(line) for line in process.stdout], daemon=True)
            reader.start()
            try:
                first = lines.get(timeout=5).strip()
                self.assertTrue(first.startswith("NInfer VCR: http://127.0.0.1:"), first)
                base = first.removeprefix("NInfer VCR: ")
                def ended():
                    with urlopen(base + "/api/snapshot", timeout=2) as response:
                        return json.load(response)["status"]["source_state"] == "ended"
                wait_for(ended)
                with urlopen(base + "/api/telemetry", timeout=2) as response:
                    self.assertTrue(json.load(response)["simulated"])
                self.assertTrue(validate(read_events(capture), require_complete=True)["ok"])
            finally:
                process.send_signal(signal.SIGINT)
                try:
                    code = process.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    self.fail("demo did not stop cleanly")
                reader.join(timeout=1)
                stderr = process.stderr.read()
                process.stdout.close()
                process.stderr.close()
                self.assertEqual(code, 0, stderr)


if __name__ == "__main__":
    unittest.main()
