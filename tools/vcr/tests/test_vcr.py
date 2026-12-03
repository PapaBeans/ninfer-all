from __future__ import annotations

import gzip
import json
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ninfer_vcr.server import CaptureStore, make_server
from ninfer_vcr.trace import TraceError, decode_event, perfetto, read_events, validate


def event(kind, ts=0, **fields):
    return {"schema_version": 1, "capture_id": "capture", "engine_id": "e1",
            "type": kind, "ts_us": ts, **fields}


def fixture():
    return [
        event("capture_start"),
        event("engine_start", 0, family="host-fixture", max_concurrency=1),
        event("request_state", 1, request_id="e1:1", state="queued", lane=-1,
              agent_id="researcher", external_id="http-1"),
        event("request_state", 11, request_id="e1:1", state="prefill_ready", lane=0,
              agent_id="researcher", external_id="http-1"),
        event("step_begin", 12, step_id="e1:1", phase="prefill", scope="exact",
              members=[{"request_id": "e1:1", "lane": 0}]),
        event("step_end", 22, step_id="e1:1", prompt_tokens=32, success=True),
        event("request_state", 23, request_id="e1:1", state="decode_ready", lane=0,
              agent_id="researcher", external_id="http-1"),
        event("step_begin", 24, step_id="e1:2", phase="decode", scope="exact",
              members=[{"request_id": "e1:1", "lane": 0}]),
        event("step_end", 29, step_id="e1:2", generated_tokens=4, success=True),
        event("counters", 29, waiting=0, running=1, device_kv_tokens=36),
        event("request_state", 30, request_id="e1:1", state="completed", lane=0,
              agent_id="researcher", external_id="http-1", generated_tokens=4),
        event("engine_end", 31),
        event("capture_end", 32),
    ]


def batched_fixture(size, ending="complete"):
    """Independent per-member progress, with deliberately reversed end order."""
    members = [{"request_id": f"e1:r{lane:03}", "lane": lane,
                "prompt_tokens": 100 + lane, "generated_tokens": lane}
               for lane in range(size)]
    ended = [{**member, "generated_tokens": member["generated_tokens"] + 1}
             for member in reversed(members)]
    events = [event("capture_start"), event("engine_start", family="host-fixture", max_concurrency=size)]
    events.extend(event("request_state", 1, request_id=m["request_id"], state="decode_ready",
                        lane=m["lane"]) for m in members)
    events.append(event("step_begin", 10, step_id="e1:batch", phase="decode", scope="exact", members=members))
    if ending == "complete":
        events.append(event("step_end", 20, step_id="e1:batch", success=False,
                            generated_tokens=size, prompt_tokens=0, members=ended))
        events.extend(event("request_state", 21, request_id=m["request_id"], state="error",
                            lane=m["lane"]) for m in members)
        events.append(event("capture_end", 22, complete=True, dropped_events=0))
    else:
        events.append(event("counters", 12, running=size))
        if ending == "loss":
            events.extend([event("loss", 100, count=2),
                           event("capture_end", 110, complete=False, dropped_events=2)])
    return events


def wait_for(predicate, timeout=2):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError("timed out waiting for observable event")


class TraceContractTests(unittest.TestCase):
    def test_request_execution_keeps_only_own_members_and_preserves_incomplete_semantics(self):
        for ending in ("complete", "loss", "open"):
            with self.subTest(ending=ending):
                source = batched_fixture(4, ending)
                report = validate(source)
                self.assertEqual(report["requests"], 4)
                if ending == "loss":
                    # Losing active state does not erase identities already seen.
                    self.assertEqual((report["open_requests"], report["terminal_requests"]), (0, 0))
                converted = perfetto(source, now_us={"capture": 200})
                groups = {e["pid"]: e["args"]["name"] for e in converted["traceEvents"]
                          if e["name"] == "process_name"}
                slices = [e for e in converted["traceEvents"] if e["ph"] == "X"]
                engine = next(e for e in slices if groups[e["pid"]].startswith("Engine execution"))
                requests = [e for e in slices if groups[e["pid"]].startswith("Request execution")]
                begin = next(e for e in source if e["type"] == "step_begin")
                self.assertEqual(engine["args"]["members"], begin["members"])
                self.assertEqual(len(requests), 4)
                by_id = {e["args"]["member"]["request_id"]: e for e in requests}
                self.assertEqual(set(by_id), {m["request_id"] for m in begin["members"]})
                for member in begin["members"]:
                    request = by_id[member["request_id"]]
                    metadata = request["args"]
                    self.assertEqual((request["ts"], request["dur"]), (engine["ts"], engine["dur"]))
                    self.assertEqual(metadata["member"], member)
                    self.assertEqual(metadata["batch_size"], 4)
                    self.assertEqual((metadata["capture_id"], metadata["engine_id"], metadata["step_id"]),
                                     ("capture", "e1", "e1:batch"))
                    self.assertEqual((metadata["phase"], metadata["scope"]), ("decode", "exact"))
                    self.assertNotIn("members", metadata)
                    if ending == "complete":
                        end = next(e for e in source if e["type"] == "step_end")
                        self.assertEqual(engine["args"]["end"]["members"], end["members"])
                        self.assertEqual(engine["args"]["end"]["generated_tokens"], 4)
                        expected = next(m for m in end["members"] if m["request_id"] == member["request_id"])
                        self.assertEqual(metadata["end"]["member"], expected)
                        self.assertNotIn("members", metadata["end"])
                        self.assertNotIn("generated_tokens", metadata["end"])
                        self.assertNotIn("prompt_tokens", metadata["end"])
                        self.assertFalse(metadata["success"])
                        self.assertFalse(metadata["end"]["success"])
                        self.assertFalse(metadata.get("incomplete", False))
                    else:
                        self.assertNotIn("end", metadata)
                        self.assertTrue(metadata["incomplete"])
                        self.assertEqual(metadata.get("lost", False), ending == "loss")
                        self.assertEqual(request["ts"] + request["dur"], 12 if ending == "loss" else 200)

        # A single-member work unit's total is attributable to that one request.
        converted = perfetto(batched_fixture(1))
        request = next(e for e in converted["traceEvents"] if e["ph"] == "X" and e["name"] == "decode")
        self.assertEqual(request["args"]["end"]["generated_tokens"], 1)

    def test_serialized_batch_export_grows_linearly_from_16_to_64_members(self):
        sizes = []
        for size in (16, 64):
            events = batched_fixture(size)
            self.assertTrue(validate(events, require_complete=True)["ok"])
            converted = perfetto(events)
            self.assertEqual(sum(e["ph"] == "X" and e["name"] == "decode"
                                 for e in converted["traceEvents"]), size)
            sizes.append(len(json.dumps(converted, separators=(",", ":")).encode()))
        # Same single work unit, four times as many members. This permits small
        # identifier/metadata growth but rejects copying every batch onto every
        # request, whose serialized payload grows approximately sixteenfold.
        self.assertLessEqual(sizes[1], sizes[0] * 4.5, sizes)

    def test_real_states_keep_queue_and_execution_separate(self):
        events = [decode_event(json.dumps(e)) for e in fixture()]
        report = validate(events, require_complete=True)
        self.assertTrue(report["ok"], report)
        converted = perfetto(events)
        slices = [e for e in converted["traceEvents"] if e["ph"] == "X"]
        queue = next(e for e in slices if e["name"] == "queued")
        self.assertEqual((queue["ts"], queue["dur"]), (1, 10))
        prefill = next(e for e in slices if e["name"] == "prefill B1")
        self.assertEqual((prefill["ts"], prefill["dur"]), (12, 10))
        self.assertNotEqual(prefill["ts"], queue["ts"])
        self.assertEqual(converted["displayTimeUnit"], "ms")

    def test_round_candidates_do_not_become_request_execution(self):
        events = fixture()
        events[7]["scope"] = "candidates"
        result = perfetto(events)
        slices = [e for e in result["traceEvents"] if e["ph"] == "X"]
        self.assertEqual(sum(e["name"] == "decode" for e in slices), 0)
        self.assertTrue(any(e["name"] == "decode round (1 candidates)" for e in slices))

    def test_loss_stops_known_intervals_before_gap(self):
        events = fixture()[:5] + [event("loss", 100, count=2), event("capture_end", 110)]
        result = perfetto(events)
        slices = [e for e in result["traceEvents"] if e["ph"] == "X"]
        self.assertTrue(slices)
        self.assertLessEqual(max(e["ts"] + e["dur"] for e in slices), 12)
        self.assertTrue(any(e["args"].get("lost") for e in slices))
        self.assertFalse(validate(events, require_complete=True)["ok"])

    def test_open_export_is_explicitly_incomplete(self):
        result = perfetto(fixture()[:5], now_us={"capture": 200})
        slices = [e for e in result["traceEvents"] if e["ph"] == "X"]
        unfinished = [e for e in slices if e["args"].get("incomplete")]
        self.assertTrue(unfinished)
        self.assertTrue(all(e["ts"] + e["dur"] == 200 for e in unfinished))

    def test_duplicate_lane_ownership_is_rejected(self):
        events = fixture()
        events.insert(4, event("request_state", 11, request_id="e1:2", state="prefill_ready", lane=0))
        report = validate(events)
        self.assertFalse(report["ok"])
        self.assertTrue(any("two owners" in e for e in report["errors"]))

    def test_distinct_engines_do_not_collide(self):
        a = fixture()
        b = [{**e, "engine_id": "e2"} for e in fixture()[1:-1]]
        report = validate(a[:-1] + b + [a[-1]], require_complete=True)
        self.assertTrue(report["ok"], report)
        self.assertEqual(report["terminal_requests"], 2)

    def test_distinct_captures_have_separate_clocks(self):
        events = fixture() + [{**e, "capture_id": "second"} for e in fixture()]
        result = perfetto(events)
        self.assertEqual(result["otherData"]["capture_offsets_us"], {"capture": 0, "second": 100032})

    def test_requeue_same_request_new_lane(self):
        events = fixture()[:4] + [
            event("request_state", 12, request_id="e1:1", state="queued", lane=-1),
            event("request_state", 13, request_id="e1:1", state="prefill_ready", lane=1),
            event("request_state", 14, request_id="e1:1", state="completed", lane=1),
            event("capture_end", 15),
        ]
        self.assertTrue(validate(events, require_complete=True)["ok"])

    def test_invalid_records_are_not_accepted_as_traces(self):
        for value in ["[]", "{", json.dumps(event("unknown")),
                      json.dumps(event("capture_start", -1)),
                      json.dumps(event("capture_start", float("nan"))),
                      json.dumps(event("request_state", request_id="r", state="decode_ready", lane=64)),
                      json.dumps(event("loss", count="missing")),
                      json.dumps(event("counters", waiting=-1)),
                      json.dumps({**event("capture_start"), "schema_version": 99})]:
            with self.subTest(value=value), self.assertRaises(TraceError):
                decode_event(value)

    def test_gzip_and_bad_line_attribution(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "trace.jsonl.gz"
            with gzip.open(path, "wt", encoding="utf-8") as stream:
                for e in fixture():
                    stream.write(json.dumps(e) + "\n")
            self.assertTrue(validate(read_events(path), require_complete=True)["ok"])
            broken = Path(directory) / "broken.jsonl"
            broken.write_text(json.dumps(event("capture_start")) + "\n{", encoding="utf-8")
            with self.assertRaisesRegex(TraceError, r":2:"):
                list(read_events(broken))

    def test_partial_state_events_keep_exported_agent_identity(self):
        events = fixture()
        for e in events[3:]:
            e.pop("agent_id", None)
            e.pop("external_id", None)
        converted = perfetto(events)
        names = [e["args"]["name"] for e in converted["traceEvents"] if e["name"] == "thread_name"]
        self.assertTrue(any(name == "researcher / http-1" for name in names))
        self.assertFalse(any("Unlabeled" in name for name in names))


class LiveCaptureTests(unittest.TestCase):
    def test_bounded_history_keeps_active_carry_in_and_resets_stale_cursor(self):
        store = CaptureStore(Path("unused"), max_events=16)
        for e in fixture()[:5]:
            store.append(e)
        for n in range(100):
            store.append(event("counters", 13 + n, waiting=0, running=1))
        snap = store.snapshot()
        self.assertEqual(snap["status"]["retained_events"], 16)
        self.assertTrue(snap["status"]["truncated"])
        self.assertTrue(store.since(0)["reset"])
        self.assertFalse(store.since(snap["cursor"])["reset"])
        carries = [e for e in snap["events"] if e.get("snapshot")]
        self.assertTrue(any(e["type"] == "request_state" and e["state"] == "prefill_ready" for e in carries))
        self.assertTrue(any(e["type"] == "step_begin" for e in carries))
        self.assertEqual(len(store.capture_clock), 1)

    def test_retention_metadata_is_bounded_across_restarts(self):
        store = CaptureStore(Path("unused"), max_events=16)
        for n in range(100):
            for e in fixture():
                store.append({**e, "capture_id": str(n)})
        self.assertLessEqual(len(store.captures), 3)
        self.assertLessEqual(len(store.checkpoints), 16)

    def test_carry_in_preserves_optional_labels(self):
        store = CaptureStore(Path("unused"), max_events=16)
        store.append(event("capture_start"))
        store.append(event("request_state", 1, request_id="r", state="queued", lane=-1,
                           agent_id="Live agent", session_id="task"))
        store.append(event("request_state", 2, request_id="r", state="prefill_ready", lane=0))
        for n in range(20):
            store.append(event("counters", n + 3, running=1))
        checkpoint = next(e for e in store.snapshot()["events"] if e["type"] == "request_state")
        self.assertEqual(checkpoint["agent_id"], "Live agent")
        self.assertEqual(checkpoint["session_id"], "task")
        self.assertEqual(checkpoint["state"], "prefill_ready")

    def test_live_tail_waits_for_complete_lines_and_freezes_at_end(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "live.jsonl"
            store = CaptureStore(path)
            store.start()
            try:
                self.assertEqual(store.snapshot()["status"]["source_state"], "waiting")
                data = json.dumps(event("capture_start"))
                with path.open("w", encoding="utf-8") as stream:
                    stream.write(data[:30])
                    stream.flush()
                    time.sleep(0.1)
                    self.assertEqual(store.cursor, 0)
                    stream.write(data[30:] + "\n")
                    stream.flush()
                    wait_for(lambda: store.cursor == 1)
                    self.assertEqual(store.snapshot()["status"]["source_state"], "live")
                    stream.write(json.dumps(event("capture_end", 50)) + "\n")
                    stream.flush()
                    wait_for(lambda: store.cursor == 2)
                a = store.snapshot()["status"]
                self.assertEqual(a["source_state"], "ended")
                self.assertEqual(a["capture_now_us"]["capture"], 50)
                time.sleep(0.02)
                self.assertEqual(store.snapshot()["status"]["capture_now_us"]["capture"], 50)
            finally:
                store.close()

    def test_rotated_file_exposes_discontinuity(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "live.jsonl"
            path.write_text(json.dumps(event("capture_start")) + "\n", encoding="utf-8")
            store = CaptureStore(path)
            store.start()
            try:
                wait_for(lambda: store.cursor == 1)
                path.rename(path.with_suffix(".old"))
                path.write_text(json.dumps(event("capture_start", capture_id="next")) + "\n", encoding="utf-8")
                wait_for(lambda: store.snapshot()["status"]["rotation_count"] == 1)
                self.assertGreater(store.snapshot()["status"]["loss_count"], 0)
                self.assertTrue(any(e["capture_id"] == "next" for e in store.snapshot()["events"]))
            finally:
                store.close()

    def test_http_poll_export_and_invalid_cursor(self):
        store = CaptureStore(Path("fixture.jsonl"))
        for e in fixture():
            store.append(e)
        server = make_server(store, port=0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_port}"
        try:
            with urlopen(base + "/api/snapshot") as response:
                snap = json.load(response)
            self.assertEqual(snap["cursor"], len(fixture()))
            with urlopen(base + "/api/events?after=5") as response:
                self.assertEqual(len(json.load(response)["events"]), len(fixture()) - 5)
            with urlopen(base + "/api/export") as response:
                self.assertIn("attachment", response.headers["Content-Disposition"])
                self.assertTrue(json.load(response)["traceEvents"])
            with self.assertRaises(HTTPError) as caught:
                urlopen(base + "/api/events?after=-2")
            self.assertEqual(caught.exception.code, 400)
            with self.assertRaises(HTTPError):
                urlopen(base + "/../../LICENSE")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
