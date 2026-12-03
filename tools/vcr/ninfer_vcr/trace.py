"""The versioned native scheduler event contract and loss-aware Perfetto export.

No part of this module infers execution from client token arrival or aggregate
throughput. Request states and host-observed execution steps remain separate.
"""

from __future__ import annotations

import gzip
import json
import math
from collections import Counter
from pathlib import Path
from typing import Any, Iterable, Iterator

SCHEMA_VERSION = 1
MAX_LINE_BYTES = 1 << 20
TERMINAL = frozenset({"completed", "cancelled", "error", "timeout", "unavailable"})
EVENT_TYPES = frozenset({
    "capture_start", "capture_end", "engine_start", "engine_end",
    "request_state", "step_begin", "step_end", "counters", "loss",
})
STATES = frozenset({
    "queued", "materializing", "prefill_ready", "decode_ready", "control_ready",
    "capture_wait", "kv_wait", "grammar_wait", "terminal_pending",
}) | TERMINAL


class TraceError(ValueError):
    """A recording violates the scheduler trace contract."""


def decode_event(line: bytes | str) -> dict[str, Any]:
    if len(line) > MAX_LINE_BYTES:
        raise TraceError(f"record exceeds {MAX_LINE_BYTES} bytes")
    try:
        event = json.loads(line)
    except (ValueError, UnicodeDecodeError) as exc:
        raise TraceError(f"invalid JSON: {exc}") from exc
    if not isinstance(event, dict):
        raise TraceError("record must be an object")
    if event.get("schema_version") != SCHEMA_VERSION:
        raise TraceError(f"unsupported schema_version {event.get('schema_version')!r}")
    if event.get("type") not in EVENT_TYPES:
        raise TraceError(f"unsupported event type {event.get('type')!r}")
    if not isinstance(event.get("capture_id"), str) or not event["capture_id"]:
        raise TraceError("capture_id must be a nonempty string")
    ts = event.get("ts_us")
    if isinstance(ts, bool) or not isinstance(ts, (int, float)) or not math.isfinite(ts) or ts < 0:
        raise TraceError("ts_us must be a finite nonnegative number")
    seq = event.get("seq")
    if seq is not None and (isinstance(seq, bool) or not isinstance(seq, int) or seq < 0):
        raise TraceError("seq must be a nonnegative integer")
    kind = event["type"]
    if kind not in {"capture_start", "capture_end", "loss"}:
        if not isinstance(event.get("engine_id"), str) or not event["engine_id"]:
            raise TraceError("engine_id must be a nonempty string")
    if kind == "request_state":
        if not isinstance(event.get("request_id"), str) or not event["request_id"]:
            raise TraceError("request_id must be a nonempty string")
        if event.get("state") not in STATES:
            raise TraceError(f"unsupported request state {event.get('state')!r}")
        lane = event.get("lane", -1)
        if isinstance(lane, bool) or not isinstance(lane, int) or lane < -1 or lane >= 64:
            raise TraceError("lane must be -1 or an actual NInfer lane in [0, 63]")
    if kind in {"step_begin", "step_end"}:
        if not isinstance(event.get("step_id"), str) or not event["step_id"]:
            raise TraceError("step_id must be a nonempty string")
    if kind == "step_begin":
        if event.get("phase") not in {"prefill", "decode", "draft", "control", "materialize", "capture"}:
            raise TraceError(f"unsupported execution phase {event.get('phase')!r}")
        members = event.get("members", [])
        if not isinstance(members, list) or len(members) > 64:
            raise TraceError("step members must be an array of at most 64 requests")
        for member in members:
            if not isinstance(member, dict) or not isinstance(member.get("request_id"), str):
                raise TraceError("step member needs a string request_id")
            lane = member.get("lane")
            if isinstance(lane, bool) or not isinstance(lane, int) or not 0 <= lane < 64:
                raise TraceError("step member needs an actual lane in [0, 63]")
    numeric = ("prompt_tokens", "generated_tokens", "reused_tokens", "waiting", "running",
               "prefill_ready", "decode_ready", "device_kv_tokens", "max_concurrency", "dropped_events")
    for name in numeric:
        if name in event and (isinstance(event[name], bool) or not isinstance(event[name], int)
                              or event[name] < 0):
            raise TraceError(f"{name} must be a nonnegative integer")
    for name in ("complete", "snapshot", "truncated", "simulated"):
        if name in event and not isinstance(event[name], bool):
            raise TraceError(f"{name} must be a boolean")
    if kind == "loss":
        count = event.get("dropped", event.get("count", 1))
        if isinstance(count, bool) or not isinstance(count, int) or count < 1:
            raise TraceError("loss count must be a positive integer")
    for name in ("external_id", "agent_id", "session_id", "parent_agent_id"):
        if name in event and not isinstance(event[name], str):
            raise TraceError(f"{name} must be a string")
    return event


def read_events(path: str | Path) -> Iterator[dict[str, Any]]:
    """Read a closed JSONL capture, including transparent gzip support.

    A torn last record is an error for offline validation; the live reader waits
    for its newline. An incomplete capture is supported, corrupt input is not.
    """
    opener = gzip.open if str(path).endswith(".gz") else open
    with opener(path, "rb") as stream:
        number = 0
        while line := stream.readline(MAX_LINE_BYTES + 1):
            number += 1
            if not line.strip():
                continue
            try:
                yield decode_event(line)
            except TraceError as exc:
                raise TraceError(f"{path}:{number}: {exc}") from exc


def request_key(event: dict[str, Any]) -> tuple[str, str, str]:
    return event["capture_id"], event.get("engine_id", ""), event["request_id"]


def step_key(event: dict[str, Any]) -> tuple[str, str, str]:
    return event["capture_id"], event.get("engine_id", ""), event["step_id"]


def validate(events: Iterable[dict[str, Any]], *, require_complete: bool = False) -> dict[str, Any]:
    """Validate identity, lifecycle, membership, and temporal consistency."""
    captures: dict[str, dict[str, Any]] = {}
    ended: set[str] = set()
    sequences: dict[str, int] = {}
    requests: dict[tuple[str, str, str], dict[str, Any]] = {}
    observed_requests: set[tuple[str, str, str]] = set()
    active_steps: dict[tuple[str, str, str], dict[str, Any]] = {}
    seen_steps: set[tuple[str, str, str]] = set()
    terminal: set[tuple[str, str, str]] = set()
    lanes: dict[tuple[str, str, int], tuple[str, str, str]] = {}
    counts: Counter[str] = Counter()
    loss_markers: Counter[str] = Counter()
    loss_summaries: Counter[str] = Counter()
    explicitly_incomplete: set[str] = set()
    truncated = False
    discontinuous: set[str] = set()
    errors: list[str] = []
    warnings: list[str] = []
    for ordinal, event in enumerate(events, 1):
        counts[event["type"]] += 1
        cid, kind = event["capture_id"], event["type"]
        truncated = truncated or bool(event.get("snapshot") or event.get("truncated"))
        seq = event.get("seq")
        if seq is not None:
            if seq <= sequences.get(cid, -1):
                errors.append(f"event {ordinal}: non-increasing sequence in {cid}")
            sequences[cid] = seq
        if kind == "capture_start":
            if cid in captures:
                errors.append(f"event {ordinal}: duplicate capture_start {cid}")
            captures[cid] = event
            continue
        if cid not in captures:
            errors.append(f"event {ordinal}: missing capture_start {cid}")
        if cid in ended:
            errors.append(f"event {ordinal}: event after capture_end {cid}")
        if kind == "loss":
            loss_markers[cid] += int(event.get("dropped", event.get("count", 1)))
            discontinuous.add(cid)
            requests = {k: v for k, v in requests.items() if k[0] != cid}
            active_steps = {k: v for k, v in active_steps.items() if k[0] != cid}
            lanes = {k: v for k, v in lanes.items() if k[0] != cid}
        elif kind == "request_state":
            key = request_key(event)
            observed_requests.add(key)
            previous = requests.get(key)
            if key in terminal:
                errors.append(f"event {ordinal}: request {key[-1]} changes after terminal")
            if previous and event["ts_us"] < previous["ts_us"]:
                errors.append(f"event {ordinal}: request timestamp goes backwards")
            if previous:
                lanes.pop((key[0], key[1], previous.get("lane", -1)), None)
            state = event["state"]
            lane = event.get("lane", -1)
            if state not in TERMINAL and lane >= 0:
                lk = key[0], key[1], lane
                if lk in lanes and lanes[lk] != key:
                    errors.append(f"event {ordinal}: lane {lane} has two owners")
                lanes[lk] = key
            requests[key] = event
            if state in TERMINAL:
                terminal.add(key)
        elif kind == "step_begin":
            key = step_key(event)
            if key in seen_steps:
                errors.append(f"event {ordinal}: reused step_id {key[-1]}")
            seen_steps.add(key)
            members = event.get("members", [])
            if len({m["request_id"] for m in members}) != len(members):
                errors.append(f"event {ordinal}: duplicate step members")
            if len({m["lane"] for m in members}) != len(members):
                errors.append(f"event {ordinal}: duplicate step lanes")
            for member in members:
                owner = requests.get((cid, event["engine_id"], member["request_id"]))
                if owner is None and cid not in discontinuous:
                    errors.append(f"event {ordinal}: step member has no request lifecycle")
                if owner and owner.get("lane", -1) >= 0 and owner["lane"] != member["lane"]:
                    errors.append(f"event {ordinal}: member lane differs from request lane")
                if owner and owner["state"] in TERMINAL:
                    errors.append(f"event {ordinal}: terminal request executes")
                if owner and owner["state"] == "queued":
                    errors.append(f"event {ordinal}: queued request executes without admission")
            active_steps[key] = event
        elif kind == "step_end":
            begin = active_steps.pop(step_key(event), None)
            if begin is None and cid not in discontinuous:
                errors.append(f"event {ordinal}: step_end has no begin")
            if begin and event["ts_us"] < begin["ts_us"]:
                errors.append(f"event {ordinal}: step has negative duration")
        elif kind == "capture_end":
            ended.add(cid)
            loss_summaries[cid] = max(loss_summaries[cid], int(event.get("dropped_events", 0)))
            if event.get("complete") is False:
                explicitly_incomplete.add(cid)
    # A final native summary counts the same events as earlier loss markers. It
    # can also reveal loss whose marker fell outside a retained window.
    losses = sum(max(loss_markers[cid], loss_summaries[cid])
                 for cid in loss_markers.keys() | loss_summaries.keys())
    unfinished = sum(e["state"] not in TERMINAL for e in requests.values())
    if losses:
        warnings.append(f"{losses} native events lost; intervals crossing loss are unknown")
    if unfinished:
        warnings.append(f"{unfinished} request states remain open")
    if active_steps:
        warnings.append(f"{len(active_steps)} execution steps remain open")
    if truncated:
        warnings.append("retained window or carry-in state; original capture completeness is unknown")
    if explicitly_incomplete:
        warnings.append(f"{len(explicitly_incomplete)} captures explicitly report incomplete closure")
    if require_complete:
        if not captures:
            errors.append("no captures recorded")
        if set(captures) != ended:
            errors.append("capture_end missing")
        if unfinished or active_steps:
            errors.append("capture has unclosed requests or execution steps")
        if losses:
            errors.append("capture has event loss")
        if explicitly_incomplete:
            errors.append("capture_end explicitly reports an incomplete capture")
        if truncated:
            errors.append("retained/truncated windows cannot establish complete capture")
    return {"ok": not errors, "counts": dict(counts), "captures": len(captures),
            "requests": len(observed_requests), "terminal_requests": len(terminal),
            "open_requests": unfinished, "open_steps": len(active_steps),
            "lost_events": losses, "truncated": truncated,
            "incomplete_captures": sorted(explicitly_incomplete), "errors": errors, "warnings": warnings}


COLORS = {
    "queued": "thread_state_uninterruptible", "materializing": "rail_load",
    "prefill_ready": "thread_state_runnable", "decode_ready": "thread_state_runnable",
    "control_ready": "thread_state_runnable", "capture_wait": "thread_state_iowait",
    "kv_wait": "thread_state_iowait", "grammar_wait": "thread_state_iowait",
    "prefill": "rail_animation", "decode": "thread_state_running", "draft": "rail_load",
    "control": "rail_response", "materialize": "rail_load",
    "completed": "good", "cancelled": "yellow", "error": "bad",
}


def perfetto(events: Iterable[dict[str, Any]], *, now_us: dict[str, float] | None = None,
             truncated: bool = False) -> dict[str, Any]:
    """Convert real transitions to Chrome trace events accepted by Perfetto.

    Loss closes known intervals at the last trustworthy timestamp, and clears
    active ownership. Exported open spans are marked incomplete. Distinct
    captures have independent zeroes and are laid out consecutively, never
    silently overlaid as if they shared a clock.
    """
    source = list(events)
    truncated = truncated or any(e.get("snapshot") or e.get("truncated") for e in source)
    maximum: dict[str, float] = {}
    order: list[str] = []
    provenance: dict[str, dict[str, Any]] = {}
    for e in source:
        cid = e["capture_id"]
        if cid not in maximum:
            maximum[cid] = 0
            order.append(cid)
        maximum[cid] = max(maximum[cid], e["ts_us"])
        details = provenance.setdefault(cid, {"capture_id": cid, "source_mode": "recorded",
                                              "timing": "host_observed", "simulated": False,
                                              "closed": False})
        if e["type"] == "capture_start":
            details.update({key: e[key] for key in ("source_mode", "timing", "seed_sha256", "scenario")
                            if key in e})
            details["simulated"] = bool(e.get("simulated") or e.get("source_mode") == "simulation")
        if e["type"] == "engine_start" and str(e.get("family", "")).startswith("synthetic"):
            details["simulated"] = True
        if e["type"] == "capture_end":
            details["closed"] = True
            details.update({key: e[key] for key in ("complete", "dropped_events") if key in e})
    for cid, value in (now_us or {}).items():
        if cid in maximum:
            maximum[cid] = max(maximum[cid], value)
    offset: dict[str, float] = {}
    end = 0.0
    for cid in order:
        offset[cid] = end
        end += maximum[cid] + 100_000

    output: list[dict[str, Any]] = []
    groups: dict[tuple[str, str, str], int] = {}
    tracks: dict[tuple[int, str], int] = {}
    requests: dict[tuple[str, str, str], dict[str, Any]] = {}
    request_labels: dict[tuple[str, str, str], str] = {}
    identity_metadata: dict[tuple[str, str, str], dict[str, Any]] = {}
    steps: dict[tuple[str, str, str], dict[str, Any]] = {}
    last_good: dict[str, float] = {}
    terminal_marked: set[tuple[str, str, str]] = set()

    def track(cid: str, eid: str, group: str, identity: str, label: str) -> tuple[int, int]:
        gk = cid, eid, group
        if gk not in groups:
            groups[gk] = len(groups) + 1
            marker = " · SIMULATED" if provenance[cid]["simulated"] else ""
            output.append({"ph": "M", "pid": groups[gk], "tid": 0, "name": "process_name",
                           "args": {"name": f"{group}{marker} · engine {eid or 'capture'} · {cid}"}})
        pid = groups[gk]
        tk = pid, identity
        if tk not in tracks:
            tracks[tk] = 1 + sum(p == pid for p, _ in tracks)
            output.append({"ph": "M", "pid": pid, "tid": tracks[tk], "name": "thread_name",
                           "args": {"name": label}})
        return pid, tracks[tk]

    def args(event: dict[str, Any], **extras: Any) -> dict[str, Any]:
        return {k: v for k, v in event.items() if k not in {"type", "schema_version", "ts_us"}} | extras

    def span(event: dict[str, Any], stop: float, group: str, identity: str, label: str,
             name: str, **extras: Any) -> None:
        pid, tid = track(event["capture_id"], event.get("engine_id", ""), group, identity, label)
        output.append({"ph": "X", "pid": pid, "tid": tid, "name": name,
                       "cat": "ninfer.scheduler", "ts": event["ts_us"] + offset[event["capture_id"]],
                       "dur": max(0, stop - event["ts_us"]),
                       "cname": COLORS.get(event.get("phase", event.get("state", "")), "generic_work"),
                       "args": args(event, **extras)})

    def close_request(event: dict[str, Any], stop: float, **extras: Any) -> None:
        if event["state"] in TERMINAL:
            return
        key = request_key(event)
        label = request_labels.get(key, event["request_id"])
        span(event, stop, "Request states", event["request_id"], label, event["state"], **extras)
        lane = event.get("lane", -1)
        if lane >= 0 and event["state"] != "queued":
            span(event, stop, "Lane occupancy", str(lane), f"Lane {lane}",
                 f"{label}: {event['state']}", **extras)

    def close_step(event: dict[str, Any], stop: float, **extras: Any) -> None:
        scope = event.get("scope", "exact")
        name = event["phase"] + (" round" if scope != "exact" else "")
        members = event.get("members", [])
        if members:
            name += f" B{len(members)}" if scope == "exact" else f" ({len(members)} candidates)"
        span(event, stop, "Engine execution", "worker", "Scheduler worker", name,
             timing_basis=("simulated replay; not a GPU measurement"
                           if provenance[event["capture_id"]]["source_mode"] == "simulation"
                           else "host-observed; not CUDA kernel duration"), **extras)
        if scope == "exact":
            # Full membership belongs to the engine slice. Copying the complete
            # batch onto each request track makes a B-member step O(B squared)
            # in serialized size. Request slices link back through capture,
            # engine and step IDs and retain only their own observed members.
            request_event = {k: v for k, v in event.items() if k != "members"}
            request_event["scope"] = scope
            end = extras.get("end")
            end_members = {}
            end_summary = None
            if isinstance(end, dict):
                end_summary = {k: v for k, v in end.items() if k != "members"}
                listed = end.get("members", [])
                if isinstance(listed, list):
                    end_members = {m["request_id"]: m for m in listed
                                   if isinstance(m, dict) and isinstance(m.get("request_id"), str)}
                if len(members) > 1:
                    # Whole-batch totals cannot be attributed to each member.
                    # They remain on the engine slice; actual per-member counts
                    # are preserved below when an end member supplies them.
                    for key in ("prompt_tokens", "generated_tokens", "reused_tokens"):
                        end_summary.pop(key, None)
            for member in members:
                key = event["capture_id"], event["engine_id"], member["request_id"]
                label = request_labels.get(key, member["request_id"])
                request_extras = {**extras, "batch_size": len(members), "member": member}
                if end_summary is not None:
                    request_extras["end"] = dict(end_summary)
                    end_member = end_members.get(member["request_id"])
                    if end_member is not None:
                        request_extras["end"]["member"] = end_member
                span(request_event, stop, "Request execution", member["request_id"], label,
                     event["phase"], **request_extras)

    for event in source:
        cid, kind = event["capture_id"], event["type"]
        ts = event["ts_us"]
        if kind == "loss":
            stop = last_good.get(cid, ts)
            for key, previous in list(requests.items()):
                if key[0] == cid:
                    close_request(previous, max(previous["ts_us"], stop), incomplete=True, lost=True)
                    del requests[key]
            for key, begin in list(steps.items()):
                if key[0] == cid:
                    close_step(begin, max(begin["ts_us"], stop), incomplete=True, lost=True)
                    del steps[key]
            pid, tid = track(cid, "", "Capture integrity", "loss", "Missing events")
            output.append({"ph": "i", "s": "t", "pid": pid, "tid": tid,
                           "name": "TRACE LOSS — state unknown", "ts": ts + offset[cid],
                           "args": args(event), "cname": "bad"})
            continue
        if kind == "request_state":
            key = request_key(event)
            identity = identity_metadata.setdefault(key, {})
            identity.update({k: event[k] for k in ("agent_id", "external_id", "session_id", "parent_agent_id")
                             if k in event})
            agent = identity.get("agent_id") or "Unlabeled agent"
            external = identity.get("external_id") or event["request_id"]
            request_labels[key] = f"{agent} / {external}"
            if key in requests:
                close_request(requests[key], ts)
            requests[key] = {**identity, **event}
            if event["state"] in TERMINAL and key not in terminal_marked:
                terminal_marked.add(key)
                pid, tid = track(cid, event["engine_id"], "Request states", event["request_id"],
                                 request_labels[key])
                output.append({"ph": "i", "s": "t", "pid": pid, "tid": tid,
                               "name": event["state"], "ts": ts + offset[cid], "args": args(event)})
        elif kind == "step_begin":
            steps[step_key(event)] = event
        elif kind == "step_end":
            begin = steps.pop(step_key(event), None)
            if begin:
                close_step(begin, ts, success=event.get("success", True), end=args(event))
        elif kind == "counters":
            values = {k: v for k, v in event.items()
                      if k not in {"schema_version", "seq", "ts_us"} and
                      isinstance(v, (int, float)) and not isinstance(v, bool)}
            for name, value in values.items():
                pid, tid = track(cid, event["engine_id"], "Engine counters", name, name)
                output.append({"ph": "C", "pid": pid, "tid": tid, "name": name,
                               "ts": ts + offset[cid], "args": {name: value}})
        elif kind == "capture_end":
            for key, previous in list(requests.items()):
                if key[0] == cid:
                    close_request(previous, ts, incomplete=True)
                    del requests[key]
            for key, begin in list(steps.items()):
                if key[0] == cid:
                    close_step(begin, ts, incomplete=True)
                    del steps[key]
        last_good[cid] = max(last_good.get(cid, 0), ts)

    for previous in requests.values():
        close_request(previous, maximum[previous["capture_id"]], incomplete=True)
    for begin in steps.values():
        close_step(begin, maximum[begin["capture_id"]], incomplete=True)
    return {"traceEvents": output, "displayTimeUnit": "ms",
            "otherData": {"producer": "ninfer-vcr", "schema_version": SCHEMA_VERSION,
                          "timing_basis": "per-capture provenance; no CUDA kernel timing",
                          "captures": list(provenance.values()),
                          "truncated": truncated, "capture_offsets_us": offset}}
