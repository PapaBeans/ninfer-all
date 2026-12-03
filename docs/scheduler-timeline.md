# Native scheduler timeline (NInfer VCR)

NInfer VCR records the Engine's queue transitions and host-observed execution boundaries, shows
them in a continuously updating local browser timeline, and exports Chrome Trace Event JSON for
[Perfetto](https://ui.perfetto.dev). It is inspired by
[vLLM-VCR's trace visualization](https://neuralmagic.github.io/vllm-vcr/perfetto.html).
The recording and viewer are native to NInfer; they do not implement vLLM's ZMQ interception,
synthetic engine replay, calibration, or counterfactual simulation.

This is a development integration. The host recorder, scheduler harness, protocol/options tests,
export format, and modified C++ source can be verified without a GPU. Successful model inference,
output equality and throughput on a particular GPU require the real-server acceptance procedure
below. Passing a host harness does not establish those results.

## Try a live simulation

```bash
python3.11 tools/vcr/ninfer-vcr.py demo --open
```

On Windows, use `py -3.11` in place of `python3.11`. This starts the same local server, JSONL
tailer, event API, reconstruction model and browser UI used for a real capture. It continuously
replays the production Scheduler test's synthetic workload with time stretched to a 20-second
cycle. It shows queue contention, two-lane batches, chunked prefill, lane reuse, cancellation and
failure. The simulation badge stays visible; exports retain simulation provenance. The replay
preserves recorded membership and ordering but its stretched durations are not performance data.

Use `--scenario recovery` to drop one recorded step boundary, show an explicit loss interval,
and resnapshot the active requests. `--duration 10` changes a cycle's duration. `--once` finishes
one cycle and leaves the viewer open. `--save new-demo.jsonl` preserves the recording in a **new**
file; an existing file is never overwritten. Without `--save`, the demo uses a temporary recording
that is removed on exit. Repeating demos append captures, each with a distinct identity.

The demo's optional GPU panel uses explicitly simulated 48 GiB RTX 4090 and 16 GiB RTX 5070 Ti
readings. These are illustrative curves, independent of the Scheduler fixture. They do not
emulate CUDA or demonstrate inference throughput. `--gpu-telemetry off` disables this source.

## Start recording and watching

Build the patched `ninfer-serve` with the normal [Linux](build-linux.md) or
[Windows](build-windows.md) workflow. This flag is supplied by this patch; an unmodified release
does not recognize it. Add it to the server command you already use:

```bash
ninfer-serve /path/to/model.ninfer --max-concurrency 4 \
  --scheduler-trace-jsonl /path/to/scheduler.jsonl
```

The output directory must exist. The recorder appends to the file. Do not use the request-log
file, model artifact, or a path another process is writing. Same-process Engines share a writer
for the same canonical trace path and receive distinct engine IDs. Each recording lifetime has
its own capture ID and clock.

In another terminal, from the source checkout:

```bash
python3.11 tools/vcr/ninfer-vcr.py serve --trace /path/to/scheduler.jsonl --port 8765
```

Open **http://127.0.0.1:8765**. The companion can start before the capture file exists. It waits
for complete JSONL lines, tails appended records, and keeps a bounded recent event window.
It requires Python 3.11 or later and uses only the standard library. Assets are served locally;
the live viewer needs no npm build, remote scripts, account, or hosted service.

For a saved recording, including `.jsonl.gz`, use the offline viewer:

```bash
python3.11 tools/vcr/ninfer-vcr.py inspect scheduler.jsonl.gz --open
```

Offline clocks freeze at the last recorded timestamp. A missing terminal boundary stays incomplete;
it is not filled in with today's wall-clock time. The same event and memory retention bounds apply.

On Windows the equivalent commands are:

```powershell
.\ninfer-serve.exe C:\Models\model.ninfer --max-concurrency 4 --scheduler-trace-jsonl C:\Traces\scheduler.jsonl
py -3.11 tools\vcr\ninfer-vcr.py serve --trace C:\Traces\scheduler.jsonl --port 8765
```

With Docker, mount the trace directory into the container and point `--scheduler-trace-jsonl`
at its container path; run the companion against the corresponding host file. A rebuilt image
containing the patch is required. Native Windows execution still requires platform verification;
the implementation uses portable C++20, but Linux compilation alone does not qualify MSVC.

## Reading the timeline

The viewer separates three kinds of information:

| Track | Meaning |
|---|---|
| Requests, labeled by agent | The request's observed lifecycle state. Ready means eligible or waiting, not continuous compute. Each inference call keeps its own row even if one agent makes several calls. |
| Actual lanes | NInfer's resident sequence/resource slot IDs. A lane is not a CUDA stream. Lane reuse is visible without conflating different requests. |
| Engine execution | Host-observed prefill, decode, separate draft proposals, forced control, resource materialization, or broader speculative/read rounds, with membership and scope in the inspector. |

The native states are `queued`, `materializing`, `prefill_ready`, `decode_ready`, `control_ready`,
`capture_wait`, `kv_wait`, `grammar_wait`, `terminal_pending`, `completed`, `cancelled`, and `error`.
Only conditions directly known by the engine are named. A generic queue wait does not invent a
specific GPU-memory or fairness explanation. Tokenization and HTTP input acquisition precede
Engine submission and are not part of these queue intervals. Tool calls, parent-agent dependency
waits and client orchestration are not observable from this server recording.

An execution event's `scope` controls how membership is interpreted:

| Scope | Interpretation |
|---|---|
| `exact` | Every listed request participated in this recorded work unit. The viewer can draw the unit on those request tracks. |
| `round` | The recorded call encompasses a scheduler, speculative, or branched-read round. Its internal work may be sequential. It is shown on the engine track, not painted as simultaneous compute on every member. |
| `candidates` | Members were eligible; membership alone does not prove execution. Consumers must not turn these into per-request compute spans. |

Separate drafter proposal calls in Flint, DeepSeek and Inkling are recorded as `draft` rounds.
When a Program call contains proposal and verification internally, it remains one observed
decode interval; the viewer does not invent internal phase boundaries.

All times come from `steady_clock` on the host, in microseconds relative to the capture origin.
They include whatever host work or synchronization occurs inside the named call. No additional
CUDA synchronization is added, and these are **not GPU kernel durations**. Use CUDA/Nsight
profiling for kernel-level attribution.

Use Live/Pause, the time-window selector, zoom controls, drag-to-pan, agent/request filtering, and
capture selection to inspect activity. Click an interval for identity, state, lane, membership,
available token counts and whether a span is open or incomplete. The ended-capture view fits
request activity, so model/recorder initialization does not hide short scheduler events.

The queue and lane overview describe the **viewed cursor**, so paused history does not silently
show today's occupancy. The retained-request table shares the text filter and can be sorted to
find long queue waits. Jump-to-request focuses the relevant interval and opens its inspector.
The inspector separates observed lifecycle-state totals from exact execution totals. These are
different measurements and must not be added together. Retained, incomplete or loss-affected
durations are labeled partial; the interface does not invent TTFT from the first decode event.
Metric definitions and initial setup guidance are available in the interface.

## Optional current-host GPU measurements

```bash
python3.11 tools/vcr/ninfer-vcr.py serve --trace scheduler.jsonl --gpu-telemetry auto
```

GPU telemetry is off by default for real and offline recordings. `auto` samples the local
`nvidia-smi` executable with a narrow CSV query in a separate worker, roughly once a second.
Use `--nvidia-smi /path/to/nvidia-smi` for an explicit executable path. The panel reports board
utilization, used/total memory, temperature, power, power limit and SM clock, identified by UUID.
It does not assume a memory size from the model name or select the inference GPU by index.

Unsupported values stay unavailable, distinct from real zero readings. A missing executable,
timeout, driver failure or malformed row does not stop the timeline. A failed sample leaves a
visible history gap and makes the last good values stale; subsequent successful samples recover.
The collector retains at most 120 samples. `simulated` is an explicit alternative provider and is
always labeled; `auto` never falls back to fabricated readings.

These cards describe the **current machine**, even while a historical capture is selected. GPU
history is separate from the scheduler recording and is not attached to its JSONL/Perfetto exports.
`nvidia-smi` is a monitoring tool backed largely by NVML, not a CUDA or request-scheduler API;
device utilization cannot attribute activity to an agent or inference phase. See NVIDIA's
[nvidia-smi reference](https://docs.nvidia.com/deploy/nvidia-smi/index.html).

## Attach agent identity

Send these optional HTTP headers from the agent client:

| Header | Meaning |
|---|---|
| `X-NInfer-Agent-Id` | Stable agent label, such as `researcher-2` |
| `X-NInfer-Parent-Agent-Id` | Parent/orchestrator label |
| `X-NInfer-Session-Id` | Work session or task grouping |
| `X-NInfer-Request-Id` | Client correlation ID for this inference call |

Without a client request ID, the HTTP handler supplies its own correlation ID. With tracing
enabled, `X-NInfer-Trace-Request-Id` in the response reports that external correlation ID.
The internal request ID remains separate and is namespaced by engine ID; neither supplied agent
names nor duplicate client IDs can merge engine requests. Headers are supported for Chat
Completions, Responses, Anthropic Messages, text completions, rerank and typed-decision reads.

For an existing OpenAI Python client:

```python
response = client.chat.completions.create(
    model="your-server-model-id",
    messages=[{"role": "user", "content": "Investigate the failing build."}],
    extra_headers={
        "X-NInfer-Agent-Id": "build-investigator",
        "X-NInfer-Parent-Agent-Id": "orchestrator",
        "X-NInfer-Session-Id": "task-42",
        "X-NInfer-Request-Id": "task-42-investigator-turn-3",
    },
)
```

Direct C++ Engine callers set `GenerationObservationOptions.trace_context`, whose type is
`SchedulerTraceContext` and fields are `request_id`, `agent_id`, `session_id`, and
`parent_agent_id`. Tracing does not use these labels to make scheduling, sampling or cache choices.
The recorder copies at most 255 bytes per label and explicitly flags truncation; invalid or
truncated UTF-8 is replaced when serialized. Prompts, reasoning and generated text are not recorded.

## Capture and export contract

The schema is JSONL with `schema_version: 1`. Each event has `capture_id`, `seq`, `ts_us` and `type`.
Engine-specific records also have `engine_id`. IDs are JSON strings, avoiding JavaScript's
integer precision limit. The event types are:

- `capture_start` and `capture_end`: clock, wall-clock origin, ring bounds and clean closure.
- `engine_start` and `engine_end`: model family, concurrency and engine lifetime.
- `request_state`: request/correlation IDs, actual lane or `-1`, state, and available counts.
- `step_begin` and `step_end`: step ID, phase, scope and request/lane membership. End records
  carry success and known token counts; absent counts are unavailable, not zero.
- `counters`: queued/running/prefill-ready/decode-ready counts and available device-KV occupancy.
- `loss`: count of events dropped by producer contention or a full buffer. State across the gap
  is unknown. Continuing requests re-publish their current state at subsequent scheduler boundaries.

Export a complete recording, including a gzip-compressed one:

```bash
python3.11 tools/vcr/ninfer-vcr.py validate scheduler.jsonl --complete
python3.11 tools/vcr/ninfer-vcr.py export scheduler.jsonl -o scheduler.perfetto.json
```

Open the exported JSON in Perfetto. Exports contain separate request-state, request-execution,
lane-occupancy, engine-execution and counter tracks. Full batch membership stays on the engine
execution track. Each request execution interval carries its own member details and the shared
capture/engine/step identity, avoiding full-batch duplication on every member. Batch-level token
totals are not presented as individual request progress.
The export button in the live viewer exports
the retained window, which is marked truncated when applicable. Raw window downloads retain that
scope in their capture metadata, even if an older capture was evicted entirely. `validate --complete`
rejects truncated windows, carry-in snapshots, reported dropped events and explicitly incomplete
closure. The command-line exporter reads
the entire file. Independent captures are placed consecutively and their offsets are recorded;
they are never overlaid as if their relative clocks were identical.

Incomplete intervals are marked. An event-loss marker closes previously known intervals at their
last trustworthy timestamp, and future state is unknown until observed again. The interface
reports retained-history truncation, dropped records, parse errors, missing/disconnected source
state and stale data. A quiet but still-running recorder cannot be distinguished from an
unexpectedly terminated writer solely from a tailed file; clean `capture_end` and the stale-data
indicator make that uncertainty visible. On a writer I/O failure, NInfer logs an error and stops
recording; missing buffered records cannot be counted exactly, and clean closure will be absent.
After malformed input or a recoverable file error, valid records restore the live connection
indicator while historical parse and loss counts remain visible.

## Resources and performance

Tracing is off by default. An empty trace path creates no recording file, ring or writer thread.
When enabled, the default ring contains 4,096 fixed-size records; `buffer_bytes` in `capture_start`
reports the actual allocation for that build. All engines sharing a file share this ring.
Scheduler producers make at most eight nonblocking lock attempts and do no JSON serialization or
file I/O. The writer consumes published ring slots without taking the producer lock, removing
writer-versus-producer lock contention. Simultaneous producers and a full ring can still drop
observations with an explicit loss count; the engine worker never waits for disk or capacity.
The bounded retries trade a small amount of producer CPU work for more capture opportunities;
they do not guarantee lossless capture or a latency improvement in every workload.
Startup file-open errors fail startup. Graceful destruction drains the writer.

The viewer retains at most 50,000 events or 64 MiB of raw event payload by default, plus bounded
carry-in state and Python object overhead. Use `--max-events` and `--max-mib` to change those
payload bounds. A stale incremental cursor triggers a snapshot reset. Native JSONL files are
append-only and are not size-rotated by this feature; archive or start a new capture when needed.
Do not confuse bounded memory with bounded disk use.

No GPU throughput overhead, token-output equivalence, or cross-platform qualification follows
from the host microbenchmarks. Measure those with the actual model and server configuration.

## Verification

Python event/HTTP contract tests and JavaScript projection tests:

```bash
python3.11 -m unittest discover -s tools/vcr/tests -v
node --test tools/vcr/web/model.test.mjs
```

The project test bundle includes `ninfer_scheduler_trace_test` and
`ninfer_scheduler_trace_integration_test`. The latter drives NInfer's real Scheduler with a
synthetic host workload and checks recorded membership, prefill/decode interleaving, queue
contention, cancellation and lane reuse. Load cases exercise 1, 2, 4, 8, 16 and 64 lanes with
the default recorder capacity. It deliberately does not claim to execute the model
Program or EngineCore/CUDA integration.

`tools/vcr/verify_native.py` reproduces the standalone recorder and Scheduler tests, native
event validation, Perfetto export/import, optional serving behavior tests and C++ syntax checks.
It takes explicit CUDA/NVTX include paths and an optional actual Perfetto trace-processor binary.
It downloads nothing. Run `--help` for the flags. Normal CMake/CTest remains the full build route.

On a GPU host, use the actual patched executable and an explicit artifact:

```bash
python3.11 tools/vcr/verify_gpu.py \
  --server /path/to/ninfer-serve --model /path/to/model.ninfer \
  --output /path/to/new-acceptance-directory \
  -- --kv-dtype fp16 --spec none
```

This starts two local servers sequentially, with tracing off and on. It compares three fixed,
greedy sequential responses, then sends six concurrent requests to two lanes. It requires a
clean, lossless recording; correlated identities; two lanes; queued contention; native prefill
and decode; and an exact multi-request decode batch. The resulting JSON and server logs are the
acceptance evidence. Concurrent timing is reported as one observation, not a benchmark guarantee.
Rerun with the user's actual speculation/KV options to qualify that configuration. A pass for one
artifact and GPU does not certify the other families or Windows/MSVC.

## Source ownership

`runtime/engine/scheduler_trace.*` owns recording. Runtime cores own the state and execution hooks.
`GenerationObservationOptions` carries optional correlation metadata. Serving owns HTTP headers
and CLI translation. `tools/vcr/ninfer_vcr` owns the local reader, API and Perfetto export, and
`tools/vcr/web` owns visualization. Neither the viewer nor the recorder changes scheduler decisions.

All six current core implementations have hooks: Qwen3.5-core (including its native MoE,
Qwen3.6/3.8 and both cache managers), Qwen3.8-Flash-Next/Edge0, Gemma 4, Flint, DeepSeek-V4.1,
and Inkling 2. Their architecture-specific speculative/read work remains explicitly labeled at
the scope that is actually observed. Separate proposal/verification CUDA subphases and per-token
GPU kernel traces are outside this recorder's contract.
