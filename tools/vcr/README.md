# NInfer VCR

Native scheduler capture, local live timeline, and Perfetto export.

The authoritative guide is [Scheduler timeline](../../docs/scheduler-timeline.md). It describes
the recording contract, identity headers, actual lane semantics, resource limits, and verification.

```bash
# Explore a moving timeline with explicitly simulated GPU readings. No GPU needed.
python3.11 tools/vcr/ninfer-vcr.py demo --open

# Exercise an event-loss gap and recovery through the same live pipeline.
python3.11 tools/vcr/ninfer-vcr.py demo --scenario recovery --open

# Add the recorder flag to the patched server's existing command.
ninfer-serve /path/to/model.ninfer --scheduler-trace-jsonl /path/to/scheduler.jsonl

# Watch locally; Python 3.11+ and no third-party runtime packages.
python3.11 tools/vcr/ninfer-vcr.py serve --trace /path/to/scheduler.jsonl

# Optional real current-host board measurements, independent of the scheduler trace.
python3.11 tools/vcr/ninfer-vcr.py serve --trace /path/to/scheduler.jsonl --gpu-telemetry auto

# Inspect a saved recording; incomplete intervals stay frozen and incomplete.
python3.11 tools/vcr/ninfer-vcr.py inspect scheduler.jsonl.gz --open

# Validate a clean capture and export it to Perfetto.
python3.11 tools/vcr/ninfer-vcr.py validate scheduler.jsonl --complete
python3.11 tools/vcr/ninfer-vcr.py export scheduler.jsonl -o scheduler.perfetto.json
```

Recording a real server requires a rebuilt server containing the native patch. An unmodified release's
request logs or `/stats` data cannot provide the execution events this viewer consumes.

On Windows, replace `python3.11` with `py -3.11`. The viewer includes a queue/lane overview,
sortable retained requests, jump-to-request inspection, observed phase totals and metric definitions.
GPU telemetry is off by default outside demo mode. Failed or unsupported readings remain visibly
unavailable; they never become simulated measurements unless simulation was explicitly selected.

The Python and JS tests are self-contained. Native tests require a C++20 compiler and genuine
CUDA/NVTX headers, as appropriate. GPU acceptance requires an actual CUDA GPU, built server and
explicit model artifact. A synthetic scheduler fixture is useful for UI development and marked
as such; it is not evidence of successful model inference.
