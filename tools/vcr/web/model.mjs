// Scheduler event projection. Times remain capture-relative microseconds throughout.
export const TERMINAL = new Set(['completed', 'cancelled', 'error', 'timeout', 'unavailable']);
export const STATE_NAMES = {
  queued: 'Queued', materializing: 'Materializing', prefill_ready: 'Prefill ready',
  decode_ready: 'Decode ready', control_ready: 'Control ready', capture_wait: 'Capture wait',
  kv_wait: 'KV wait', grammar_wait: 'Grammar wait', terminal_pending: 'Terminal cleanup',
  completed: 'Completed', cancelled: 'Cancelled', error: 'Error', timeout: 'Timed out',
  unavailable: 'Unavailable', unknown: 'Unknown after event loss',
};
export const PHASE_NAMES = {prefill: 'Prefill', decode: 'Decode', draft: 'Draft', control: 'Control', materialize: 'Materialize', capture: 'Capture'};

function finite(value, fallback = 0) {
  const number = Number(value);
  return Number.isFinite(number) ? number : fallback;
}

export function requestKey(engine, request) { return `${String(engine)}\u001f${String(request)}`; }
function stepKey(engine, step) { return `${String(engine)}\u001f${String(step)}`; }

export class TimelineModel {
  constructor() { this.clear(); }

  clear() {
    this.captures = new Map();
    this.eventCount = 0;
    this.invalidEvents = 0;
    this.pruned = false;
  }

  capture(id) {
    const key = String(id ?? 'unknown');
    if (!this.captures.has(key)) {
      this.captures.set(key, {id: key, metadata: {}, engines: new Map(), requests: new Map(), steps: new Map(),
        counters: [], losses: [], latest: 0, ended: null, lastReceived: performance.now(),
        first: Infinity, eventCount: 0, warnings: 0});
    }
    return this.captures.get(key);
  }

  request(capture, engine, id, ts) {
    const key = requestKey(engine, id);
    if (!capture.requests.has(key)) {
      capture.requests.set(key, {key, engine: String(engine), id: String(id), metadata: {},
        segments: [], steps: [], current: null, first: ts, last: ts, terminal: null});
    }
    const request = capture.requests.get(key);
    request.first = Math.min(request.first, ts);
    request.last = Math.max(request.last, ts);
    return request;
  }

  ingest(events) {
    for (const event of events || []) this.ingestOne(event);
    // Bound the rendered history separately from the companion's raw capture retention.
    // Active states survive trimming; omitted earlier history is always disclosed.
    for (const capture of this.captures.values()) {
      if (capture.steps.size > 60000) this.trim(capture);
      if (capture.counters.length > 12000) {
        capture.counters.splice(0, capture.counters.length - 10000);
        this.pruned = true;
      }
      if (capture.losses.length > 1000) capture.losses.splice(0, capture.losses.length - 1000);
    }
  }

  ingestOne(event) {
    if (!event || typeof event !== 'object' || !Number.isFinite(Number(event.ts_us))) {
      this.invalidEvents++;
      return;
    }
    const ts = Math.max(0, finite(event.ts_us));
    const capture = this.capture(event.capture_id);
    const engine = String(event.engine_id ?? '0');
    const priorLatest = capture.latest;
    capture.latest = Math.max(capture.latest, ts);
    capture.first = Math.min(capture.first, ts);
    capture.lastReceived = performance.now();
    capture.eventCount++;
    this.eventCount++;

    switch (event.type) {
    case 'capture_start':
      capture.metadata = {...capture.metadata, ...event};
      break;
    case 'engine_start':
      capture.engines.set(engine, {...event});
      break;
    case 'request_state': {
      if (event.request_id == null) { this.invalidEvents++; break; }
      const request = this.request(capture, engine, event.request_id, ts);
      request.metadata = {...request.metadata, ...event};
      const next = {start: ts, end: null, state: String(event.state || 'unknown'),
        lane: finite(event.lane, -1), reason: event.reason || '', event};
      const previous = request.current;
      if (previous && (next.state !== previous.state || next.lane !== previous.lane || next.reason !== previous.reason)) {
        previous.end = Math.max(previous.start, ts);
        request.segments.push(previous);
        request.current = null;
      }
      if (TERMINAL.has(next.state)) {
        request.terminal = next;
        request.current = null;
      } else if (!request.current) {
        request.current = next;
        request.terminal = null;
      }
      break;
    }
    case 'step_begin': {
      if (event.step_id == null) { this.invalidEvents++; break; }
      const key = stepKey(engine, event.step_id);
      if (capture.steps.has(key)) { capture.warnings++; break; }
      const step = {key, id: String(event.step_id), engine, start: ts, end: null,
        phase: String(event.phase || 'unknown'), members: [], metadata: {...event}, incomplete: false};
      for (const member of event.members || []) {
        if (member.request_id == null) continue;
        const request = this.request(capture, engine, member.request_id, ts);
        step.members.push({request_id: String(member.request_id), lane: finite(member.lane, -1), requestKey: request.key});
        request.steps.push(step);
      }
      capture.steps.set(key, step);
      break;
    }
    case 'step_end': {
      const step = capture.steps.get(stepKey(engine, event.step_id));
      if (!step) { capture.warnings++; break; }
      if (!step.closedByLoss) step.end = Math.max(step.start, ts);
      step.metadata = {...step.metadata, ...event};
      if (event.error || event.incomplete || event.success === false) step.incomplete = true;
      for (const member of step.members) {
        const request = capture.requests.get(member.requestKey);
        if (request) request.last = Math.max(request.last, ts);
      }
      break;
    }
    case 'counters':
      capture.counters.push({...event, ts_us: ts, engine_id: engine});
      break;
    case 'loss':
      capture.losses.push({...event, ts_us: ts});
      // A loss record is announced when recording resumes. The interval since
      // the last trustworthy event is unknown, even if the next record is later.
      this.breakOpen(capture, priorLatest, false);
      break;
    case 'capture_end':
      capture.ended = ts;
      capture.complete = event.complete;
      this.breakOpen(capture, ts, true);
      break;
    }
  }

  breakOpen(capture, ts, ended) {
    for (const step of capture.steps.values()) {
      if (step.end === null) {
        step.end = Math.max(step.start, ts);
        step.incomplete = true;
        step.closedByLoss = !ended;
      }
    }
    for (const request of capture.requests.values()) {
      if (!request.current) continue;
      const prior = request.current;
      prior.end = Math.max(prior.start, ts);
      prior.incomplete = true;
      request.segments.push(prior);
      request.current = ended ? null : {start: ts, end: null, state: 'unknown', lane: -1,
        reason: 'Events were lost. State is unknown until the next recorded transition.', event: {}};
    }
  }

  trim(capture) {
    const removable = [...capture.steps.values()].filter(step => step.end !== null)
      .sort((a, b) => a.end - b.end);
    const count = Math.max(0, capture.steps.size - 45000);
    const selected = removable.slice(0, count);
    if (!selected.length) return;
    const cutoff = selected[selected.length - 1].end;
    for (const step of selected) capture.steps.delete(step.key);
    for (const [key, request] of capture.requests) {
      request.steps = request.steps.filter(step => capture.steps.has(step.key));
      request.segments = request.segments.filter(segment => segment.end >= cutoff);
      if (!request.current && request.last < cutoff) capture.requests.delete(key);
    }
    capture.first = Math.max(capture.first, cutoff);
    this.pruned = true;
  }
}

export function stateSpans(request, end) {
  const spans = request.segments;
  return request.current ? [...spans, {...request.current, end: Math.max(request.current.start, end)}] : spans;
}

export function stateAt(request, time) {
  if (request.terminal && request.terminal.start <= time) return request.terminal;
  if (request.current && request.current.start <= time) return request.current;
  for (let i = request.segments.length - 1; i >= 0; i--) {
    const segment = request.segments[i];
    if (segment.start <= time && segment.end >= time) return segment;
  }
  return null;
}

export function requestLabel(request) {
  return String(request.metadata.agent_id || request.metadata.external_id || `Request ${request.id}`);
}

export function matchesRequest(request, filter) {
  if (!filter) return true;
  const m = request.metadata;
  return [request.id, request.engine, m.external_id, m.agent_id, m.session_id, m.parent_agent_id]
    .some(value => String(value ?? '').toLocaleLowerCase().includes(filter));
}

export function intervalOverlap(start, end, left, right) { return start <= right && end >= left; }

function unionDuration(intervals) {
  let total = 0, start = null, end = null;
  for (const interval of intervals.filter(pair => pair[1] > pair[0]).sort((a, b) => a[0] - b[0])) {
    if (end !== null && interval[0] > end) { total += end - start; start = null; }
    if (start === null) start = interval[0];
    end = Math.max(end ?? interval[1], interval[1]);
  }
  return total + (start === null ? 0 : end - start);
}

// State and work are parallel observations, not additive phases. Ready state can
// contain executed work. Unknown gaps and non-exact candidate rounds stay unknown.
export function requestSummary(request, cursor) {
  const end = Math.max(request.first, Math.min(cursor, request.terminal?.start ?? cursor));
  const states = {}, phases = {}, known = [], exact = [];
  let partial = Boolean(request.metadata.snapshot), hasRound = false;
  for (const span of stateSpans(request, end)) {
    const right = Math.min(end, span.end), left = Math.max(request.first, span.start);
    if (right <= left) continue;
    states[span.state] = (states[span.state] || 0) + right - left;
    if (span.state !== 'unknown') known.push([left, right]);
    if (span.incomplete || span.state === 'unknown' || span.event?.snapshot) partial = true;
  }
  for (const step of request.steps) {
    if (step.start >= end) continue;
    if (step.metadata.scope !== 'exact') { hasRound = true; continue; }
    const right = Math.min(end, step.end ?? end);
    if (right <= step.start) continue;
    (phases[step.phase] ||= []).push([step.start, right]);
    exact.push([step.start, right]);
    if (step.incomplete) partial = true;
  }
  const lifetimeUs = Math.max(0, end - request.first);
  const knownUs = unionDuration(known);
  const unknownUs = Math.max(0, lifetimeUs - knownUs);
  return {end, lifetimeUs, knownUs, unknownUs, queuedUs: states.queued || 0,
    stateDurations: states,
    phaseDurations: Object.fromEntries(Object.entries(phases).map(([phase, intervals]) => [phase, unionDuration(intervals)])),
    exactWorkUs: unionDuration(exact), hasRound, partial: partial || unknownUs > 0,
    current: stateAt(request, cursor)};
}

export function currentOverview(capture, cursor) {
  const queue = [], lanes = new Map();
  for (const [engine, metadata] of capture?.engines || []) {
    for (let lane = 0; lane < Math.min(64, Number(metadata.max_concurrency) || 0); lane++) {
      lanes.set(`${engine}:${lane}`, {engine, lane, request: null, state: null, conflicts: false});
    }
  }
  let unknown = 0;
  for (const request of capture?.requests.values() || []) {
    const current = stateAt(request, cursor);
    if (!current || TERMINAL.has(current.state)) continue;
    if (current.state === 'unknown') unknown++;
    if (current.state === 'queued') queue.push({request, state: current, ageUs: Math.max(0, cursor - current.start)});
    if (current.lane >= 0) {
      const key = `${request.engine}:${current.lane}`;
      const previous = lanes.get(key);
      lanes.set(key, {engine: request.engine, lane: current.lane, request, state: current,
        conflicts: Boolean(previous?.request)});
    }
  }
  queue.sort((a, b) => b.ageUs - a.ageUs || a.request.id.localeCompare(b.request.id));
  return {queue, lanes: [...lanes.values()].sort((a, b) =>
    a.engine.localeCompare(b.engine, undefined, {numeric: true}) || a.lane - b.lane), unknown};
}

export function sortedRequests(requests, cursor, sort = 'recent', activeOnly = false) {
  const rows = requests.filter(request => request.first <= cursor).map(request => ({request, summary: requestSummary(request, cursor)}))
    .filter(row => !activeOnly || row.summary.current && !TERMINAL.has(row.summary.current.state));
  return rows.sort((a, b) => {
    if (sort === 'queue') return b.summary.queuedUs - a.summary.queuedUs || b.request.first - a.request.first;
    if (sort === 'duration') return b.summary.lifetimeUs - a.summary.lifetimeUs || b.request.first - a.request.first;
    if (sort === 'agent') return requestLabel(a.request).localeCompare(requestLabel(b.request)) || b.request.first - a.request.first;
    return b.request.first - a.request.first || a.request.id.localeCompare(b.request.id);
  });
}

export function duration(value) {
  if (!Number.isFinite(value)) return '—';
  if (value < 1000) return `${Math.max(0, value).toFixed(value < 10 ? 1 : 0)} µs`;
  if (value < 1000000) return `${(value / 1000).toFixed(value < 10000 ? 2 : 1)} ms`;
  if (value < 60000000) return `${(value / 1000000).toFixed(2)} s`;
  return `${(value / 60000000).toFixed(2)} min`;
}
