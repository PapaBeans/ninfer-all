import {TimelineModel, TERMINAL, STATE_NAMES, PHASE_NAMES, stateAt, stateSpans,
  requestLabel, matchesRequest, intervalOverlap, duration, requestSummary, currentOverview, sortedRequests} from './model.mjs';

const $ = id => document.getElementById(id);
const model = new TimelineModel();
const canvas = $('timeline');
const context = canvas.getContext('2d');
const scroller = $('timeline-scroll');
const emptyDetails = $('details').innerHTML;
const palette = {prefill: '#e3a25f', decode: '#70bf95', draft: '#cf8ec4', control: '#77becd', materialize: '#b89ad8',
  materializing: '#b89ad8', queued: '#717f8c', prefill_ready: '#8d704c', decode_ready: '#4f7963',
  control_ready: '#52848e', capture_wait: '#87749e', capture: '#b89ad8', kv_wait: '#a385aa',
  grammar_wait: '#7588a6', terminal_pending: '#827c8e', unknown: '#b67b66',
  completed: '#70bf95', cancelled: '#b4a18b', error: '#e67d7c', timeout: '#e67d7c', unavailable: '#e67d7c'};
const state = {cursor: 0, status: {}, statusReceived: performance.now(), connected: false, error: '',
  captureId: '', autoCapture: true, live: true, pausedEnd: null, window: 15000000, filter: '',
  view: 'agents', selected: null, rows: [], hits: [], labelWidth: 205, width: 1, height: 440,
  dpr: 1, dirty: true, lastPaint: 0, lastPickerSignature: '', lastCaptureSignature: '',
  snapshotNeeded: true, resetting: false, lastSnapshot: 0, historyTruncated: false, drag: null,
  visibleRequests: [], userScrolled: false, autoFit: true, requestSort: 'recent', activeOnly: false,
  telemetry: null, telemetryError: '', telemetryReceived: 0, lastOverviewPaint: 0,
  pendingJump: null};

function capture() { return model.captures.get(state.captureId); }
function phaseName(step) {
  const name = PHASE_NAMES[step.phase] || step.phase;
  return exactStep(step) ? name : `${name} round`;
}
function exactStep(step) { return step.metadata.scope === 'exact'; }
function formatTime(us, digits = 3) { return `${(Math.max(0, us) / 1000000).toFixed(digits)} s`; }
function short(value, max = 30) { const str = String(value ?? ''); return str.length > max ? `${str.slice(0, max - 1)}…` : str; }
function count(value) { return Math.max(0, Number(value) || 0).toLocaleString(); }

function captureNow(c) {
  if (!c) return 0;
  if (c.ended !== null) return c.ended;
  const known = Number(state.status.capture_now_us?.[c.id]);
  const extrapolate = state.connected && state.status.source_state === 'live';
  if (Number.isFinite(known)) return Math.max(c.latest, known + (extrapolate ? (performance.now() - state.statusReceived) * 1000 : 0));
  return c.latest + (extrapolate ? (performance.now() - c.lastReceived) * 1000 : 0);
}

function viewport(c) {
  const now = captureNow(c);
  const end = state.live ? now : Math.min(state.pausedEnd ?? now, now);
  if (state.window === 'all') {
    let first = Infinity;
    if (c) {
      for (const request of c.requests.values()) first = Math.min(first, request.first);
      for (const step of c.steps.values()) first = Math.min(first, step.start);
    }
    if (!Number.isFinite(first)) first = Number.isFinite(c?.first) ? c.first : 0;
    const padding = Math.max(1, (end - first) * .025);
    return {left: Math.max(0, first - padding), right: Math.max(end + padding, first + 1000), now, cursor: end};
  }
  const span = state.window;
  return {left: Math.max(0, end - span), right: Math.max(end, span), now, cursor: end};
}

function changeLive(live) {
  if (!live && state.live) state.pausedEnd = captureNow(capture());
  state.live = live;
  $('pause-button').querySelector('span').textContent = live ? 'Pause' : 'Resume';
  $('pause-icon').innerHTML = live ? '<path d="M7 5v10M13 5v10"/>' : '<path d="m7 4 8 6-8 6z"/>';
  $('live-button').classList.toggle('selected', live);
  $('live-button').setAttribute('aria-pressed', String(live));
  $('mode-label').textContent = live ? 'Following live' : 'Paused · still collecting';
  if (live) { state.autoCapture = true; chooseCapture(); }
  state.dirty = true;
}

function setWindow(value) {
  state.autoFit = false;
  state.window = value === 'all' ? 'all' : Math.max(1000, Math.min(3600000000, Number(value)));
  const select = $('window-select');
  const string = String(state.window);
  let option = [...select.options].find(item => item.value === string);
  for (const item of [...select.options]) if (item.dataset.custom && item !== option) item.remove();
  if (!option) {
    option = new Option(duration(state.window), string);
    option.dataset.custom = 'true';
    select.add(option, select.options[select.options.length - 1]);
  }
  select.value = string;
  state.dirty = true;
}

function zoom(factor) {
  const v = viewport(capture());
  setWindow((state.window === 'all' ? v.right - v.left : state.window) * factor);
}

function chooseCapture() {
  const ids = [...model.captures.keys()];
  if (state.autoCapture && state.live || !model.captures.has(state.captureId)) state.captureId = ids.at(-1) || '';
  const signature = ids.join('|');
  if (signature !== state.lastCaptureSignature) {
    $('capture-select').replaceChildren();
    if (!ids.length) $('capture-select').add(new Option('Waiting for capture', ''));
    for (const id of ids) {
      const c = model.captures.get(id);
      const title = c.metadata.model || c.metadata.family || c.metadata.name;
      $('capture-select').add(new Option(`${title ? `${title} · ` : ''}${short(id, 28)}`, id));
    }
    state.lastCaptureSignature = signature;
  }
  $('capture-select').value = state.captureId;
  if (state.autoFit && capture()?.ended != null) {
    state.window = 'all';
    $('window-select').value = 'all';
  }
}

async function fetchJson(path) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 10000);
  try {
    const response = await fetch(path, {signal: controller.signal, cache: 'no-store'});
    if (!response.ok) throw new Error(`Capture service returned HTTP ${response.status}`);
    return await response.json();
  } finally { clearTimeout(timeout); }
}

async function poll() {
  try {
    // Refresh periodically so the browser mirrors the companion's bounded history.
    const snapshot = state.snapshotNeeded || performance.now() - state.lastSnapshot > 60000;
    const packet = await fetchJson(snapshot ? '/api/snapshot' : `/api/events?after=${state.cursor}`);
    if (packet.reset && !snapshot) {
      state.snapshotNeeded = true;
      state.resetting = true;
    } else {
      if (snapshot) {
        model.clear();
        state.lastSnapshot = performance.now();
        state.snapshotNeeded = false;
        state.resetting = false;
        state.lastPickerSignature = '';
        if (state.selected?.kind !== 'request') state.selected = null;
      }
      model.ingest(packet.events || []);
      state.cursor = packet.cursor ?? state.cursor;
      state.status = packet.status || {};
      state.statusReceived = performance.now();
      state.historyTruncated = Boolean(packet.truncated || state.status.truncated);
      state.connected = true;
      state.error = '';
      chooseCapture();
    }
  } catch (error) {
    state.connected = false;
    state.error = error.name === 'AbortError' ? 'Capture service did not respond.' : error.message;
  }
  state.dirty = true;
  setTimeout(poll, state.connected ? 250 : 1500);
}

async function pollTelemetry() {
  try {
    state.telemetry = await fetchJson('/api/telemetry');
    state.telemetryReceived = performance.now();
    state.telemetryError = '';
  } catch (error) {
    // An unavailable GPU collector must never break scheduler playback.
    state.telemetryError = error.name === 'AbortError' ? 'Telemetry collector did not respond.' : 'GPU telemetry is unavailable.';
  }
  state.dirty = true;
  setTimeout(pollTelemetry, state.telemetryError ? 3000 : 1000);
}

function updateStatus() {
  let label = 'Connecting';
  let style = 'waiting';
  if (state.error) { label = 'Disconnected'; style = 'error'; }
  else if (state.status.source_state === 'error') { label = 'Capture error'; style = 'error'; }
  else if (state.status.source_state === 'offline') { label = 'Offline capture'; style = 'ended'; }
  else if (state.status.source_state === 'ended' || capture()?.ended !== null && capture()?.ended !== undefined) { label = 'Capture ended'; style = 'ended'; }
  else if (state.status.source_state === 'waiting' || !model.eventCount) { label = 'Waiting for events'; }
  else if (Number(state.status.last_event_age_ms) > 10000) { label = 'No recent events'; style = 'waiting'; }
  else { label = 'Receiving events'; style = 'live'; }
  $('connection').className = `connection ${style}`;
  $('connection').querySelector('span').textContent = label;
  const synthetic = [...(capture()?.engines.values() || [])].some(engine => String(engine.family || '').startsWith('synthetic'));
  $('demo-badge').hidden = !state.status.demo && !synthetic && capture()?.metadata.source_mode !== 'simulation';
  $('source-label').textContent = state.status.source || 'Connecting to local capture…';
  $('source-label').title = state.status.source || '';
  const messages = [];
  if (state.error) messages.push(`${state.error} The last received capture remains visible; reconnecting automatically.`);
  if (state.status.error) messages.push(String(state.status.error));
  const loss = Number(state.status.loss_count) || capture()?.losses.reduce((sum, event) => sum + Number(event.count ?? event.dropped ?? 1), 0) || 0;
  if (loss) messages.push(`${count(loss)} events lost. Spans crossing a loss boundary are incomplete; later state is shown only when observed again.`);
  if (capture()?.complete === false) messages.push('The recorder marked this capture incomplete.');
  if (state.status.source_state === 'offline' && capture()?.ended === null) messages.push('This saved recording has no clean end. Open requests and work intervals are incomplete; time is frozen at the last event.');
  if (state.historyTruncated || model.pruned) messages.push('Earlier history is outside the retained window. Export contains the history retained by the capture service.');
  if (state.status.checkpoint_losses) messages.push(`${count(state.status.checkpoint_losses)} older state checkpoints were evicted; some request history cannot be reconstructed.`);
  if (state.resetting) messages.push('The capture cursor expired or the source restarted. Reloading an authoritative snapshot.');
  if (model.invalidEvents || capture()?.warnings) messages.push(`${count(model.invalidEvents + (capture()?.warnings || 0))} incomplete or unsupported events could not be fully reconstructed.`);
  if (state.status.warnings) {
    const warnings = Array.isArray(state.status.warnings) ? state.status.warnings : [state.status.warnings];
    for (const warning of warnings.slice(0, 3)) messages.push(String(warning));
  }
  $('notice').hidden = messages.length === 0;
  $('notice').textContent = messages.join(' ');
  const ended = capture()?.ended != null;
  $('footer-status').textContent = state.live ? 'Native scheduler events · Microsecond clock' : ended ? 'Viewport paused · Capture ended' : 'Viewport paused · Capture continues';
  $('mode-label').textContent = state.status.source_state === 'offline' ? 'Offline · frozen clock' : state.live ? ended ? 'Capture ended' : 'Following live' : ended ? 'Paused' : 'Paused · still collecting';
}

function metrics(c, v) {
  let queued = 0, completed = 0, errors = 0, oldest = 0;
  const lanes = new Set();
  if (c) for (const request of c.requests.values()) {
    const current = stateAt(request, v.cursor);
    if (!current) continue;
    if (current.state === 'queued') { queued++; oldest = Math.max(oldest, v.cursor - current.start); }
    if (!TERMINAL.has(current.state) && current.lane >= 0) lanes.add(`${request.engine}:${current.lane}`);
    if (current.state === 'completed') completed++;
    if (['error', 'timeout', 'unavailable'].includes(current.state)) errors++;
  }
  const visibleSteps = c ? [...c.steps.values()].filter(step => intervalOverlap(step.start, step.end ?? v.cursor, v.left, v.right)) : [];
  const exact = visibleSteps.filter(step => exactStep(step));
  const decode = exact.filter(step => step.phase === 'decode');
  const average = decode.length ? decode.reduce((sum, step) => sum + step.members.length, 0) / decode.length : 0;
  $('metric-active').textContent = c ? count(lanes.size) : '—';
  const capacity = c?.metadata.max_concurrency ?? c?.metadata.lanes ?? (c?.engines.size ? [...c.engines.values()].reduce((sum, engine) => sum + (Number(engine.max_concurrency) || 0), 0) : null);
  $('metric-capacity').textContent = capacity ? `/ ${capacity}` : '';
  $('metric-queued').textContent = c ? count(queued) : '—';
  $('metric-oldest').textContent = oldest ? `${duration(oldest)} oldest` : '';
  $('metric-steps').textContent = c ? count(visibleSteps.length) : '—';
  $('metric-batch').textContent = average ? `B${average.toFixed(1)} avg.` : '';
  $('metric-completed').textContent = c ? count(completed) : '—';
  $('metric-errors').textContent = errors ? `${count(errors)} error${errors === 1 ? '' : 's'}` : '';
  const seconds = v.cursor / 1000000;
  $('metric-time').textContent = `${String(Math.floor(seconds / 60)).padStart(2, '0')}:${(seconds % 60).toFixed(1).padStart(4, '0')}`;
  $('metric-events').textContent = c ? `${count(c.eventCount)} retained events` : 'No events received';
  $('window-label').textContent = `${formatTime(v.left)} — ${formatTime(v.right)}`;
  $('history-start').textContent = formatTime(Number.isFinite(c?.first) ? c.first : 0);
  $('history-end').textContent = formatTime(v.now);
  $('time-scrubber').disabled = !c || v.now <= 0;
  if (document.activeElement !== $('time-scrubber')) $('time-scrubber').value = String(v.now ? Math.round(v.cursor / v.now * 1000) : 1000);
}

function jumpToRequest(request) {
  const c = capture();
  if (!c) return;
  const now = captureNow(c);
  const end = requestSummary(request, now).end;
  const width = Math.max(1000, end - request.first);
  changeLive(false);
  state.autoCapture = false;
  state.pausedEnd = Math.min(now, end + width * .08);
  setWindow(width * 1.2);
  if (state.filter && !matchesRequest(request, state.filter)) {
    state.filter = ''; $('filter').value = '';
  }
  state.view = 'agents';
  for (const view of ['agents', 'lanes']) {
    $('view-' + view).classList.toggle('selected', view === 'agents');
    $('view-' + view).setAttribute('aria-pressed', String(view === 'agents'));
  }
  select({kind: 'request', requestKey: request.key});
  state.pendingJump = request.key;
  $('timeline-panel')?.scrollIntoView({block: 'nearest'});
  canvas.focus({preventScroll: true});
  state.dirty = true;
}

function renderOverview(c, v) {
  if ($('queue-list').contains(document.activeElement) || $('lane-cards').contains(document.activeElement)) return;
  const overview = currentOverview(c, v.cursor);
  $('queue-size').textContent = c ? count(overview.queue.length) : '—';
  $('overview-cursor').textContent = state.live && c?.ended === null && state.status.source_state === 'live' ? 'Live · oldest first' : `At ${formatTime(v.cursor)}`;
  const queue = document.createDocumentFragment();
  for (const item of overview.queue.slice(0, 8)) {
    const button = element('button', 'queue-item');
    button.append(element('span', 'queue-name', requestLabel(item.request)),
      element('span', 'queue-age', duration(item.ageUs)));
    button.title = `Inspect ${item.request.id}; observed queue age ${duration(item.ageUs)}`;
    button.addEventListener('click', () => jumpToRequest(item.request));
    queue.append(button);
  }
  if (!overview.queue.length) queue.append(element('p', 'muted-message', c ? overview.unknown ? 'Queue membership is partly unknown after event loss.' : 'No queued requests at this cursor.' : 'Waiting for capture.'));
  if (overview.queue.length > 8) queue.append(element('p', 'muted-message', `Showing the 8 oldest of ${overview.queue.length} queued requests. Use the request list below for more.`));
  $('queue-list').replaceChildren(queue);
  const lanes = document.createDocumentFragment();
  for (const lane of overview.lanes.slice(0, 64)) {
    const card = element(lane.request ? 'button' : 'div', `lane-card${lane.request ? ' occupied' : ''}${lane.conflicts ? ' uncertain' : ''}`);
    card.dataset.lane = `${lane.engine}:${lane.lane}`;
    card.append(element('small', '', `E${lane.engine} · Lane ${lane.lane}`));
    card.append(element('strong', '', lane.conflicts ? 'Conflicting observations' : lane.request ? requestLabel(lane.request) : overview.unknown ? 'Unconfirmed' : 'Unoccupied'));
    card.append(element('span', '', lane.conflicts ? 'Inspect the capture' : lane.request ? STATE_NAMES[lane.state.state] || lane.state.state : overview.unknown ? 'Some state was lost' : 'At the viewed cursor'));
    if (lane.request) card.addEventListener('click', () => jumpToRequest(lane.request));
    lanes.append(card);
  }
  if (!overview.lanes.length) lanes.append(element('p', 'muted-message', 'Lane capacity appears when the engine is recorded.'));
  if (overview.lanes.length > 64) lanes.append(element('p', 'muted-message', 'Showing the first 64 lanes. The lane timeline includes the remaining observed lanes.'));
  $('lane-cards').replaceChildren(lanes);
}

function renderRequests(c, v) {
  // Keep focused row controls stable while recording continues.
  if ($('request-rows').contains(document.activeElement)) return;
  const rows = c ? sortedRequests(state.visibleRequests, v.cursor, state.requestSort, state.activeOnly) : [];
  $('request-count').textContent = count(rows.length);
  const body = document.createDocumentFragment();
  const visible = rows.slice(0, 200);
  for (const {request, summary} of visible) {
    const row = element('tr', state.selected?.requestKey === request.key ? 'selected' : '');
    row.dataset.requestId = request.id;
    const identity = element('td', 'request-identity');
    const inspect = element('button', 'text-button', requestLabel(request));
    inspect.addEventListener('click', () => select({kind: 'request', requestKey: request.key}));
    identity.append(inspect, element('small', '', request.metadata.external_id || `Request ${request.id}`));
    const status = summary.current?.state || 'unknown';
    const statusCell = element('td');
    const badge = element('span', `state-tag ${TERMINAL.has(status) ? status : 'active'}`, STATE_NAMES[status] || status);
    statusCell.append(badge);
    if (summary.partial) statusCell.append(element('small', 'partial-label', 'Partial history'));
    const lane = summary.current?.lane;
    const tokens = [request.metadata.prompt_tokens, request.metadata.generated_tokens].map(value => value === undefined ? '—' : count(value)).join(' / ');
    const queue = element('td', 'numeric', `${duration(summary.queuedUs)}${summary.partial ? ' *' : ''}`);
    const lifetime = element('td', 'numeric', `${duration(summary.lifetimeUs)}${summary.partial ? ' *' : ''}`);
    queue.title = summary.partial ? 'Observed queue time only; earlier or lost time may be missing.' : 'Total observed admission queue time through the cursor.';
    lifetime.title = 'Span from first retained observation to terminal event or cursor; may contain unknown gaps.';
    const action = element('td'); const jump = element('button', 'jump-button', 'Jump');
    jump.title = `Jump to ${requestLabel(request)} on the timeline`;
    jump.addEventListener('click', () => jumpToRequest(request)); action.append(jump);
    row.append(identity, statusCell, element('td', 'numeric', lane >= 0 ? `E${request.engine} / ${lane}` : '—'), queue, lifetime,
      element('td', 'numeric', tokens), action);
    body.append(row);
  }
  $('request-rows').replaceChildren(body);
  $('request-empty').hidden = rows.length > 0;
  $('request-empty').textContent = !c ? 'Requests appear as the capture arrives.' : state.filter ? 'No requests match the filter at this cursor.' : state.activeOnly ? 'No active requests at this cursor.' : 'No request observations at this cursor.';
  $('request-limit').textContent = rows.length > 200 ? `Showing 200 of ${count(rows.length)} requests. Narrow the filter to inspect more. * Partial totals exclude unobserved history.` : '* Partial totals exclude unobserved history. State time and exact work time overlap.';
}

function telemetryNumber(value, unit, digits = 0) {
  return typeof value === 'number' && Number.isFinite(value) ? `${value.toFixed(digits)}${unit ? ` ${unit}` : ''}` : '—';
}

function gpuSparkline(history, uuid) {
  const ns = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(ns, 'svg');
  svg.setAttribute('viewBox', '0 0 280 38'); svg.setAttribute('role', 'img');
  svg.setAttribute('aria-label', 'Recent GPU utilization samples. Collection gaps are not connected.');
  svg.classList.add('gpu-sparkline');
  const title = document.createElementNS(ns, 'title'); title.textContent = 'Board utilization, 0–100%; gaps indicate unavailable samples'; svg.append(title);
  const samples = Array.isArray(history) ? history.slice(-120) : [];
  if (!samples.length) return svg;
  const first = samples[0].ts_unix_ms, span = Math.max(1, samples.at(-1).ts_unix_ms - first);
  let points = [];
  const flush = () => {
    if (points.length) {
      const line = document.createElementNS(ns, 'polyline'); line.setAttribute('points', points.join(' '));
      line.setAttribute('fill', 'none'); line.setAttribute('stroke', 'currentColor'); line.setAttribute('stroke-width', '1.5');
      svg.append(line); points = [];
    }
  };
  for (const sample of samples) {
    const value = sample.devices?.find(device => device.uuid === uuid)?.utilization_percent;
    if (!sample.valid || typeof value !== 'number' || !Number.isFinite(value)) { flush(); continue; }
    const x = 2 + (sample.ts_unix_ms - first) / span * 276;
    const y = 35 - Math.max(0, Math.min(100, value)) / 100 * 32;
    points.push(`${x.toFixed(1)},${y.toFixed(1)}`);
  }
  flush();
  return svg;
}

function renderTelemetry() {
  const packet = state.telemetry;
  const source = $('gpu-source');
  const simulated = packet?.simulated === true || packet?.mode === 'simulated';
  $('gpu-context').textContent = simulated ? 'Simulated devices · separate from this recording' : 'Current host · separate from this recording';
  source.textContent = simulated ? 'SIMULATED GPU' : packet?.mode === 'nvidia-smi' ? 'NVIDIA-SMI' : packet?.state === 'disabled' ? 'OFF' : 'UNAVAILABLE';
  source.className = `badge${simulated ? ' warning' : ''}`;
  const age = typeof packet?.age_ms === 'number' ? packet.age_ms + performance.now() - state.telemetryReceived : null;
  const stale = Boolean(packet?.stale || state.telemetryError || age > 5000 || packet?.devices?.length && packet.state !== 'ok');
  let status;
  if (packet?.state === 'disabled') status = 'GPU telemetry is off. Start the companion with --gpu-telemetry auto to sample this host, or use demo for an explicitly simulated device.';
  else if (!packet || state.telemetryError) status = state.telemetryError || 'GPU telemetry is unavailable. Scheduler capture continues independently.';
  else if (packet.state !== 'ok') status = `${packet.error || 'GPU readings are unavailable.'}${packet.devices?.length ? ' Last successful values are retained and marked stale.' : ''}`;
  else status = `${simulated ? 'Simulated device readings for UI testing.' : 'Current host readings from nvidia-smi.'} ${age === null ? '' : `Last sample ${duration(Math.max(0, age) * 1000)} ago.`}`;
  if (stale && packet?.devices?.length) status += ' STALE — these values are not current.';
  if (packet?.state !== 'disabled') status += ' These readings are not the hardware history of the selected capture.';
  $('gpu-status').textContent = status;
  $('gpu-status').classList.toggle('stale', stale && packet?.state !== 'disabled');
  const cards = document.createDocumentFragment();
  const devices = [...(packet?.devices || [])].sort((a, b) => String(a.uuid).localeCompare(String(b.uuid)));
  for (const device of devices) {
    const card = element('article', `gpu-card${stale ? ' stale' : ''}`); card.dataset.uuid = device.uuid;
    const heading = element('div', 'gpu-card-heading');
    heading.append(element('h3', '', device.name || 'NVIDIA GPU'), element('span', 'gpu-index', `GPU ${device.index ?? '—'}`));
    card.append(heading, element('p', 'gpu-identity', device.uuid || 'UUID unavailable'));
    const stats = element('dl', 'gpu-stats');
    detailPair(stats, 'Utilization', telemetryNumber(device.utilization_percent, '%'));
    const used = typeof device.memory_used_mib === 'number' ? device.memory_used_mib / 1024 : null;
    const total = typeof device.memory_total_mib === 'number' ? device.memory_total_mib / 1024 : null;
    detailPair(stats, 'Memory', `${telemetryNumber(used, '', 1)} / ${telemetryNumber(total, 'GiB', 1)}`);
    detailPair(stats, 'Temperature', telemetryNumber(device.temperature_c, '°C'));
    detailPair(stats, 'Power', telemetryNumber(device.power_w, 'W', 1));
    detailPair(stats, 'Power limit', telemetryNumber(device.power_limit_w, 'W', 0));
    detailPair(stats, 'SM clock', telemetryNumber(device.sm_clock_mhz, 'MHz'));
    card.append(stats);
    const meter = element('div', 'memory-meter');
    if (total > 0 && used !== null) {
      const fill = element('i'); fill.style.width = `${Math.max(0, Math.min(100, used / total * 100))}%`; meter.append(fill);
      meter.title = `${telemetryNumber(used, 'GiB', 1)} used of reported ${telemetryNumber(total, 'GiB', 1)}`;
    } else meter.title = 'Memory usage unavailable';
    card.append(meter, gpuSparkline(packet.history, device.uuid),
      element('span', 'gpu-history-label', `${stale ? 'Stale values · ' : ''}Recent utilization samples · gaps preserved`));
    cards.append(card);
  }
  $('gpu-cards').replaceChildren(cards);
}

function buildRows(c, v) {
  if (!c) { state.rows = []; state.visibleRequests = []; return; }
  const requests = [...c.requests.values()].filter(request => matchesRequest(request, state.filter));
  state.visibleRequests = requests;
  const relevant = requests.filter(request => {
    const end = request.current ? v.cursor : request.terminal?.start ?? request.last;
    return intervalOverlap(request.first, end, v.left, v.right);
  }).sort((a, b) => a.first - b.first || a.id.localeCompare(b.id));
  const included = new Set(requests.map(request => request.key));
  const engines = new Map();
  for (const step of c.steps.values()) {
    if (state.filter && !step.members.some(member => included.has(member.requestKey))) continue;
    if (!intervalOverlap(step.start, step.end ?? v.cursor, v.left, v.right)) continue;
    if (!engines.has(step.engine)) engines.set(step.engine, []);
    engines.get(step.engine).push(step);
  }
  const rows = [];
  rows.push({kind: 'group', title: 'ENGINE EXECUTION', subtitle: 'Host-observed calls'});
  if (!engines.size) rows.push({kind: 'empty', title: 'No steps in this window'});
  for (const [engine, steps] of engines) rows.push({kind: 'engine', title: `Engine ${engine}`, subtitle: 'Scheduler work', steps});
  if (state.view === 'lanes') {
    rows.push({kind: 'group', title: 'LANE OCCUPANCY', subtitle: 'Actual ninfer lane IDs'});
    const lanes = new Map();
    for (const request of relevant) {
      for (const span of stateSpans(request, v.cursor)) {
        if (span.lane < 0 || !intervalOverlap(span.start, span.end, v.left, v.right)) continue;
        const key = `${request.engine}:${span.lane}`;
        if (!lanes.has(key)) lanes.set(key, {kind: 'lane', title: `Lane ${span.lane}`, subtitle: `Engine ${request.engine}`, entries: [], steps: [], key});
        lanes.get(key).entries.push({request, span});
      }
    }
    for (const row of [...lanes.values()].sort((a, b) => a.key.localeCompare(b.key, undefined, {numeric: true}))) {
      const stepKeys = new Set();
      for (const {request} of row.entries) for (const step of request.steps) {
        if (!exactStep(step) || stepKeys.has(step.key)) continue;
        const member = step.members.find(member => member.requestKey === request.key && `${step.engine}:${member.lane}` === row.key);
        if (member) { row.steps.push({step, request}); stepKeys.add(step.key); }
      }
      rows.push(row);
    }
    const waiting = relevant.filter(request => stateSpans(request, v.cursor).some(span => span.lane < 0 && intervalOverlap(span.start, span.end, v.left, v.right)));
    if (waiting.length) {
      rows.push({kind: 'group', title: 'UNASSIGNED / QUEUED', subtitle: `${waiting.length} requests`});
      for (const request of waiting.slice(0, 300)) rows.push({kind: 'request', request, queueOnly: true});
    }
    if (!lanes.size && !waiting.length) rows.push({kind: 'empty', title: 'No lanes in this window'});
  } else {
    const groups = new Map();
    for (const request of relevant) {
      const agent = request.metadata.agent_id || 'Unlabelled requests';
      if (!groups.has(agent)) groups.set(agent, []);
      groups.get(agent).push(request);
    }
    let total = 0;
    for (const [agent, members] of groups) {
      rows.push({kind: 'group', title: String(agent), subtitle: `${members.length} request${members.length === 1 ? '' : 's'}`});
      for (const request of members) {
        if (++total > 500) break;
        rows.push({kind: 'request', request});
      }
      if (total > 500) break;
    }
    if (!groups.size) rows.push({kind: 'empty', title: state.filter ? 'No matching requests in this window' : 'No requests in this window'});
    // A request chosen from the recent list must remain reachable beyond the
    // render cap. Keep the normal order, then include that selected request.
    const selected = relevant.find(request => request.key === state.selected?.requestKey);
    const extraSelected = selected && !rows.some(row => row.request === selected);
    if (extraSelected) {
      rows.push({kind: 'group', title: String(selected.metadata.agent_id || 'Unlabelled requests'), subtitle: 'Selected request'});
      rows.push({kind: 'request', request: selected});
    }
    if (relevant.length > 500) rows.push({kind: 'empty', title: `Showing 500 requests${extraSelected ? ' plus the selected request' : ''}. Filter to inspect more.`});
  }
  let y = 0;
  for (const row of rows) { row.y = y; row.height = row.kind === 'group' ? 30 : 43; y += row.height; }
  state.rows = rows;
  $('timeline-space').style.height = `${Math.max(state.height, y + 39)}px`;
  if (state.pendingJump) {
    const row = rows.find(item => item.request?.key === state.pendingJump);
    if (row) { scroller.scrollTop = Math.max(0, row.y - 45); state.pendingJump = null; }
  }
  canvas.setAttribute('aria-label', `Scheduler timeline: ${relevant.length} visible requests; ${engines.size} engine tracks. Window ${formatTime(v.left)} to ${formatTime(v.right)}.`);
}

function updatePicker(c) {
  const requests = state.visibleRequests.slice(0, 1000);
  const selected = state.visibleRequests.find(request => request.key === state.selected?.requestKey);
  if (selected && !requests.includes(selected)) requests.push(selected);
  const signature = `${state.captureId}|${state.filter}|${requests.map(request => `${request.key}:${request.metadata.agent_id || ''}:${request.metadata.external_id || ''}`).join('|')}`;
  if (signature === state.lastPickerSignature) return;
  $('request-select').replaceChildren(new Option('Select a request…', ''));
  for (const request of requests) {
    $('request-select').add(new Option(`${short(requestLabel(request), 34)} · ${short(request.id, 16)}`, request.key));
  }
  state.lastPickerSignature = signature;
  $('request-select').value = state.selected?.requestKey || '';
}

function roundedRect(x, y, width, height, radius) {
  context.beginPath();
  context.roundRect(x, y, Math.max(0, width), height, radius);
}

function ellipsis(text, maxWidth) {
  let result = String(text);
  if (context.measureText(result).width <= maxWidth) return result;
  while (result.length && context.measureText(`${result}…`).width > maxWidth) result = result.slice(0, -1);
  return `${result}…`;
}

function drawLabel(row, y) {
  const request = row.request;
  const selected = request && state.selected?.requestKey === request.key;
  context.fillStyle = selected ? '#283138' : row.kind === 'group' ? '#1b2227' : '#171d21';
  context.fillRect(0, y, state.labelWidth, row.height);
  if (selected) { context.fillStyle = '#dda46c'; context.fillRect(0, y, 2, row.height); }
  if (row.kind === 'group') {
    context.fillStyle = '#a0afb9'; context.font = '600 9px system-ui,sans-serif';
    context.fillText(ellipsis(row.title, state.labelWidth - 28), 15, y + 19);
    return;
  }
  if (row.kind === 'empty') {
    context.font = '10px system-ui,sans-serif'; context.fillStyle = '#697c88';
    context.fillText(ellipsis(row.title, state.width - 30), 15, y + 26);
    return;
  }
  let title = row.title;
  let subtitle = row.subtitle;
  if (request) {
    title = request.metadata.external_id || `Request ${request.id}`;
    const cursor = viewport(capture()).cursor;
    const current = stateAt(request, cursor);
    subtitle = `${current?.lane >= 0 ? `Lane ${current.lane} · ` : ''}${STATE_NAMES[current?.state] || current?.state || 'State unavailable'}`;
  }
  context.font = '11px system-ui,sans-serif'; context.fillStyle = '#d1dbe1';
  context.fillText(ellipsis(title, state.labelWidth - 27), 15, y + 18);
  context.font = '9px system-ui,sans-serif'; context.fillStyle = '#718491';
  context.fillText(ellipsis(subtitle || '', state.labelWidth - 27), 15, y + 33);
  if (request) state.hits.push({x: 0, y, width: state.labelWidth, height: row.height, kind: 'request', requestKey: request.key});
}

function paintSpan(start, end, y, height, color, v, options = {}) {
  const available = state.width - state.labelWidth - 20;
  const scale = available / Math.max(1, v.right - v.left);
  if (!intervalOverlap(start, end, v.left, v.right)) return null;
  const x = state.labelWidth + 10 + Math.max(0, start - v.left) * scale;
  const right = state.labelWidth + 10 + Math.min(v.right - v.left, Math.max(0, end - v.left)) * scale;
  const width = Math.max(1.8, right - x);
  context.globalAlpha = options.alpha ?? 1;
  roundedRect(x, y, width, height, width > 5 ? 3 : 0);
  context.fillStyle = color;
  context.fill();
  context.globalAlpha = 1;
  if (options.outline) {
    context.strokeStyle = options.outline;
    context.lineWidth = 1;
    context.setLineDash(options.dashed ? [3, 3] : []);
    context.stroke();
    context.setLineDash([]);
  }
  if (options.label && width > 24) {
    context.save();
    context.beginPath(); context.rect(x + 3, y, Math.max(0, width - 6), height); context.clip();
    context.font = options.small ? '9px system-ui,sans-serif' : '10px system-ui,sans-serif';
    context.fillStyle = options.textColor || '#17211e';
    context.fillText(ellipsis(options.label, width - 12), x + 6, y + height / 2 + 3.5);
    context.restore();
  }
  return {x, y, width, height};
}

function drawState(request, span, y, v) {
  if (span.start > v.cursor) return;
  const end = Math.min(span.end, v.cursor);
  const color = palette[span.state] || palette.unknown;
  const waiting = span.state !== 'queued';
  const box = paintSpan(span.start, end, y + 13, 18, color, v, {
    alpha: waiting ? .2 : .42, outline: `${color}90`, dashed: waiting,
    label: STATE_NAMES[span.state] || span.state, textColor: waiting ? '#9cacb5' : '#c1ccd4', small: true,
  });
  if (box) state.hits.push({...box, kind: 'state', requestKey: request.key, segment: span});
}

function drawStep(step, request, y, v) {
  if (step.start > v.cursor) return;
  const end = Math.min(step.end ?? v.cursor, v.cursor);
  const selected = state.selected?.kind === 'step' && state.selected.key === step.key;
  const label = `${phaseName(step)}${exactStep(step) && step.members.length > 1 ? ` B${step.members.length}` : ''}`;
  const color = palette[step.phase] || palette.unknown;
  const box = paintSpan(step.start, end, y + 10, 24, color, v, {
    alpha: step.incomplete ? .5 : exactStep(step) ? .95 : .65,
    outline: selected ? '#f1e1ca' : step.incomplete ? palette.error : null,
    dashed: step.incomplete,
    label,
    textColor: '#14201a',
  });
  if (box) state.hits.push({...box, kind: 'step', key: step.key, requestKey: request?.key});
}

function draw(c, v) {
  const width = scroller.clientWidth;
  const height = scroller.clientHeight;
  const dpr = Math.min(window.devicePixelRatio || 1, 2);
  if (state.width !== width || state.height !== height || state.dpr !== dpr) {
    state.width = width; state.height = height; state.dpr = dpr;
    canvas.width = Math.round(width * dpr); canvas.height = Math.round(height * dpr);
    canvas.style.height = `${height}px`;
    state.labelWidth = width < 650 ? 151 : width < 900 ? 185 : 205;
  }
  context.setTransform(dpr, 0, 0, dpr, 0, 0);
  context.clearRect(0, 0, width, height);
  context.fillStyle = '#14191d'; context.fillRect(0, 0, width, height);
  state.hits = [];
  const scroll = scroller.scrollTop;
  const rowTop = 38;
  const plotLeft = state.labelWidth + 10;
  const plotWidth = Math.max(1, width - plotLeft - 10);
  const scale = plotWidth / Math.max(1, v.right - v.left);
  const tickCount = Math.max(3, Math.floor(plotWidth / 105));
  const raw = (v.right - v.left) / tickCount;
  const magnitude = 10 ** Math.floor(Math.log10(Math.max(1, raw)));
  const step = [1, 2, 5, 10].map(n => n * magnitude).find(n => n >= raw) || magnitude * 10;
  const ticks = [];
  for (let t = Math.ceil(v.left / step) * step; t <= v.right; t += step) ticks.push(t);

  context.save(); context.beginPath(); context.rect(0, rowTop, width, height - rowTop); context.clip();
  for (const row of state.rows) {
    const y = rowTop + row.y - scroll;
    if (y + row.height < rowTop || y > height) continue;
    context.fillStyle = row.kind === 'group' ? '#1b2227' : row.kind === 'engine' ? '#192126' : '#151b1f';
    context.fillRect(state.labelWidth, y, width - state.labelWidth, row.height);
    context.strokeStyle = '#27323a65'; context.lineWidth = 1;
    context.beginPath(); context.moveTo(0, y + row.height - .5); context.lineTo(width, y + row.height - .5); context.stroke();
    if (row.kind === 'group') {
      context.font = '9px system-ui,sans-serif'; context.fillStyle = '#617684';
      context.fillText(row.subtitle || '', plotLeft + 4, y + 19);
    } else {
      for (const tick of ticks) {
        const x = plotLeft + (tick - v.left) * scale;
        context.strokeStyle = '#2d394245'; context.beginPath(); context.moveTo(x, y); context.lineTo(x, y + row.height); context.stroke();
      }
    }
    if (row.kind === 'engine') for (const step of row.steps) drawStep(step, null, y, v);
    if (row.kind === 'request') {
      for (const span of stateSpans(row.request, v.cursor)) if (!row.queueOnly || span.lane < 0) drawState(row.request, span, y, v);
      if (!row.queueOnly) for (const step of row.request.steps) if (exactStep(step)) drawStep(step, row.request, y, v);
      const terminal = row.request.terminal;
      if (terminal && terminal.start >= v.left && terminal.start <= v.right && terminal.start <= v.cursor) {
        const x = plotLeft + (terminal.start - v.left) * scale;
        context.fillStyle = palette[terminal.state] || palette.error;
        context.beginPath(); context.arc(x, y + 22, 3, 0, Math.PI * 2); context.fill();
        state.hits.push({x: x - 5, y: y + 17, width: 10, height: 10, kind: 'state', requestKey: row.request.key, segment: terminal});
      }
    }
    if (row.kind === 'lane') {
      for (const {request, span} of row.entries) drawState(request, span, y, v);
      for (const {step, request} of row.steps) drawStep(step, request, y, v);
    }
    drawLabel(row, y);
  }
  // Loss is a visible cross-track boundary, never silently filled by carried state.
  for (const event of c?.losses || []) {
    if (event.ts_us < v.left || event.ts_us > v.right) continue;
    const x = plotLeft + (event.ts_us - v.left) * scale;
    context.setLineDash([3, 4]); context.strokeStyle = '#db787b'; context.lineWidth = 1;
    context.beginPath(); context.moveTo(x, rowTop); context.lineTo(x, height); context.stroke(); context.setLineDash([]);
  }
  if (v.cursor >= v.left && v.cursor <= v.right) {
    const x = plotLeft + (v.cursor - v.left) * scale;
    context.strokeStyle = state.live ? '#d8a06480' : '#bac8d380';
    context.lineWidth = 1; context.beginPath(); context.moveTo(x, rowTop); context.lineTo(x, height); context.stroke();
  }
  context.restore();

  context.fillStyle = '#171d21'; context.fillRect(0, 0, width, rowTop);
  context.strokeStyle = '#2b353c'; context.lineWidth = 1;
  context.beginPath(); context.moveTo(0, rowTop - .5); context.lineTo(width, rowTop - .5); context.stroke();
  context.font = '600 8px system-ui,sans-serif'; context.fillStyle = '#71838f';
  context.fillText('TRACK', 15, 24);
  context.font = '9px ui-monospace,SFMono-Regular,Consolas,monospace'; context.textAlign = 'center';
  for (const tick of ticks) {
    const x = plotLeft + (tick - v.left) * scale;
    const digits = step >= 1000000 ? 0 : step >= 10000 ? 2 : 3;
    if (x > plotLeft + 10 && x < width - 15) context.fillText(`${(tick / 1000000).toFixed(digits)} s`, x, 24);
  }
  context.textAlign = 'left';
  context.strokeStyle = '#2b363f'; context.beginPath(); context.moveTo(state.labelWidth + .5, 0); context.lineTo(state.labelWidth + .5, height); context.stroke();
  $('empty-state').hidden = Boolean(c && (c.requests.size || c.steps.size));
  if (state.filter && c?.requests.size) $('empty-state').hidden = true;
  if (state.status.source_state === 'error') $('empty-message').textContent = state.status.error || 'The capture source could not be read. Check the companion server output.';
  else $('empty-message').textContent = 'Waiting for native scheduler events. Start a traced ninfer server to see agents, queues, and execution here.';
}

function element(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = String(text);
  return node;
}

function detailPair(list, label, value) {
  if (value === undefined || value === null || value === '') return;
  list.append(element('dt', '', label), element('dd', '', value));
}

function select(item) {
  state.selected = item;
  $('request-select').value = item?.requestKey || '';
  state.dirty = true;
  renderDetails(capture(), viewport(capture()), true);
}

function renderDetails(c, v, force = false) {
  // Keep inspector controls stable while the user is clicking or using the
  // keyboard; live polling must not replace the focused button or disclosure.
  if (!force && $('details').contains(document.activeElement)) return;
  const selection = state.selected;
  if (!selection || !c) { if ($('details').dataset.selected) { $('details').innerHTML = emptyDetails; delete $('details').dataset.selected; } return; }
  const request = selection.requestKey ? c.requests.get(selection.requestKey) : null;
  const step = selection.kind === 'step' ? c.steps.get(selection.key) : null;
  if (selection.kind === 'step' && !step || selection.kind !== 'step' && !request) {
    $('details').replaceChildren(element('div', 'detail-content', 'This event is outside the retained history. Select another event.'));
    $('details').dataset.selected = 'true';
    return;
  }
  const segment = selection.kind === 'state' ? selection.segment : request ? stateAt(request, v.cursor) : null;
  const label = step ? phaseName(step) : STATE_NAMES[segment?.state] || segment?.state || 'Request';
  const wrap = element('div', 'detail-content');
  const phase = element('div', 'detail-phase');
  const dot = element('i'); dot.style.background = palette[step?.phase || segment?.state] || palette.queued;
  phase.append(dot, document.createTextNode(label)); wrap.append(phase);
  wrap.append(element('h2', 'detail-title', request ? requestLabel(request) : `Engine ${step.engine}`));
  wrap.append(element('p', 'detail-subtitle', step ? `${step.phase} · step ${step.id}` : `Request ${request.id}`));
  const start = step?.start ?? segment?.start ?? request?.first ?? 0;
  const end = step ? Math.min(step.end ?? v.cursor, v.cursor) : selection.kind === 'state' ? segment?.end ?? (TERMINAL.has(segment?.state) ? segment.start : v.cursor) : request?.terminal?.start ?? v.cursor;
  wrap.append(element('div', 'detail-duration', TERMINAL.has(segment?.state) && selection.kind === 'state' ? formatTime(segment.start) : duration(Math.max(0, end - (selection.kind === 'request' ? request.first : start)))));
  wrap.append(element('div', 'detail-caption', step ? step.end === null ? 'Open scheduler interval' : 'Recorded scheduler interval' : selection.kind === 'request' ? 'Observed request lifetime' : TERMINAL.has(segment?.state) ? 'Terminal event at capture time' : 'Time in this state'));
  const list = element('dl', 'detail-grid');
  detailPair(list, 'Start', formatTime(selection.kind === 'request' ? request.first : start, 6));
  detailPair(list, 'End', step?.end === null || !step && request?.current && selection.kind === 'request' ? 'Open' : formatTime(end, 6));
  detailPair(list, 'Engine', step?.engine || request?.engine);
  if (request) {
    const m = request.metadata;
    detailPair(list, 'Request ID', request.id);
    detailPair(list, 'External ID', m.external_id);
    detailPair(list, 'Agent', m.agent_id);
    detailPair(list, 'Session', m.session_id);
    detailPair(list, 'Parent agent', m.parent_agent_id);
    detailPair(list, 'Lane', segment?.lane >= 0 ? segment.lane : m.lane >= 0 ? m.lane : 'Unassigned');
    detailPair(list, 'Prompt tokens', m.prompt_tokens === undefined ? undefined : count(m.prompt_tokens));
    detailPair(list, 'Computed tokens', m.computed_prompt_tokens === undefined ? undefined : count(m.computed_prompt_tokens));
    detailPair(list, 'Reused tokens', m.reused_tokens === undefined ? undefined : count(m.reused_tokens));
    detailPair(list, 'Output tokens', m.generated_tokens === undefined ? undefined : count(m.generated_tokens));
    if (segment?.reason || m.reason) detailPair(list, 'Reason', segment?.reason || m.reason);
  }
  if (step) {
    detailPair(list, 'Scope', exactStep(step) ? 'Recorded member set' : 'Whole scheduler round');
    detailPair(list, exactStep(step) ? 'Batch members' : 'Round candidates', count(step.members.length));
    for (const [key, name] of [['prompt_tokens', 'Prompt tokens'], ['processed_tokens', 'Processed tokens'], ['generated_tokens', 'Generated tokens'], ['emitted_tokens', 'Emitted tokens'], ['accepted_tokens', 'Accepted drafts'], ['draft_tokens', 'Drafted tokens']]) {
      detailPair(list, name, step.metadata[key] === undefined ? undefined : count(step.metadata[key]));
    }
  }
  if (request && selection.kind === 'request') {
    const summary = requestSummary(request, v.cursor);
    wrap.append(element('h3', 'detail-section-title', 'Observed lifecycle states'));
    const states = element('dl', 'phase-totals');
    for (const [name, us] of Object.entries(summary.stateDurations)) {
      detailPair(states, STATE_NAMES[name] || name, duration(us));
    }
    if (!states.children.length) detailPair(states, 'No state intervals', '—');
    wrap.append(states, element('h3', 'detail-section-title', 'Exact recorded work'));
    const phases = element('dl', 'phase-totals');
    for (const [name, us] of Object.entries(summary.phaseDurations)) {
      detailPair(phases, PHASE_NAMES[name] || name, duration(us));
    }
    if (!phases.children.length) detailPair(phases, 'No exact intervals', '—');
    wrap.append(phases, element('p', 'selection-hint', 'State time overlaps execution time; do not add these totals. Work is measured at host call boundaries, not GPU kernels.'));
    if (summary.hasRound) wrap.append(element('p', 'selection-hint', 'Broader rounds list this request as a candidate. Their durations are excluded from its exact work totals.'));
    if (summary.partial) wrap.append(element('div', 'detail-warning', `Partial history. ${duration(summary.unknownUs)} inside the observed lifetime has unknown state. Earlier or lost work may be missing from these totals.`));
    const jump = element('button', 'jump-button inspector-jump', 'Jump to request on timeline');
    jump.addEventListener('click', () => jumpToRequest(request)); wrap.append(jump);
  }
  wrap.append(list);
  if (step && !exactStep(step)) wrap.append(element('div', 'detail-warning', 'This span covers the complete scheduler round. The listed requests are candidates; the trace does not claim that every candidate executed simultaneously.'));
  if (step?.incomplete || segment?.incomplete) wrap.append(element('div', 'detail-warning', step?.metadata.success === false && !step.closedByLoss ? 'This scheduler call failed. The interval records its duration until failure.' : 'This interval is incomplete because recording ended or events were lost. Its duration is a recorded boundary, not proof of uninterrupted execution.'));
  if (request?.metadata.snapshot || segment?.event?.snapshot) wrap.append(element('div', 'selection-hint', 'State carried into the retained window. The request may have started before this window.'));
  if (step?.members.length) {
    wrap.append(element('h3', 'detail-section-title', exactStep(step) ? 'Batch membership' : 'Round candidates'));
    const members = element('ul', 'member-list');
    for (const member of step.members) {
      const target = c.requests.get(member.requestKey);
      const item = element('li'); const button = element('button');
      button.append(element('span', '', target ? requestLabel(target) : member.request_id), element('small', '', `Lane ${member.lane}`));
      button.addEventListener('click', () => select({kind: 'request', requestKey: member.requestKey}));
      item.append(button); members.append(item);
    }
    wrap.append(members);
  }
  const raw = element('details'); raw.append(element('summary', '', 'Recorded event fields'));
  raw.append(element('pre', 'detail-json', JSON.stringify(step?.metadata || segment?.event || request?.metadata, null, 2)));
  wrap.append(raw);
  // Preserve the raw-fields disclosure across live refreshes.
  const open = $('details').querySelector('details')?.open;
  raw.open = Boolean(open);
  $('details').replaceChildren(wrap); $('details').dataset.selected = 'true';
}

function hitAt(event) {
  const rect = canvas.getBoundingClientRect();
  const x = event.clientX - rect.left, y = event.clientY - rect.top;
  if (y < 38) return null;
  for (let i = state.hits.length - 1; i >= 0; i--) {
    const hit = state.hits[i];
    if (x >= hit.x && x <= hit.x + hit.width && y >= hit.y && y <= hit.y + hit.height) return hit;
  }
  return null;
}

function tooltip(hit, event) {
  if (!hit || state.drag) { $('tooltip').hidden = true; return; }
  const c = capture(), v = viewport(c);
  const request = c?.requests.get(hit.requestKey);
  let text = '';
  if (hit.kind === 'step') {
    const step = c?.steps.get(hit.key);
    if (!step) return;
    text = `${phaseName(step)} · ${duration((step.end ?? v.cursor) - step.start)}${step.end === null ? ' (open)' : ''}\n${exactStep(step) ? 'Members' : 'Candidates'}: ${step.members.map(member => `${member.request_id} / lane ${member.lane}`).join(', ')}${step.incomplete ? '\nIncomplete interval' : ''}`;
  } else if (hit.kind === 'state') {
    text = `${request ? requestLabel(request) : ''}\n${STATE_NAMES[hit.segment.state] || hit.segment.state} · ${TERMINAL.has(hit.segment.state) ? formatTime(hit.segment.start) : duration((hit.segment.end ?? v.cursor) - hit.segment.start)}${hit.segment.reason ? `\n${hit.segment.reason}` : ''}`;
  } else if (request) text = `${requestLabel(request)}\nRequest ${request.id}\n${request.metadata.session_id ? `Session ${request.metadata.session_id}` : 'Click to inspect'}`;
  $('tooltip').textContent = text;
  $('tooltip').hidden = false;
  const bounds = $('tooltip').getBoundingClientRect();
  $('tooltip').style.left = `${Math.max(8, Math.min(event.clientX + 12, innerWidth - bounds.width - 12))}px`;
  $('tooltip').style.top = `${Math.max(8, Math.min(event.clientY + 15, innerHeight - bounds.height - 12))}px`;
}

canvas.addEventListener('pointerdown', event => {
  state.drag = {x: event.clientX, y: event.clientY, end: state.pausedEnd, scroll: scroller.scrollTop, moved: false};
  canvas.setPointerCapture(event.pointerId);
});
canvas.addEventListener('pointermove', event => {
  if (state.drag && event.pointerType === 'touch') {
    const dx = event.clientX - state.drag.x, dy = event.clientY - state.drag.y;
    if (Math.abs(dy) > 4 && Math.abs(dy) > Math.abs(dx)) {
      state.drag.moved = true; scroller.scrollTop = state.drag.scroll - dy;
      $('tooltip').hidden = true; return;
    }
  }
  if (state.drag && !state.live) {
    const dx = event.clientX - state.drag.x;
    if (Math.abs(dx) > 4) state.drag.moved = true;
    if (state.drag.moved) {
      const v = viewport(capture());
      const span = state.window === 'all' ? v.right - v.left : state.window;
      state.pausedEnd = Math.max(0, Math.min(v.now, (state.drag.end ?? v.now) - dx * span / Math.max(1, state.width - state.labelWidth - 20)));
      state.dirty = true; $('tooltip').hidden = true; canvas.style.cursor = 'grabbing'; return;
    }
  }
  const hit = hitAt(event);
  canvas.style.cursor = hit ? 'pointer' : state.live ? 'default' : 'grab';
  tooltip(hit, event);
});
canvas.addEventListener('pointerup', event => {
  const moved = state.drag?.moved;
  state.drag = null;
  canvas.style.cursor = 'default';
  if (!moved) { const hit = hitAt(event); if (hit) select(hit); }
});
canvas.addEventListener('pointercancel', () => { state.drag = null; });
canvas.addEventListener('pointerleave', () => { $('tooltip').hidden = true; });
canvas.addEventListener('wheel', event => {
  if (!event.ctrlKey && !event.metaKey) return;
  event.preventDefault(); zoom(event.deltaY > 0 ? 1.25 : .8);
}, {passive: false});
scroller.addEventListener('scroll', () => { state.dirty = true; $('tooltip').hidden = true; });

$('pause-button').addEventListener('click', () => changeLive(!state.live));
$('live-button').addEventListener('click', () => changeLive(true));
$('zoom-in').addEventListener('click', () => zoom(.5));
$('zoom-out').addEventListener('click', () => zoom(2));
$('window-select').addEventListener('change', event => setWindow(event.target.value));
$('filter').addEventListener('input', event => {
  state.filter = event.target.value.trim().toLocaleLowerCase(); state.dirty = true; scroller.scrollTop = 0;
});
$('request-sort').addEventListener('change', event => { state.requestSort = event.target.value; state.dirty = true; });
$('active-only').addEventListener('change', event => { state.activeOnly = event.target.checked; state.dirty = true; });
for (const view of ['agents', 'lanes']) $('view-' + view).addEventListener('click', () => {
  state.view = view;
  for (const other of ['agents', 'lanes']) {
    $('view-' + other).classList.toggle('selected', other === view);
    $('view-' + other).setAttribute('aria-pressed', String(other === view));
  }
  scroller.scrollTop = 0; state.dirty = true;
});
$('capture-select').addEventListener('change', event => {
  state.captureId = event.target.value; state.autoCapture = false; state.selected = null;
  state.lastPickerSignature = ''; scroller.scrollTop = 0; state.dirty = true;
  state.pausedEnd = captureNow(capture());
});
$('request-select').addEventListener('change', event => select(event.target.value ? {kind: 'request', requestKey: event.target.value} : null));
$('clear-selection').addEventListener('click', () => select(null));
$('time-scrubber').addEventListener('input', event => {
  changeLive(false); state.pausedEnd = captureNow(capture()) * Number(event.target.value) / 1000; state.dirty = true;
});
document.addEventListener('keydown', event => {
  if (event.ctrlKey || event.metaKey || event.altKey || /^(INPUT|SELECT|TEXTAREA|BUTTON|A)$/.test(event.target.tagName)) return;
  if (event.code === 'Space') { event.preventDefault(); changeLive(!state.live); }
  if (event.key === '+' || event.key === '=') { event.preventDefault(); zoom(.5); }
  if (event.key === '-') { event.preventDefault(); zoom(2); }
  if (event.key === 'Escape') select(null);
  if (event.key === 'ArrowLeft' || event.key === 'ArrowRight') {
    event.preventDefault(); changeLive(false);
    const v = viewport(capture()), sign = event.key === 'ArrowLeft' ? -1 : 1;
    state.pausedEnd = Math.max(0, Math.min(v.now, v.cursor + sign * (v.right - v.left) / 4)); state.dirty = true;
  }
});
new ResizeObserver(() => { state.dirty = true; }).observe(scroller);

let detailsPaint = 0;
function frame(now) {
  if ((state.dirty || state.live) && now - state.lastPaint > 90) {
    const c = capture(), v = viewport(c);
    state.width = scroller.clientWidth === state.width ? state.width : -1;
    updateStatus(); metrics(c, v); buildRows(c, v); updatePicker(c); draw(c, v);
    if (state.dirty || now - state.lastOverviewPaint > 500) {
      renderOverview(c, v); renderRequests(c, v); renderTelemetry(); state.lastOverviewPaint = now;
    }
    if (state.dirty || now - detailsPaint > 500) { renderDetails(c, v); detailsPaint = now; }
    state.dirty = false; state.lastPaint = now;
  }
  requestAnimationFrame(frame);
}
requestAnimationFrame(frame);
poll();
pollTelemetry();
