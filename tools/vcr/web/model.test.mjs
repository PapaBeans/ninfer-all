import test from 'node:test';
import assert from 'node:assert/strict';
import {TimelineModel, requestKey, stateAt, stateSpans, matchesRequest, requestSummary, currentOverview, sortedRequests} from './model.mjs';

const event = (type, ts, more = {}) => ({type, ts_us: ts, capture_id: 'capture-A', engine_id: 'engine-1', ...more});
const state = (ts, request_id, name, lane = -1, more = {}) => event('request_state', ts, {request_id, state: name, lane, ...more});

test('queue wait and decode-ready time remain separate from executed work', () => {
  const model = new TimelineModel();
  model.ingest([
    event('capture_start', 0), state(10, 'r1', 'queued', -1, {agent_id: 'Research'}),
    state(20, 'r1', 'prefill_ready', 0),
    event('step_begin', 25, {step_id: 'p1', phase: 'prefill', members: [{request_id: 'r1', lane: 0}]}),
    event('step_end', 35, {step_id: 'p1'}), state(36, 'r1', 'decode_ready', 0),
    event('step_begin', 50, {step_id: 'd1', phase: 'decode', members: [{request_id: 'r1', lane: 0}]}),
    event('step_end', 55, {step_id: 'd1'}), state(60, 'r1', 'completed', 0),
  ]);
  const c = model.captures.get('capture-A'), request = c.requests.get(requestKey('engine-1', 'r1'));
  assert.equal(stateAt(request, 15).state, 'queued');
  assert.equal(stateAt(request, 42).state, 'decode_ready');
  assert.equal(stateAt(request, 61).state, 'completed');
  assert.deepEqual(request.steps.map(step => [step.phase, step.start, step.end]), [['prefill', 25, 35], ['decode', 50, 55]]);
  assert.equal(request.metadata.agent_id, 'Research');
});

test('actual engine lane reuse does not merge request identities', () => {
  const model = new TimelineModel();
  model.ingest([state(0, 'a', 'queued'), state(10, 'b', 'queued'), state(20, 'a', 'prefill_ready', 3),
    state(60, 'a', 'completed', 3), state(65, 'b', 'prefill_ready', 3), state(80, 'b', 'completed', 3)]);
  const c = model.captures.get('capture-A');
  const a = c.requests.get(requestKey('engine-1', 'a')), b = c.requests.get(requestKey('engine-1', 'b'));
  assert.equal(c.requests.size, 2);
  assert.deepEqual(stateSpans(a, 100).filter(span => span.lane === 3).map(span => [span.start, span.end]), [[20, 60]]);
  assert.deepEqual(stateSpans(b, 100).filter(span => span.lane === 3).map(span => [span.start, span.end]), [[65, 80]]);
});

test('capture identity and engine identity prevent ID collisions', () => {
  const model = new TimelineModel();
  model.ingest([state(0, '1', 'queued'), state(1, '1', 'queued', -1, {engine_id: 'engine-2'}),
    state(0, '1', 'queued', -1, {capture_id: 'capture-B'})]);
  assert.equal(model.captures.size, 2);
  assert.equal(model.captures.get('capture-A').requests.size, 2);
  assert.equal(model.captures.get('capture-B').requests.size, 1);
});

test('loss announced at 100 closes work at last trustworthy 12, leaving the gap unknown', () => {
  const model = new TimelineModel();
  model.ingest([state(0, 'a', 'decode_ready', 0),
    event('step_begin', 5, {step_id: '1', phase: 'decode', members: [{request_id: 'a', lane: 0}]}),
    event('counters', 12, {running: 1}),
    event('loss', 100, {count: 4})]);
  const c = model.captures.get('capture-A'), request = c.requests.get(requestKey('engine-1', 'a'));
  const step = [...c.steps.values()][0];
  assert.equal(step.end, 12); assert.equal(step.incomplete, true);
  assert.equal(request.segments[0].end, 12);
  assert.equal(request.current.start, 12);
  assert.equal(c.losses[0].ts_us, 100, 'the announcement timestamp is preserved');
  assert.equal(stateAt(request, 20).state, 'unknown');
  assert.equal(stateAt(request, 20).lane, -1);
  assert.equal(stateAt(request, 99).state, 'unknown');
  model.ingest([state(130, 'a', 'decode_ready', 0)]);
  assert.equal(stateAt(request, 131).state, 'decode_ready');
  assert.equal(stateAt(request, 20).state, 'unknown');
  model.ingest([event('step_end', 140, {step_id: '1'})]);
  assert.equal(step.end, 12, 'late end must not extend execution across a loss boundary');
});

test('queued cancellation and incomplete capture shutdown close states', () => {
  const model = new TimelineModel();
  model.ingest([state(0, 'a', 'queued'), state(20, 'a', 'cancelled'), state(30, 'b', 'prefill_ready', 1),
    event('capture_end', 70)]);
  const c = model.captures.get('capture-A');
  assert.equal(c.requests.get(requestKey('engine-1', 'a')).terminal.state, 'cancelled');
  const b = c.requests.get(requestKey('engine-1', 'b'));
  assert.equal(b.current, null); assert.equal(b.segments[0].end, 70);
  assert.equal(b.segments[0].incomplete, true); assert.equal(c.ended, 70);
});

test('repeated state updates refresh progress without splitting intervals', () => {
  const model = new TimelineModel();
  model.ingest([state(0, 'a', 'decode_ready', 0, {generated_tokens: 1, session_id: 'session-7'}),
    state(10, 'a', 'decode_ready', 0, {generated_tokens: 4}), state(20, 'a', 'completed', 0)]);
  const request = model.captures.get('capture-A').requests.get(requestKey('engine-1', 'a'));
  assert.equal(request.segments.length, 1); assert.equal(request.segments[0].start, 0);
  assert.equal(request.metadata.generated_tokens, 4); assert.equal(matchesRequest(request, 'session-7'), true);
});

test('an orphan step end is counted without inventing a start time', () => {
  const model = new TimelineModel();
  model.ingest([event('step_end', 100, {step_id: 'missing'})]);
  const c = model.captures.get('capture-A');
  assert.equal(c.steps.size, 0); assert.equal(c.warnings, 1);
});

test('request breakdown clips to cursor, excludes round candidates, and keeps work separate from state', () => {
  const model = new TimelineModel();
  model.ingest([state(0, 'a', 'queued'), state(10, 'a', 'prefill_ready', 0),
    event('step_begin', 12, {step_id: 'p', phase: 'prefill', scope: 'exact', members: [{request_id: 'a', lane: 0}]}),
    event('step_end', 20, {step_id: 'p'}), state(20, 'a', 'decode_ready', 0),
    event('step_begin', 25, {step_id: 'd', phase: 'decode', scope: 'round', members: [{request_id: 'a', lane: 0}]}),
    event('step_end', 40, {step_id: 'd'}), state(45, 'a', 'completed', 0)]);
  const request = model.captures.get('capture-A').requests.get(requestKey('engine-1', 'a'));
  const partialCursor = requestSummary(request, 15);
  assert.equal(partialCursor.lifetimeUs, 15);
  assert.equal(partialCursor.queuedUs, 10);
  assert.equal(partialCursor.phaseDurations.prefill, 3);
  assert.equal(partialCursor.current.state, 'prefill_ready');
  const finished = requestSummary(request, 100);
  assert.equal(finished.lifetimeUs, 45);
  assert.equal(finished.exactWorkUs, 8);
  assert.equal(finished.stateDurations.decode_ready, 25);
  assert.equal(finished.phaseDurations.decode, undefined);
  assert.equal(finished.hasRound, true);
  assert.equal(finished.partial, false);
});

test('request totals flag loss and checkpoint carry-in without assigning unknown time to queue or work', () => {
  const model = new TimelineModel();
  model.ingest([state(0, 'a', 'queued', -1, {snapshot: true}), event('counters', 12),
    event('loss', 100, {count: 1}), state(130, 'a', 'prefill_ready', 0), state(140, 'a', 'completed', 0)]);
  const request = model.captures.get('capture-A').requests.get(requestKey('engine-1', 'a'));
  const summary = requestSummary(request, 200);
  assert.equal(summary.queuedUs, 12);
  assert.equal(summary.unknownUs, 118);
  assert.equal(summary.knownUs, 22);
  assert.equal(summary.partial, true);
  assert.equal(summary.exactWorkUs, 0);
});

test('current overview uses actual slots, oldest queue order, and releases terminal lanes', () => {
  const model = new TimelineModel();
  model.ingest([event('engine_start', 0, {max_concurrency: 2}),
    state(0, 'a', 'queued'), state(10, 'b', 'queued'), state(20, 'a', 'decode_ready', 1),
    state(30, 'c', 'queued'), state(50, 'a', 'completed', 1)]);
  const c = model.captures.get('capture-A');
  const active = currentOverview(c, 40);
  assert.deepEqual(active.queue.map(item => [item.request.id, item.ageUs]), [['b', 30], ['c', 10]]);
  assert.equal(active.lanes[0].request, null);
  assert.equal(active.lanes[1].request.id, 'a');
  assert.equal(currentOverview(c, 55).lanes[1].request, null);
  assert.deepEqual(sortedRequests([...c.requests.values()], 55, 'queue', true).map(row => row.request.id), ['b', 'c']);
  assert.deepEqual(sortedRequests([...c.requests.values()], 5).map(row => row.request.id), ['a']);
});
