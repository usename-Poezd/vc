import assert from 'node:assert/strict';
import { test } from 'node:test';
import { browser, flush, load } from './helpers.mjs';

const apiModule = await load('api');
const meeting = { meeting_id: 'lecture', title: 'Лекция', states: { meeting_state: 'live' } };
const edge = { node_id: 'edge-1', ws_url: 'wss://edge', token: 'viewer', can_publish: false, audio_mode: 'native' };
const origin = { node_id: 'origin-1', ws_url: 'wss://origin', token: 'speaker', can_publish: true, audio_mode: 'native' };
const permission = () => ({ audio_mode: 'native', expires_at: new Date(Date.now() + 15_000).toISOString() });
const ownState = (approved = false) => ({ is_host: false, self: { user_id: 'student', hand_raised: false, can_publish: approved } });

async function setup({ state = ownState(), connection = edge, overrides = {}, failOrigin = false, mode } = {}) {
  const dom = browser();
  const calls = [];
  const events = [];
  const messages = [];
  const exits = [];
  let expired = 0;
  class Call {
    blockedAudio = false;
    reconnecting = false;
    count = 2;
    disconnects = 0;
    toggles = 0;
    grants = [];
    participantSID = `PA_${calls.length}`;
    constructor(root, _change, _disconnect, _error, reconnect) {
      this.root = root; this.reconnect = reconnect; calls.push(this);
    }
    enabled() { return false; }
    async connect(url, token) {
      events.push(['connect', url, token]);
      if (failOrigin && url === origin.ws_url) throw new Error('Origin unavailable');
    }
    async disconnect() { this.disconnects++; events.push(['disconnect']); }
    async toggle() { this.toggles++; }
    async startAudio() {}
    authorizeAudio(expires) { this.grants.push(expires); }
  }
  const api = {
    audio: async () => permission(),
    participation: async () => structuredClone(state),
    hand: async (_meeting, raised) => { events.push(['hand', raised]); state.self.hand_raised = raised; },
    approve: async (_meeting, id) => { events.push(['approve', id]); },
    join: async (_meeting, role) => { events.push(['join', role]); return origin; },
    ...overrides,
  };
  const { enterRoom } = await load('room', { './api': apiModule, './media': { Call } });
  await enterRoom({ ...meeting, mode }, connection, api, message => exits.push(message), message => messages.push(message), () => expired++);
  await flush();
  return { ...dom, calls, events, messages, exits, api, state, expired: () => expired,
    async close() { dom.get('#leave').onclick?.(); await flush(); } };
}

test('hand can be raised and withdrawn without reconnecting or capturing a device', async () => {
  const app = await setup();
  app.get('#hand').onclick();
  await flush();
  assert.equal(app.get('#hand').textContent, 'Опустить руку');
  app.get('#hand').onclick();
  await flush();
  assert.equal(app.get('#hand').textContent, 'Поднять руку');
  assert.deepEqual(app.events.filter(event => event[0] === 'hand'), [['hand', true], ['hand', false]]);
  assert.equal(app.calls.length, 1);
  assert.equal(app.calls[0].disconnects, 0);
  assert.equal(app.calls[0].toggles, 0);
  await app.close();
});

test('host sees pending hands and approves without receiving or joining with the viewer token', async () => {
  const state = { is_host: true, self: { user_id: 'teacher', hand_raised: false, can_publish: true },
    pending_hands: [{ user_id: 'student_a' }, { user_id: 'student_b' }] };
  const app = await setup({ state, connection: origin });
  assert.equal(app.get('#requests').hidden, false);
  assert.equal(app.get('#hand').hidden, true);
  const entry = app.get('#hands').children[0];
  assert.equal(entry.children[0].textContent, 'student_a');
  entry.children[1].onclick();
  await flush();
  assert.deepEqual(app.events.filter(event => event[0] === 'approve'), [['approve', 'student_a']]);
  assert.equal(app.get('#hands').children.length, 1);
  assert.equal(app.get('#hands').children[0].children[0].textContent, 'student_b');
  assert.equal(app.calls.length, 1);
  await app.close();
});

for (const status of [403, 503]) {
  test(`fresh speaker join denied with ${status} leaves current audio/video session intact`, async () => {
    const app = await setup({ state: ownState(true), overrides: {
      join: async () => { throw new apiModule.RequestError('Не разрешено', false, status); },
    } });
    assert.equal(app.get('#promote').hidden, false);
    app.get('#promote').onclick();
    await flush();
    assert.equal(app.calls.length, 1);
    assert.equal(app.calls[0].disconnects, 0);
    assert.equal(app.get('#room').hidden, false);
    assert.equal(app.get('#promote').disabled, false);
    assert.deepEqual(app.exits, []);
    assert.equal(app.messages.at(-1), 'Не разрешено');
    await app.close();
  });
}

test('Edge approval requires explicit consent then fresh join and connects Origin before leaving Edge', async () => {
  const app = await setup({ state: ownState(true) });
  assert.equal(app.calls.length, 1, 'poll approval must not reconnect automatically');
  assert.equal(app.get('#requests').hidden, true);
  app.get('#promote').onclick();
  await flush();
  assert.deepEqual(app.events, [
    ['connect', edge.ws_url, edge.token], ['join', 'speaker'],
    ['connect', origin.ws_url, origin.token], ['disconnect'],
  ]);
  assert.equal(app.calls.length, 2);
  assert.equal(app.get('#viewer').hidden, true);
  for (const button of app.get('#room').devices) {
    assert.equal(button.hidden, false);
    assert.equal(button.attributes.get('aria-pressed'), 'false');
  }
  assert.equal(app.calls[1].toggles, 0, 'approval is not device permission');
  await app.close();
});

test('Origin viewer obtains fresh join before replacing its same-identity session', async () => {
  const app = await setup({ state: ownState(true), connection: { ...origin, can_publish: false, token: 'origin-viewer' } });
  app.get('#promote').onclick();
  await flush();
  assert.deepEqual(app.events.slice(0, 4), [
    ['connect', origin.ws_url, 'origin-viewer'], ['join', 'speaker'],
    ['disconnect'], ['connect', origin.ws_url, origin.token],
  ]);
  await app.close();
});

test('unavailable Origin during Edge handoff preserves viewer call and permits retry', async () => {
  const app = await setup({ state: ownState(true), failOrigin: true });
  app.get('#promote').onclick();
  await flush();
  assert.equal(app.calls[0].disconnects, 0);
  assert.equal(app.calls[1].disconnects, 1);
  assert.equal(app.get('#viewer').hidden, false);
  assert.equal(app.get('#promote').disabled, false);
  assert.deepEqual(app.exits, []);
  await app.close();
});

test('leaving during join aborts REST and a late grant never starts a replacement room', async () => {
  let resolveJoin;
  let signal;
  const app = await setup({ state: ownState(true), overrides: {
    join: (_meeting, _role, requestSignal) => {
      signal = requestSignal;
      return new Promise(resolve => { resolveJoin = resolve; });
    },
  } });
  app.get('#promote').onclick();
  await flush();
  await app.close();
  assert.equal(signal.aborted, true);
  resolveJoin(origin);
  await flush();
  assert.equal(app.calls.length, 1);
  assert.equal(app.get('#room').hidden, true);
  assert.equal(app.timers.size, 0);
});

test('an old poll cannot overwrite a hand action and polling stops on leave', async () => {
  const app = await setup();
  let resolvePoll;
  app.api.participation = () => new Promise(resolve => { resolvePoll = resolve; });
  const [id, poll] = [...app.timers][0];
  app.timers.delete(id);
  poll();
  await flush();
  app.get('#hand').onclick();
  await flush();
  resolvePoll(ownState());
  await flush();
  assert.equal(app.get('#hand').textContent, 'Опустить руку');
  await app.close();
  assert.equal(app.timers.size, 0);
  assert.equal(app.get('#hand').onclick, null);
});

test('expired API pass disables REST controls without terminating an established media call', async () => {
  const app = await setup({ overrides: {
    participation: async () => { throw new apiModule.RequestError('Пропуск истёк', true, 401); },
  } });
  assert.equal(app.expired(), 1);
  assert.equal(app.calls[0].disconnects, 0);
  assert.equal(app.get('#hand').disabled, true);
  assert.equal(app.timers.size, 0);
  await app.close();
});

test('conference Edge speaker needs no approval and never starts devices automatically', async () => {
  const app = await setup({ mode: 'conference', connection: { ...edge, can_publish: true }, overrides: {
    participation: async () => { throw new Error('Conference must not poll webinar roles'); },
  } });
  assert.equal(app.get('#hand').hidden, true);
  assert.equal(app.get('#requests').hidden, true);
  assert.equal(app.get('#promote').hidden, true);
  assert.equal(app.calls[0].toggles, 0);
  assert.equal(app.calls[0].grants.length, 1);
  assert.equal(app.get('#room').devices.every(button => !button.hidden), true);
  await app.close();
});

test('conference viewer explicitly obtains speaker join without raised hand or capture', async () => {
  const app = await setup({ mode: 'conference' });
  assert.equal(app.get('#promote').hidden, false);
  assert.equal(app.get('#promote').disabled, false);
  assert.equal(app.calls.length, 1);
  app.get('#promote').onclick();
  await flush();
  assert.equal(app.calls.length, 2);
  assert.equal(app.calls[1].toggles, 0);
  assert.equal(app.calls[1].grants.length, 1);
  await app.close();
});

test('audio heartbeat repeats with joined node and session and aborts late response on leave', async () => {
  const nodes = [];
  const first = permission();
  let resolve;
  let signal;
  const app = await setup({ mode: 'conference', overrides: {
    audio: async (_meeting, node, sid, requestSignal) => {
      nodes.push([node, sid]);
      signal = requestSignal;
      if (nodes.length === 1) return first;
      return new Promise(done => { resolve = done; });
    },
  } });
  const [id, timer] = [...app.timers][0];
  app.timers.delete(id);
  timer();
  await flush();
  assert.deepEqual(nodes, [[edge.node_id, 'PA_0'], [edge.node_id, 'PA_0']]);
  await app.close();
  assert.equal(signal.aborted, true);
  resolve(permission());
  await flush();
  assert.deepEqual(app.calls[0].grants, [first.expires_at]);
  assert.equal(app.timers.size, 0);
});

test('audio expiry survives an already running participation response and device actions', async () => {
  let finishPoll;
  const app = await setup({ connection: origin, overrides: {
    participation: () => new Promise(resolve => { finishPoll = resolve; }),
    audio: async () => { throw new apiModule.RequestError('Истёк', true, 401); },
  } });
  assert.equal(app.expired(), 1);
  finishPoll(ownState(true));
  await flush();
  assert.match(app.get('#participation-status').textContent, /Пропуск истёк/);
  assert.equal(app.timers.size, 0);
  app.get('#room').devices[0].onclick();
  await flush();
  assert.match(app.messages.at(-1), /Пропуск истёк/);
  assert.equal(app.calls[0].disconnects, 0);
  await app.close();
});

test('late Edge audio renewal cannot attach after explicit Origin handoff', async () => {
  let finishEdge;
  let oldSignal;
  const grant = permission();
  const app = await setup({ state: ownState(true), overrides: {
    audio: async (_meeting, node, _sid, signal) => {
      if (node === edge.node_id) {
        oldSignal = signal;
        return new Promise(resolve => { finishEdge = resolve; });
      }
      return grant;
    },
  } });
  app.get('#promote').onclick();
  await flush();
  assert.equal(oldSignal.aborted, true);
  assert.deepEqual(app.calls[1].grants, [grant.expires_at]);
  finishEdge(permission());
  await flush();
  assert.deepEqual(app.calls[0].grants, []);
  assert.deepEqual(app.calls[1].grants, [grant.expires_at]);
  await app.close();
});

test('main reconnect immediately renews audio once without leaving stale scheduled renewals', async () => {
  let renewals = 0;
  const app = await setup({ mode: 'conference', overrides: {
    audio: async () => {
      renewals++;
      return { audio_mode: 'native', expires_at: `2099-01-01T00:00:0${renewals}Z` };
    },
  } });
  app.calls[0].reconnect();
  await flush();
  assert.equal(renewals, 2);
  assert.equal(app.timers.size, 1);
  assert.deepEqual(app.calls[0].grants, ['2099-01-01T00:00:01Z', '2099-01-01T00:00:02Z']);
  await app.close();
});

test('native reconnect renews the current participant SID with no private audio connection', async () => {
  const requests = [];
  const expires = new Date(Date.now() + 15_000).toISOString();
  const app = await setup({ mode: 'conference', overrides: {
    audio: async (_meeting, node, sid) => {
      requests.push([node, sid]);
      return { audio_mode: 'native', expires_at: expires };
    },
  } });
  assert.deepEqual(requests, [[edge.node_id, 'PA_0']]);
  assert.deepEqual(app.calls[0].grants, [expires]);
  app.calls[0].participantSID = 'PA_reconnected';
  app.calls[0].reconnect();
  await flush();
  assert.deepEqual(requests, [[edge.node_id, 'PA_0'], [edge.node_id, 'PA_reconnected']]);
  assert.deepEqual(app.calls[0].grants, [expires, expires]);
  assert.equal(app.timers.size, 1);
  await app.close();
  assert.equal(app.timers.size, 0);
});

test('native role handoff renews on the new node and session and ignores an old grant', async () => {
  let finishEdge;
  let oldSignal;
  const requests = [];
  const expires = new Date(Date.now() + 15_000).toISOString();
  const app = await setup({ state: ownState(true), overrides: {
    audio: async (_meeting, node, sid, signal) => {
      requests.push([node, sid]);
      if (node === edge.node_id) {
        oldSignal = signal;
        return new Promise(resolve => { finishEdge = resolve; });
      }
      return { audio_mode: 'native', expires_at: expires };
    },
  } });
  app.get('#promote').onclick();
  await flush();
  assert.equal(oldSignal.aborted, true);
  assert.deepEqual(requests, [[edge.node_id, 'PA_0'], [origin.node_id, 'PA_1']]);
  finishEdge({ audio_mode: 'native', expires_at: expires });
  await flush();
  assert.deepEqual(app.calls.map(call => call.grants), [[], [expires]]);
  await app.close();
});

test('native mode never falls back to private rooms on an unexpected legacy response', async () => {
  const app = await setup({ mode: 'conference', overrides: {
    audio: async () => ({ token: 'legacy-audio' }),
  } });
  assert.deepEqual(app.calls[0].grants, []);
  assert.equal(app.calls.length, 1);
  assert.match(app.get('#participation-status').textContent, /Не удалось восстановить персональный звук/);
  await app.close();
});

test('native late response for a replaced SID cannot authorize the new session', async () => {
  let finish;
  const app = await setup({ mode: 'conference', overrides: {
    audio: () => new Promise(resolve => { finish = resolve; }),
  } });
  app.calls[0].participantSID = 'PA_new';
  finish({ audio_mode: 'native', expires_at: new Date(Date.now() + 15_000).toISOString() });
  await flush();
  assert.deepEqual(app.calls[0].grants, []);
  await app.close();
});
