import assert from 'node:assert/strict';
import { test } from 'node:test';
import { browser, flush, load } from './helpers.mjs';

const apiModule = await load('api');
const meeting = { meeting_id: 'meeting', title: 'Встреча', states: { meeting_state: 'live' } };
const edge = { node_id: 'edge-1', ws_url: 'wss://edge', token: 'session', audio_mode: 'native' };
const permission = () => ({ audio_mode: 'native', expires_at: new Date(Date.now() + 15_000).toISOString() });
const ownState = () => ({ is_host: false, self: { user_id: 'student', hand_raised: false }, raised_hands: [] });
const hostState = () => ({ is_host: true, self: { user_id: 'teacher', hand_raised: false },
  raised_hands: [{ user_id: 'teacher' }, { user_id: 'student' }], participants: [
    { user_id: 'student', participant_sid: 'PA_student', permissions: { microphone: false, camera: true, screen: false }, pending: false },
  ] });

async function setup({ state = ownState(), overrides = {} } = {}) {
  const dom = browser();
  const calls = [], events = [], messages = [], exits = [];
  let expired = 0;
  class Call {
    blockedAudio = false;
    reconnecting = false;
    count = 2;
    disconnects = 0;
    toggles = 0;
    grants = [];
    permissions = { microphone: false, camera: false, screen: false };
    participantSID = 'PA_main';
    constructor(root, change, _disconnect, _error, reconnect, permitted) {
      this.root = root; this.change = change; this.reconnect = reconnect; this.permitted = permitted; calls.push(this);
    }
    enabled() { return false; }
    allowed(source) { return this.permissions[source]; }
    async connect(url, token) { events.push(['connect', url, token]); }
    async disconnect() { this.disconnects++; events.push(['disconnect']); }
    async toggle() { this.toggles++; }
    async startAudio() {}
    authorizeAudio(expires) { this.grants.push(expires); }
  }
  const api = {
    audio: async () => permission(),
    participation: async () => structuredClone(state),
    hand: async (_meeting, raised) => { events.push(['hand', raised]); state.self.hand_raised = raised; },
    setPermission: async (_meeting, id, sid, source, allowed) => { events.push(['permission', id, sid, source, allowed]); },
    join: async () => { throw new Error('No second join'); },
    ...overrides,
  };
  const { enterRoom } = await load('room', { './api': apiModule, './media': { Call } });
  await enterRoom(meeting, edge, api, message => exits.push(message), message => messages.push(message), () => expired++);
  await flush();
  return { ...dom, calls, events, messages, exits, api, state, expired: () => expired,
    async close() { dom.get('#leave').onclick?.(); await flush(); } };
}

for (const state of [ownState(), hostState()]) {
  test(`everyone can raise and withdraw their own hand (host=${state.is_host}) without device capture`, async () => {
    const app = await setup({ state });
    assert.equal(app.get('#hand').hidden, false);
    app.get('#hand').onclick(); await flush();
    assert.equal(app.get('#hand').textContent, 'Опустить руку');
    app.get('#hand').onclick(); await flush();
    assert.equal(app.get('#hand').textContent, 'Поднять руку');
    assert.deepEqual(app.events.filter(e => e[0] === 'hand'), [['hand', true], ['hand', false]]);
    assert.equal(app.calls.length, 1);
    assert.equal(app.calls[0].disconnects, 0);
    assert.equal(app.calls[0].toggles, 0);
    await app.close();
  });
}

test('hands are visible to everyone and only the owner receives per-source participant controls', async () => {
  const state = hostState();
  const app = await setup({ state });
  assert.equal(app.get('#requests').hidden, false);
  assert.deepEqual(app.get('#hands').children.map(e => e.textContent), ['teacher', 'student']);
  const row = app.get('#participant-list').children[0];
  assert.equal(row.children[1].textContent, 'Разрешить микрофон');
  assert.equal(row.children[2].textContent, 'Запретить камеру');
  row.children[1].onclick(); await flush();
  assert.deepEqual(app.events.filter(e => e[0] === 'permission'), [['permission', 'student', 'PA_student', 'microphone', true]]);
  assert.equal(row.children[1].textContent, 'Запретить микрофон');
  assert.equal(row.children[2].textContent, 'Запретить камеру');
  assert.equal(app.calls.length, 1);
  assert.equal(app.calls[0].disconnects, 0);
  assert.equal(app.calls[0].toggles, 0);
  assert.equal(app.calls[0].participantSID, 'PA_main');
  await app.close();
  const guest = await setup({ state: { ...ownState(), raised_hands: state.raised_hands } });
  assert.equal(guest.get('#requests').hidden, false);
  assert.equal(guest.get('#participants').hidden, true);
  assert.equal(guest.get('#participant-list').children.length, 0);
  assert.equal(guest.get('#hands').children.length, 2);
  await guest.close();
});

test('pending result blocks duplicates until response and is reconciled by the next poll', async () => {
  let finish;
  const state = hostState();
  const app = await setup({ state, overrides: { setPermission: () => new Promise(resolve => { finish = resolve; }) } });
  const row = app.get('#participant-list').children[0];
  row.children[1].onclick(); await flush();
  assert.ok(row.children.slice(1).every(button => button.disabled));
  row.children[2].onclick(); await flush();
  finish({ pending: true }); await flush();
  assert.match(row.children[0].textContent, /Ожидаем подтверждения/);
  assert.equal(row.children[1].textContent, 'Запретить микрофон');
  state.participants[0].permissions.microphone = true;
  await app.tick(2000);
  assert.doesNotMatch(row.children[0].textContent, /Ожидаем/);
  assert.equal(row.children[1].disabled, false);
  await app.close();
});

test('409 refreshes the replaced participant SID without retrying a stale command', async () => {
  const state = hostState();
  let commands = 0;
  const app = await setup({ state, overrides: { setPermission: async () => {
    commands++;
    if (commands === 1) { state.participants[0].participant_sid = 'PA_new'; throw new apiModule.RequestError('Session changed', false, 409); }
  } } });
  const row = app.get('#participant-list').children[0];
  row.children[1].onclick(); await flush();
  assert.equal(commands, 1);
  let sid;
  app.api.setPermission = async (_meeting, _id, value) => { sid = value; };
  row.children[1].onclick(); await flush();
  assert.equal(sid, 'PA_new');
  assert.equal(app.calls[0].disconnects, 0);
  await app.close();
});

test('a poll started before a hand action cannot overwrite that action', async () => {
  const app = await setup();
  let finish;
  app.api.participation = () => new Promise(resolve => { finish = resolve; });
  await app.tick(2000);
  app.get('#hand').onclick(); await flush();
  finish(ownState()); await flush();
  assert.equal(app.get('#hand').textContent, 'Опустить руку');
  await app.close();
  assert.equal(app.timers.size, 0);
  assert.equal(app.get('#hand').onclick, null);
});

test('an old rejected poll cannot disable controls after a completed action', async () => {
  const app = await setup();
  let reject;
  app.api.participation = () => new Promise((_resolve, fail) => { reject = fail; });
  await app.tick(2000);
  app.get('#hand').onclick(); await flush();
  reject(new apiModule.RequestError('Stale state', false, 409)); await flush();
  assert.equal(app.get('#hand').textContent, 'Опустить руку');
  assert.equal(app.get('#hand').disabled, false);
  assert.equal([...app.timers.values()].some(timer => timer.delay === 2000), true);
  await app.close();
});

test('polling is sequential and late control responses after leave cannot mutate the room', async () => {
  let finishPoll, finishControl, signal;
  const app = await setup({ state: hostState() });
  app.api.participation = () => new Promise(resolve => { finishPoll = resolve; });
  await app.tick(2000);
  assert.equal([...app.timers.values()].some(timer => timer.delay === 2000), false);
  app.api.setPermission = (_meeting, _id, _sid, _source, _allowed, requestSignal) => {
    signal = requestSignal; return new Promise(resolve => { finishControl = resolve; });
  };
  const row = app.get('#participant-list').children[0];
  row.children[1].onclick(); await flush();
  await app.close();
  assert.equal(signal.aborted, true);
  finishControl({ pending: true }); finishPoll(hostState()); await flush();
  assert.equal(app.get('#room').hidden, true);
  assert.equal(app.timers.size, 0);
  assert.equal(app.calls.length, 1);
  assert.equal(app.calls[0].disconnects, 1);
});

test('SDK permissions unlock buttons and announce permission without auto-capture or reconnect', async () => {
  const app = await setup();
  assert.ok(app.get('#room').devices.every(button => !button.hidden && button.disabled));
  assert.ok(app.get('#room').devices.every(button => button.title === 'Запрещено организатором'));
  app.calls[0].permissions.microphone = true;
  app.calls[0].permitted('Можно включить микрофон'); app.calls[0].change();
  assert.equal(app.get('#room').devices[0].disabled, false);
  assert.equal(app.get('#room').devices[1].disabled, true);
  assert.equal(app.get('#media-status').textContent, 'Можно включить микрофон');
  app.calls[0].permissions.microphone = false; app.calls[0].change();
  assert.equal(app.get('#room').devices[0].disabled, true);
  assert.equal(app.calls[0].toggles, 0);
  assert.deepEqual(app.events, [['connect', edge.ws_url, edge.token]]);
  await app.close();
});

test('revoke releases an old chooser and its late completion cannot release a newer pending action', async () => {
  const app = await setup();
  const call = app.calls[0];
  call.permissions.screen = true;
  call.change();
  const button = app.get('#room').devices[2];
  const finishes = [];
  call.toggle = () => new Promise(resolve => { finishes.push(resolve); });
  button.onclick(); await flush();
  assert.equal(button.disabled, true);
  call.permissions.screen = false; call.change();
  call.permissions.screen = true; call.change();
  assert.equal(button.disabled, false, 'regrant is usable while old chooser remains open');
  button.onclick(); await flush();
  assert.equal(button.disabled, true);
  finishes[0](); await flush();
  assert.equal(button.disabled, true, 'old chooser must not clear newer pending generation');
  finishes[1](); await flush();
  assert.equal(button.disabled, false);
  assert.equal(app.calls.length, 1);
  assert.equal(call.disconnects, 0);
  await app.close();
});

test('expired API pass disables REST controls without disconnecting the media session', async () => {
  const app = await setup({ overrides: { participation: async () => { throw new apiModule.RequestError('Истёк', true, 401); } } });
  assert.equal(app.expired(), 1);
  assert.equal(app.calls[0].disconnects, 0);
  assert.equal(app.get('#hand').disabled, true);
  assert.equal(app.timers.size, 0);
  await app.close();
});

test('audio heartbeat uses the unchanged node/SID and aborts late responses on leave', async () => {
  const requests = [], first = permission();
  let finish, signal;
  const app = await setup({ overrides: { audio: async (_meeting, node, sid, requestSignal) => {
    requests.push([node, sid]); signal = requestSignal;
    if (requests.length === 1) return first;
    return new Promise(resolve => { finish = resolve; });
  } } });
  await app.tick(5000);
  assert.deepEqual(requests, [[edge.node_id, 'PA_main'], [edge.node_id, 'PA_main']]);
  await app.close(); assert.equal(signal.aborted, true);
  finish(permission()); await flush();
  assert.deepEqual(app.calls[0].grants, [first.expires_at]);
  assert.equal(app.timers.size, 0);
});

test('audio expiry survives an already running participation response', async () => {
  let finish;
  const app = await setup({ overrides: {
    participation: () => new Promise(resolve => { finish = resolve; }),
    audio: async () => { throw new apiModule.RequestError('Истёк', true, 401); },
  } });
  finish(ownState()); await flush();
  assert.equal(app.expired(), 1);
  assert.match(app.get('#participation-status').textContent, /Пропуск истёк/);
  assert.equal(app.timers.size, 0);
  assert.equal(app.calls[0].disconnects, 0);
  await app.close();
});

test('reconnect renews audio with current SID, rejecting a prior in-flight grant', async () => {
  const requests = [];
  let finish, oldSignal;
  const expires = permission().expires_at;
  const app = await setup({ overrides: { audio: (_meeting, node, sid, signal) => {
    requests.push([node, sid]);
    if (requests.length === 1) { oldSignal = signal; return new Promise(resolve => { finish = resolve; }); }
    return Promise.resolve({ audio_mode: 'native', expires_at: expires });
  } } });
  app.calls[0].participantSID = 'PA_reconnected'; app.calls[0].reconnect(); await flush();
  assert.equal(oldSignal.aborted, true);
  finish(permission()); await flush();
  assert.deepEqual(requests, [[edge.node_id, 'PA_main'], [edge.node_id, 'PA_reconnected']]);
  assert.deepEqual(app.calls[0].grants, [expires]);
  assert.equal([...app.timers.values()].filter(timer => timer.delay === 5000).length, 1);
  assert.equal([...app.timers.values()].filter(timer => timer.delay === 2000).length, 1);
  assert.equal(app.calls.length, 1);
  await app.close();
});

test('native audio rejects a legacy token and never creates another connection', async () => {
  const app = await setup({ overrides: { audio: async () => ({ token: 'legacy-audio' }) } });
  assert.deepEqual(app.calls[0].grants, []);
  assert.equal(app.calls.length, 1);
  assert.match(app.get('#participation-status').textContent, /Не удалось восстановить персональный звук/);
  await app.close();
});

test('late audio response for a replaced SID cannot authorize the new session', async () => {
  let finish;
  const app = await setup({ overrides: { audio: () => new Promise(resolve => { finish = resolve; }) } });
  app.calls[0].participantSID = 'PA_new'; finish(permission()); await flush();
  assert.deepEqual(app.calls[0].grants, []);
  await app.close();
});
