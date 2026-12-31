import assert from 'node:assert/strict';
import { test } from 'node:test';
import { browser, flush, load } from './helpers.mjs';

const meeting = { meeting_id: 'meeting', title: 'Встреча', states: { meeting_state: 'live' } };
const edge = { node_id: 'edge-1', ws_url: 'wss://edge', token: 'session', audio_mode: 'native' };
const ownState = () => ({ is_host: false, count: 2, roster: ['student', 'teacher'],
  self: { user_id: 'student', hand_raised: false }, raised_hands: [] });
const hostState = () => ({ is_host: true, count: 2, roster: ['student', 'teacher'], self: { user_id: 'teacher', hand_raised: true },
  raised_hands: [{ user_id: 'teacher' }, { user_id: 'student' }], participants: [
    { user_id: 'student', participant_sid: 'PA_student', permissions: { microphone: false, camera: true, screen: false } },
  ] });

async function setup({ state = ownState(), command, connectError } = {}) {
  const dom = browser();
  const calls = [], events = [], messages = [], exits = [];
  class Call {
    blockedAudio = false;
    reconnecting = false;
    disconnects = 0;
    toggles = 0;
    control = { ready: true, participation: state };
    permissions = { microphone: false, camera: false, screen: false };
    constructor(root, change, _disconnect, _error, permitted, controlError) {
      Object.assign(this, { root, change, permitted, controlError }); calls.push(this);
    }
    get count() { return this.control.participation.count; }
    enabled() { return false; }
    allowed(source) { return this.permissions[source]; }
    async connect(url, token) {
      events.push(['connect', url, token]);
      if (connectError) throw connectError;
    }
    async disconnect() { this.disconnects++; events.push(['disconnect']); }
    async toggle() { this.toggles++; }
    async startAudio() {}
    async command(request, signal) {
      events.push(request);
      if (command) return command(request, signal, this);
      const next = structuredClone(this.control.participation);
      if (request.action === 'set_hand') next.self.hand_raised = request.raised;
      if (request.action === 'set_permission') next.participants.find(p => p.user_id === request.user_id).permissions[request.source] = request.allowed;
      this.snapshot(next);
    }
    snapshot(next) { this.control.participation = next; this.change(); }
  }
  const { enterRoom } = await load('room', { './media': { Call }, './identity': await load('identity') });
  await enterRoom(meeting, edge, message => exits.push(message), message => messages.push(message));
  await flush();
  return { ...dom, calls, events, messages, exits, state,
    async close() { dom.get('#leave').onclick?.(); await flush(); } };
}

test('a rejected signaling session closes locally and asks for a fresh manual join without retrying its token', async () => {
  const app = await setup({ connectError: new Error('unauthorized') });
  assert.equal(app.get('#room').hidden, true);
  assert.equal(app.calls[0].disconnects, 1);
  assert.deepEqual(app.events, [['connect', edge.ws_url, edge.token], ['disconnect']]);
  assert.match(app.exits[0], /Повторите вход во встречу/);
  assert.equal(app.timers.size, 0);
});

for (const state of [ownState(), hostState()]) {
  test(`everyone can raise and withdraw their own hand (host=${state.is_host}) without device capture`, async () => {
    state.self.hand_raised = false;
    state.raised_hands = state.raised_hands.filter(hand => hand.user_id !== state.self.user_id);
    const app = await setup({ state });
    assert.equal(app.get('#hand').hidden, false);
    app.get('#hand').onclick(); await flush();
    assert.equal(app.get('#hand').textContent, 'Опустить руку');
    app.get('#hand').onclick(); await flush();
    assert.equal(app.get('#hand').textContent, 'Поднять руку');
    assert.deepEqual(app.events.slice(1), [{ action: 'set_hand', raised: true }, { action: 'set_hand', raised: false }]);
    assert.equal(app.calls[0].toggles, 0);
    assert.equal(app.calls[0].disconnects, 0);
    await app.close();
  });
}

test('hands are visible to everyone and only hosts receive per-source participant controls', async () => {
  const state = hostState();
  const app = await setup({ state });
  assert.equal(app.get('#requests').hidden, false);
  assert.deepEqual(app.get('#hands').children.map(e => e.textContent), ['teacher', 'student']);
  const row = app.get('#participant-list').children[0];
  assert.equal(row.children[1].textContent, 'Разрешить микрофон');
  assert.equal(row.children[2].textContent, 'Запретить камеру');
  row.children[1].onclick(); await flush();
  assert.deepEqual(app.events[1], { action: 'set_permission', user_id: 'student', participant_sid: 'PA_student', source: 'microphone', allowed: true });
  assert.equal(row.children[1].textContent, 'Запретить микрофон');
  assert.equal(row.children[2].textContent, 'Запретить камеру');
  assert.match(app.get('#status').textContent, /Участников: 2/);
  assert.equal(app.calls[0].toggles, 0);
  await app.close();
  const guest = await setup({ state: { ...ownState(), self: { user_id: 'student', hand_raised: true },
    raised_hands: state.raised_hands } });
  assert.equal(guest.get('#participants').hidden, true);
  assert.equal(guest.get('#participant-list').children.length, 0);
  assert.equal(guest.get('#hands').children.length, 2);
  await guest.close();
});

test('renamed hands and twin labels retain ID and current SID as command targets', async () => {
  const state = hostState();
  state.display_names = { student: 'Анна', teacher: 'Анна' };
  const app = await setup({ state });
  const handRows = [...app.get('#hands').children];
  const row = app.get('#participant-list').children[0];
  assert.deepEqual(handRows.map(element => element.textContent), ['Анна · гость eacher', 'Анна · гость tudent']);
  assert.equal(row.children[1].attributes.get('aria-label'), 'Анна · гость tudent: Разрешить микрофон');
  const renamed = structuredClone(state);
  renamed.display_names.student = 'Мария';
  renamed.participants[0].participant_sid = 'PA_rejoined';
  app.calls[0].snapshot(renamed);
  assert.deepEqual(app.get('#hands').children, handRows);
  assert.equal(handRows[1].textContent, 'Мария · гость tudent');
  assert.equal(app.get('#participant-list').children[0], row);
  assert.equal(row.children[0].textContent, 'Мария · гость tudent');
  row.children[1].onclick(); await flush();
  assert.deepEqual(app.events[1], { action: 'set_permission', user_id: 'student', participant_sid: 'PA_rejoined', source: 'microphone', allowed: true });
  await app.close();
});

test('account and anonymous twins have neutral names while commands retain IDs and current SIDs', async () => {
  const account = 'acct_ABCDEF', owner = 'anon_UVWXYZ', guest = 'guest_GHIJKL';
  const state = hostState();
  state.self.user_id = account;
  state.roster = [account, owner, guest].sort(); state.count = 3;
  state.display_names = { [account]: 'Анна', [owner]: 'Анна', [guest]: 'Анна' };
  state.raised_hands = [account, owner, guest].map(user_id => ({ user_id }));
  state.participants = [owner, guest].map(user_id => ({
    user_id, participant_sid: `PA_${user_id.replaceAll('_', '')}`, permissions: { microphone: false, camera: false, screen: false },
  }));
  const app = await setup({ state });
  assert.deepEqual(app.get('#hands').children.map(element => element.textContent),
    ['Анна · ABCDEF', 'Анна · UVWXYZ', 'Анна · гость GHIJKL']);
  const rows = [...app.get('#participant-list').children];
  assert.equal(rows[0].children[1].attributes.get('aria-label'), 'Анна · UVWXYZ: Разрешить микрофон');
  assert.equal(rows[1].children[1].attributes.get('aria-label'), 'Анна · гость GHIJKL: Разрешить микрофон');
  const rejoined = structuredClone(state);
  rejoined.display_names[owner] = 'Мария';
  rejoined.participants[0].participant_sid = 'PA_ownerrejoined';
  app.calls[0].snapshot(rejoined);
  assert.deepEqual(app.get('#participant-list').children, rows);
  assert.equal(rows[0].children[0].textContent, 'Мария · UVWXYZ');
  rows[0].children[1].onclick(); await flush();
  rows[1].children[1].onclick(); await flush();
  assert.deepEqual(app.events.slice(1), [
    { action: 'set_permission', user_id: owner, participant_sid: 'PA_ownerrejoined', source: 'microphone', allowed: true },
    { action: 'set_permission', user_id: guest, participant_sid: `PA_${guest.replaceAll('_', '')}`, source: 'microphone', allowed: true },
  ]);
  await app.close();

  for (const user_id of [account, owner]) {
    const viewer = await setup({ state: {
      ...ownState(), roster: state.roster, count: 3, self: { user_id, hand_raised: false }, display_names: state.display_names,
      raised_hands: state.raised_hands.filter(hand => hand.user_id !== user_id),
    } });
    assert.equal(viewer.get('#participants').hidden, true, 'identity prefix never grants host controls');
    assert.equal(viewer.get('#participant-list').children.length, 0);
    viewer.get('#hand').onclick(); await flush();
    assert.deepEqual(viewer.events[1], { action: 'set_hand', raised: true });
    await viewer.close();
  }
});

test('repeated clicks keep assigning visible rights without ACK gating or optimistic changes', async () => {
  const finishes = [];
  const app = await setup({ state: hostState(), command: () => new Promise(resolve => { finishes.push(resolve); }) });
  const row = app.get('#participant-list').children[0];
  row.children[1].onclick(); await flush();
  assert.ok(row.children.slice(1).every(button => !button.disabled));
  row.children[1].onclick(); await flush();
  assert.deepEqual(app.events.slice(1), [1, 2].map(() => ({ action: 'set_permission', user_id: 'student',
    participant_sid: 'PA_student', source: 'microphone', allowed: true })));
  assert.equal(row.children[1].textContent, 'Разрешить микрофон', 'no optimistic rights');
  finishes.forEach(finish => finish()); await flush();
  assert.equal(row.children[1].textContent, 'Разрешить микрофон', 'publish completion is not an authoritative decision');
  const state = hostState(); state.participants[0].permissions.microphone = true;
  app.calls[0].snapshot(state);
  assert.equal(row.children[1].textContent, 'Запретить микрофон');
  assert.equal(row.children[0].textContent, 'student');
  assert.equal(app.timers.size, 0);
  await app.close();
});

test('hand repeats assign the last visible value until a delta and asynchronous refusal is not retried', async () => {
  const app = await setup({ command: async () => {} });
  app.get('#hand').onclick(); app.get('#hand').onclick(); await flush();
  assert.deepEqual(app.events.slice(1), [{ action: 'set_hand', raised: true }, { action: 'set_hand', raised: true }]);
  assert.equal(app.get('#hand').textContent, 'Поднять руку');
  app.calls[0].controlError({ code: 'forbidden' });
  assert.match(app.get('#participation-status').textContent, /Действие запрещено/);
  assert.equal(app.events.length, 3);
  const next = ownState(); next.self.hand_raised = true; next.raised_hands = [{ user_id: 'student' }];
  app.calls[0].snapshot(next);
  assert.equal(app.get('#hand').textContent, 'Опустить руку');
  assert.equal(app.get('#participation-status').hidden, true);
  await app.close();
});

test('terminal disables controls but keeps the media connection until explicit leave', async () => {
  const app = await setup();
  app.calls[0].control.ready = false;
  app.calls[0].controlError({ code: 'meeting_ended' });
  assert.equal(app.get('#hand').disabled, true);
  assert.match(app.get('#participation-status').textContent, /Встреча завершена/);
  assert.equal(app.calls[0].disconnects, 0);
  assert.equal(app.get('#leave').disabled, false);
  await app.close();
});

test('stale session error displays current participant SID without retrying the command', async () => {
  let commands = 0;
  const app = await setup({ state: hostState(), command: async (_request, _signal, call) => {
    if (++commands === 1) {
      const next = hostState(); next.participants[0].participant_sid = 'PA_new'; call.snapshot(next);
      throw { code: 'stale_session' };
    }
  } });
  const row = app.get('#participant-list').children[0];
  row.children[1].onclick(); await flush();
  assert.equal(commands, 1);
  assert.match(app.get('#participation-status').textContent, /Сессия участника изменилась/);
  row.children[1].onclick(); await flush();
  assert.equal(app.events.at(-1).participant_sid, 'PA_new');
  assert.equal(app.calls[0].disconnects, 0);
  await app.close();
});

test('leaving aborts pending commands and removes every old control handler', async () => {
  let fail, signal;
  const app = await setup({ state: hostState(), command: (_request, requestSignal) => {
    signal = requestSignal; return new Promise((_resolve, reject) => { fail = reject; });
  } });
  const row = app.get('#participant-list').children[0];
  row.children[1].onclick(); await flush();
  await app.close();
  assert.equal(signal.aborted, true);
  fail({ code: 'authority_unavailable' }); await flush();
  assert.equal(app.get('#room').hidden, true);
  assert.equal(app.get('#hand').onclick, null);
  assert.ok(row.children.slice(1).every(button => button.onclick === null));
  assert.ok(app.get('#room').devices.every(button => button.onclick === null));
  assert.equal(app.messages.filter(Boolean).length, 0, 'late errors cannot affect a later room');
  assert.equal(app.calls[0].disconnects, 1);
  assert.equal(app.timers.size, 0);
});

test('reconnect disables commands until a same-session snapshot restores hands and rights', async () => {
  const app = await setup();
  app.get('#hand').onclick(); await flush();
  const call = app.calls[0];
  call.control.ready = false; call.reconnecting = true; call.change();
  assert.equal(app.get('#hand').disabled, true);
  assert.equal(app.get('#hand').textContent, 'Опустить руку');
  call.control.ready = true; call.reconnecting = false; call.snapshot(structuredClone(call.control.participation));
  assert.equal(app.get('#hand').disabled, false);
  assert.equal(app.get('#hand').textContent, 'Опустить руку');
  assert.equal(app.calls.length, 1);
  await app.close();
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
  call.permissions.screen = true; call.change();
  const button = app.get('#room').devices[2];
  const finishes = [];
  call.toggle = () => new Promise(resolve => { finishes.push(resolve); });
  button.onclick(); await flush();
  assert.equal(button.disabled, true);
  call.permissions.screen = false; call.change();
  call.permissions.screen = true; call.change();
  assert.equal(button.disabled, false);
  button.onclick(); await flush();
  finishes[0](); await flush();
  assert.equal(button.disabled, true, 'old chooser must not clear newer pending generation');
  finishes[1](); await flush();
  assert.equal(button.disabled, false);
  await app.close();
});
