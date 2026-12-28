import assert from 'node:assert/strict';
import { test } from 'node:test';
import { browser, flush, load } from './helpers.mjs';

const { RoomControl } = await load('room-control', { './identity': await load('identity') });
const participation = () => ({ is_host: false, self: { user_id: 'me', hand_raised: false }, raised_hands: [], count: 3, roster: ['me', 'student', 'teacher'] });
const encode = value => new TextEncoder().encode(JSON.stringify(value));
async function setup({ synced = true } = {}) {
  const dom = browser();
  const sent = [], changes = [], errors = [];
  const control = new RoomControl(async payload => sent.push(JSON.parse(new TextDecoder().decode(payload))),
    () => changes.push(control.participation), error => errors.push(error.code));
  const snapshot = (extra = {}) => ({ version: 1, epoch: 'origin-1', revision: 1, participation: participation(), ...extra });
  control.sync(); await flush();
  if (synced) { control.receive(encode(snapshot({ request_id: sent[0].request_id }))); await flush(); }
  return { ...dom, control, sent, errors, changes, snapshot };
}

test('correlation resolves only its command and older revisions cannot overwrite pushed state', async () => {
  const app = await setup();
  const command = app.control.request({ action: 'set_hand', raised: true });
  await flush();
  const state = participation(); state.self.hand_raised = true;
  app.control.receive(encode(app.snapshot({ revision: 3, participation: state })));
  app.control.receive(encode(app.snapshot({ revision: 2, request_id: app.sent.at(-1).request_id })));
  await command;
  assert.equal(app.control.participation.self.hand_raised, true);
  assert.equal(app.timers.size, 0);
  app.control.close();
});

test('older correlated failures retain their actual error without replacing newer state', async () => {
  const app = await setup();
  const command = app.control.request({ action: 'set_hand', raised: true });
  const denied = assert.rejects(command, error => error.code === 'forbidden');
  await flush();
  const current = participation(); current.roster = Array.from({ length: 9 }, (_, i) => `user_${i}`); current.count = 9;
  app.control.receive(encode(app.snapshot({ revision: 5, participation: current })));
  app.control.receive(encode(app.snapshot({ revision: 2, request_id: app.sent.at(-1).request_id, error: 'forbidden' })));
  await denied;
  assert.equal(app.control.participation.count, 9);
  assert.equal(app.control.ready, true);
  assert.equal(app.timers.size, 0);
  app.control.close();
});

test('error acknowledgements carry current host pending state without pretending the command succeeded', async () => {
  const app = await setup();
  const command = app.control.request({ action: 'set_permission', user_id: 'student', participant_sid: 'PA_old', source: 'camera', allowed: true });
  const denied = assert.rejects(command, error => error.code === 'stale_session');
  await flush();
  const state = { ...participation(), is_host: true, participants: [{ user_id: 'student', participant_sid: 'PA_new',
    permissions: { microphone: false, camera: false, screen: true }, pending: true }] };
  app.control.receive(encode(app.snapshot({ revision: 2, request_id: app.sent.at(-1).request_id, error: 'stale_session', participation: state })));
  await denied;
  assert.equal(app.control.participation.participants[0].participant_sid, 'PA_new');
  assert.equal(app.control.participation.participants[0].pending, true);
  assert.equal(app.control.participation.participants[0].permissions.camera, false);
  app.control.close();
});

test('strict malformed and bounded snapshots cannot replace current state or acknowledge a command', async () => {
  const app = await setup();
  const current = app.control.participation;
  const invalid = [
    { version: 2 }, { revision: -1 }, { revision: 1.5 }, { epoch: '' }, { epoch: 'x'.repeat(257) },
    { request_id: 1 }, { error: 'unexpected' }, { extra: true },
    { participation: { ...participation(), count: '9' } },
    { participation: { ...participation(), roster: undefined } },
    { participation: { ...participation(), roster: ['me', 'me', 'teacher'] } },
    { participation: { ...participation(), roster: ['me', 'bridge:edge', 'teacher'] } },
    { participation: { ...participation(), roster: ['me', 1, 'teacher'] } },
    { participation: { ...participation(), roster: ['me', 'student'] } },
    { participation: { ...participation(), count: 513, roster: Array.from({ length: 513 }, (_, i) => `user_${i}`) } },
    { participation: { ...participation(), self: { user_id: 'me', hand_raised: 1 } } },
    { participation: { ...participation(), raised_hands: [{ user_id: 'me' }, { user_id: 'me' }] } },
    { participation: { ...participation(), raised_hands: Array.from({ length: 513 }, (_, i) => ({ user_id: `${i}` })) } },
    { participation: { ...participation(), participants: [] } },
    { participation: { ...participation(), is_host: true, participants: [{ user_id: 'student', participant_sid: 'PA_s', pending: false,
      permissions: { microphone: false, camera: 'true', screen: false } }] } },
  ];
  for (const extra of invalid) app.control.receive(encode(app.snapshot({ revision: 2, ...extra })));
  app.control.receive(new Uint8Array(65_537));
  app.control.receive(new Uint8Array([0xff]));
  app.control.receive(encode(null));
  assert.equal(app.control.participation, current);
  app.control.close();
});

test('display names are normalized own roster fields and never acknowledge malformed correlated state', async () => {
  const app = await setup();
  const request = app.control.request({ action: 'set_hand', raised: true });
  let settled = false;
  void request.then(() => { settled = true; });
  await flush();
  const request_id = app.sent.at(-1).request_id;
  for (const display_names of [
    null, [], 'Анна', { outsider: 'Анна' }, { 'bridge:edge': 'Анна' }, { student: '' },
    { student: 'А'.repeat(65) }, { student: ' Анна' }, { student: 'Анна ' },
    { student: '\u0085Анна' }, { student: 'Анна\u0085' }, { student: 'Анна\u202e' },
    { student: 'Анна\n' }, { student: 1 },
  ]) {
    app.control.receive(encode(app.snapshot({ revision: 2, request_id, participation: { ...participation(), display_names } })));
    await flush();
    assert.equal(settled, false);
    assert.equal(app.control.participation.display_names, undefined);
  }
  const display_names = { student: 'Анна', teacher: 'Анна', me: '\ufeff' + '😃'.repeat(62) + '\ufeff' };
  app.control.receive(encode(app.snapshot({ revision: 2, request_id, participation: { ...participation(), display_names } })));
  await request;
  assert.deepEqual(app.control.participation.display_names, display_names);
  app.control.close();
});

test('invalid correlated roster cannot acknowledge a pending command', async () => {
  const app = await setup();
  const request = app.control.request({ action: 'set_hand', raised: true });
  let settled = false;
  void request.then(() => { settled = true; });
  await flush();
  const request_id = app.sent.at(-1).request_id;
  app.control.receive(encode(app.snapshot({ revision: 2, request_id,
    participation: { ...participation(), roster: ['me'] } })));
  await flush();
  assert.equal(settled, false);
  assert.deepEqual(app.control.participation.roster, ['me', 'student', 'teacher']);
  app.control.receive(encode(app.snapshot({ revision: 2, request_id })));
  await request;
  app.control.close();
});

test('request timeout, abort and disconnect reject promises and discard late correlated responses', async () => {
  for (const outcome of ['timeout', 'abort', 'close']) {
    const app = await setup();
    const lifetime = new AbortController();
    const request = app.control.request({ action: 'set_hand', raised: true }, lifetime.signal);
    const rejected = assert.rejects(request, error => error.code === (outcome === 'timeout' ? 'timeout' : 'cancelled'));
    await flush();
    const id = app.sent.at(-1).request_id;
    if (outcome === 'timeout') await app.tick(10_000);
    if (outcome === 'abort') lifetime.abort();
    if (outcome === 'close') app.control.close();
    await rejected;
    const state = participation(); state.self.hand_raised = true;
    app.control.receive(encode(app.snapshot({ revision: 5, request_id: id, participation: state })));
    assert.notEqual(app.control.participation?.self.hand_raised, true);
    app.control.close();
    assert.equal(app.timers.size, 0);
  }
});

test('new authority epoch requires a correlated full sync and accepts a reset revision', async () => {
  const app = await setup();
  app.control.receive(encode(app.snapshot({ epoch: 'origin-2', revision: 0 })));
  assert.equal(app.control.ready, false);
  assert.equal(app.control.participation.count, 3);
  await flush();
  assert.equal(app.sent.at(-1).action, 'sync');
  const state = participation(); state.count = 1; state.roster = ['me'];
  app.control.receive(encode(app.snapshot({ epoch: 'origin-2', revision: 0, request_id: app.sent.at(-1).request_id, participation: state })));
  await flush();
  assert.equal(app.control.ready, true);
  assert.equal(app.control.participation.count, 1);
  app.control.close();
});

test('reconnect cancels old requests and preserves same-session state until sync completes', async () => {
  const app = await setup();
  const request = app.control.request({ action: 'set_hand', raised: true });
  const cancelled = assert.rejects(request, error => error.code === 'cancelled');
  await flush();
  const old = app.sent.at(-1).request_id;
  app.control.interrupted(); await cancelled;
  assert.equal(app.control.ready, false);
  await assert.rejects(app.control.request({ action: 'set_hand', raised: false }), error => error.code === 'authority_unavailable');
  app.control.sync(); await flush();
  const state = participation(); state.self.hand_raised = true;
  app.control.receive(encode(app.snapshot({ revision: 2, request_id: old, participation: state })));
  assert.equal(app.control.participation.self.hand_raised, false);
  app.control.receive(encode(app.snapshot({ revision: 3, request_id: app.sent.at(-1).request_id, participation: state })));
  await flush();
  assert.equal(app.control.ready, true);
  assert.equal(app.control.participation.self.hand_raised, true);
  app.control.close();
  assert.equal(app.timers.size, 0);
});

test('unsolicited old-epoch snapshots cannot restore readiness before a correlated resync', async () => {
  for (const reason of ['reconnect', 'epoch_change']) {
    const app = await setup();
    if (reason === 'reconnect') app.control.interrupted();
    else app.control.receive(encode(app.snapshot({ epoch: 'origin-2', revision: 0 })));
    const replay = participation(); replay.self.hand_raised = true;
    app.control.receive(encode(app.snapshot({ revision: 99, participation: replay })));
    assert.equal(app.control.ready, false);
    assert.equal(app.control.participation.self.hand_raised, false);
    await assert.rejects(app.control.request({ action: 'set_hand', raised: true }), error => error.code === 'authority_unavailable');
    app.control.sync(); await flush();
    app.control.receive(encode(app.snapshot({ revision: 100, participation: replay })));
    assert.equal(app.control.ready, false);
    const epoch = reason === 'reconnect' ? 'origin-1' : 'origin-2';
    app.control.receive(encode(app.snapshot({ epoch, revision: 2, request_id: app.sent.at(-1).request_id })));
    await flush();
    assert.equal(app.control.ready, true);
    assert.equal(app.control.participation.self.hand_raised, false);
    app.control.close();
    assert.equal(app.timers.size, 0);
  }
});

test('meeting ended latches terminal state during initial sync, commands and retry backoff', async () => {
  for (const phase of ['initial_sync', 'command', 'backoff']) {
    const app = await setup({ synced: phase !== 'initial_sync' });
    let command, rejected;
    if (phase === 'command') {
      command = app.control.request({ action: 'set_hand', raised: true });
      rejected = assert.rejects(command, error => error.code === 'meeting_ended');
      await flush();
    }
    if (phase === 'backoff') {
      app.control.sync(); await flush();
      await app.tick(10_000);
      assert.equal(app.timers.size, 1);
    }
    const request_id = phase === 'backoff' ? undefined : app.sent.at(-1).request_id;
    app.control.receive(encode(app.snapshot({ request_id, error: 'meeting_ended' })));
    if (rejected) await rejected;
    await flush();
    assert.equal(app.control.ready, false);
    assert.equal(app.timers.size, 0);
    const count = app.sent.length;
    app.control.receive(encode(app.snapshot({ revision: 99 })));
    app.control.interrupted();
    app.control.sync(); await flush();
    assert.equal(app.control.ready, false);
    assert.equal(app.sent.length, count);
    await assert.rejects(app.control.request({ action: 'sync' }), error => error.code === 'meeting_ended');
    await assert.rejects(app.control.request({ action: 'set_hand', raised: false }), error => error.code === 'meeting_ended');
    assert.equal(app.timers.size, 0);
    app.control.close();
  }
});

test('cancellation before publication never sends a stale control', async () => {
  const app = await setup();
  const lifetime = new AbortController();
  const count = app.sent.length;
  const request = app.control.request({ action: 'set_hand', raised: true }, lifetime.signal);
  const cancelled = assert.rejects(request, error => error.code === 'cancelled');
  lifetime.abort();
  await cancelled; await flush();
  assert.equal(app.sent.length, count);
  assert.equal(app.timers.size, 0);
  app.control.close();
});

test('lost initial sync retries, while closing cancels retries and pending timers', async () => {
  const app = await setup({ synced: false });
  await app.tick(10_000);
  assert.deepEqual(app.errors, ['timeout']);
  await app.tick(2_000);
  assert.equal(app.sent.length, 2);
  app.control.close(); await flush();
  assert.equal(app.timers.size, 0);
  assert.deepEqual(app.errors, ['timeout']);
});
