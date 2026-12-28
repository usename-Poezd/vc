import assert from 'node:assert/strict';
import { test } from 'node:test';
import { browser, flush, load } from './helpers.mjs';

const { RoomControl, requestTopic, stateTopic } = await load('room-control', { './identity': await load('identity') });
const permissions = () => ({ microphone: false, camera: false, screen: true });
const person = (user_id = 'student', participant_sid = 'PA_student') => ({ user_id, participant_sid, permissions: permissions() });
const participation = (host = false) => ({ is_host: host, self: { user_id: 'me', hand_raised: false }, raised_hands: [], count: 3,
  roster: ['me', 'student', 'teacher'], ...(host ? { participants: [person(), person('teacher', 'PA_teacher')] } : {}) });
const encode = value => new TextEncoder().encode(JSON.stringify(value));
async function setup({ synced = true, host = false, publish } = {}) {
  const dom = browser(), sent = [], changes = [], errors = [];
  const control = new RoomControl(async payload => {
    sent.push(JSON.parse(new TextDecoder().decode(payload)));
    await publish?.();
  }, () => changes.push(control.participation), error => errors.push(error.code));
  const snapshot = (p = participation(host), more) => ({ event: 'snapshot', participation: p, ...(more ? { more: true } : {}) });
  control.sync(); await flush();
  if (synced) control.receive(encode(snapshot()));
  return { ...dom, control, sent, errors, changes, snapshot };
}

test('v2 requests resolve at publish completion with no ACK, timer, replay or optimistic state', async () => {
  const app = await setup();
  assert.equal(requestTopic, 'vks.control.request.v2'); assert.equal(stateTopic, 'vks.control.state.v2');
  await app.control.request({ action: 'set_hand', raised: true });
  await app.control.request({ action: 'set_hand', raised: true });
  assert.deepEqual(app.sent, [{ action: 'sync' }, { action: 'set_hand', raised: true }, { action: 'set_hand', raised: true }]);
  assert.equal(app.control.participation.self.hand_raised, false);
  assert.equal(app.timers.size, 0);
  app.control.receive(encode({ event: 'hand_changed', user_id: 'me', raised: true }));
  assert.equal(app.control.participation.self.hand_raised, true);
  assert.deepEqual(app.control.participation.raised_hands, [{ user_id: 'me' }]);
  app.control.receive(encode({ event: 'hand_changed', user_id: 'me', raised: false }));
  assert.deepEqual(app.control.participation.raised_hands, []);
  app.control.close();
});

test('addressed errors do not acknowledge, retry or change the current authoritative state', async () => {
  const app = await setup({ host: true });
  await app.control.request({ action: 'set_permission', user_id: 'student', participant_sid: 'PA_student', source: 'camera', allowed: true });
  const old = app.control.participation;
  for (const error of ['forbidden', 'stale_session', 'invalid_request', 'authority_unavailable']) app.control.receive(encode({ event: 'error', error }));
  assert.deepEqual(app.errors, ['forbidden', 'stale_session', 'invalid_request', 'authority_unavailable']);
  assert.equal(app.control.participation, old); assert.equal(app.control.ready, true);
  assert.equal(app.sent.length, 2); assert.equal(app.timers.size, 0);
  app.control.close();
});

test('joined, hand, permissions and leave construct immutable sorted host state with names and exact SID', async () => {
  const app = await setup({ host: true });
  const old = app.control.participation;
  app.control.receive(encode({ event: 'participant_joined', user_id: 'AAA', hand_raised: true, display_name: 'Анна', participant: person('AAA', 'PA_AAA') }));
  assert.deepEqual(old.roster, ['me', 'student', 'teacher']);
  assert.deepEqual(app.control.participation.roster, ['AAA', 'me', 'student', 'teacher']);
  const changed = person('AAA', 'PA_AAA'); changed.permissions.camera = true;
  app.control.receive(encode({ event: 'permissions_changed', participant: changed }));
  assert.equal(app.control.participation.participants[0].permissions.camera, true);
  assert.equal(app.control.participation.display_names.AAA, 'Анна');
  app.control.receive(encode({ event: 'participant_left', user_id: 'AAA' }));
  assert.equal(app.control.participation.count, 3);
  assert.deepEqual(app.control.participation.raised_hands, []);
  assert.equal(app.control.participation.display_names.AAA, undefined);
  assert.equal(app.control.participation.participants.some(p => p.user_id === 'AAA'), false);
  app.control.close();
});

test('guest joined state contains no foreign permissions or SID', async () => {
  const app = await setup();
  app.control.receive(encode({ event: 'participant_joined', user_id: 'new', hand_raised: false, display_name: 'Анна' }));
  assert.equal(app.control.participation.count, 4);
  assert.equal(app.control.participation.participants, undefined);
  app.control.receive(encode({ event: 'participant_joined', user_id: 'private', hand_raised: false, participant: person('private') }));
  assert.equal(app.control.ready, false);
  assert.equal(app.control.participation.count, 4);
  app.control.close();
});

test('replacement SID must follow leave then joined and stale permission events cannot alter new rights', async () => {
  const app = await setup({ host: true });
  app.control.receive(encode({ event: 'participant_left', user_id: 'student' }));
  app.control.receive(encode({ event: 'participant_joined', user_id: 'student', hand_raised: false, participant: person('student', 'PA_new') }));
  app.control.receive(encode({ event: 'permissions_changed', participant: person() }));
  assert.equal(app.control.ready, false);
  assert.equal(app.control.participation.participants.find(p => p.user_id === 'student').participant_sid, 'PA_new');
  app.control.close();
});

function chunk(start, count, host = false) {
  const roster = Array.from({ length: count }, (_, n) => `user_${String(start + n).padStart(3, '0')}`);
  return { is_host: host, self: { user_id: 'user_000', hand_raised: false }, roster, count, raised_hands: [],
    ...(host ? { participants: roster.filter(id => id !== 'user_000').map(id => person(id, `PA_${id.replaceAll('_', '')}`)) } : {}) };
}
test('multipart snapshots commit atomically without truncating 512 participants or exposing partial state', async () => {
  for (const host of [false, true]) {
    const app = await setup({ host });
    app.control.sync(); await flush();
    const old = app.control.participation;
    for (let i = 0; i < 512; i += 32) {
      app.control.receive(encode(app.snapshot(chunk(i, 32, host), i < 480)));
      if (i < 480) { assert.equal(app.control.participation, old); assert.equal(app.control.ready, false); }
    }
    assert.equal(app.control.ready, true); assert.equal(app.control.participation.count, 512);
    assert.equal(app.control.participation.roster.at(-1), 'user_511');
    if (host) assert.equal(app.control.participation.participants.length, 511);
    app.control.close();
  }
});

test('interruption discards partial snapshot and old traffic; complete fresh sync alone restores readiness', async () => {
  const app = await setup();
  app.control.sync(); await flush();
  app.control.receive(encode(app.snapshot(chunk(0, 32), true)));
  app.control.interrupted();
  app.control.receive(encode(app.snapshot(chunk(32, 2))));
  app.control.receive(encode({ event: 'hand_changed', user_id: 'me', raised: true }));
  assert.equal(app.control.participation.count, 3); assert.equal(app.control.ready, false);
  await assert.rejects(app.control.request({ action: 'set_hand', raised: true }), { code: 'authority_unavailable' });
  app.control.sync(); await flush();
  const p = participation(); p.self.hand_raised = true; p.raised_hands = [{ user_id: 'me' }];
  app.control.receive(encode(app.snapshot(p)));
  assert.equal(app.control.ready, true); assert.equal(app.control.participation.self.hand_raised, true);
  app.control.close();
});

test('replayed deltas before the first sync part are discarded, not applied or treated as recovery failure', async () => {
  const app = await setup();
  app.control.interrupted(); app.control.sync(); await flush();
  const old = app.control.participation;
  app.control.receive(encode({ event: 'hand_changed', user_id: 'me', raised: true }));
  app.control.receive(encode({ event: 'participant_left', user_id: 'student' }));
  assert.equal(app.control.participation, old); assert.equal(app.control.ready, false);
  assert.deepEqual(app.errors, []); assert.equal(app.sent.length, 2);
  app.control.receive(encode(app.snapshot()));
  assert.equal(app.control.ready, true); assert.equal(app.control.participation.self.hand_raised, false);
  app.control.close();
});

test('invalid authorized stream gets one fresh sync; a second failure during recovery is fatal', async () => {
  const app = await setup();
  app.control.receive(encode({ event: 'hand_changed', user_id: 'outsider', raised: true })); await flush();
  assert.equal(app.control.ready, false); assert.deepEqual(app.sent, [{ action: 'sync' }, { action: 'sync' }]);
  app.control.receive(encode({ event: 'unknown' }));
  assert.deepEqual(app.errors, ['invalid_stream']);
  app.control.receive(encode(app.snapshot()));
  assert.equal(app.control.ready, false); assert.equal(app.control.participation.self.hand_raised, false);
});

test('valid recovery snapshot permits later deltas without background reconciliation', async () => {
  const app = await setup();
  app.control.receive(encode({ event: 'unknown' })); await flush();
  app.control.receive(encode(app.snapshot()));
  app.control.receive(encode({ event: 'hand_changed', user_id: 'student', raised: true }));
  assert.equal(app.control.ready, true);
  assert.deepEqual(app.control.participation.raised_hands, [{ user_id: 'student' }]);
  assert.equal(app.sent.length, 2); assert.equal(app.timers.size, 0);
  app.control.close();
});

test('multipart gaps, duplicate users, role changes and inconsistent self never partially apply', async () => {
  const invalid = [
    { event: 'participant_left', user_id: 'student' },
    { event: 'error', error: 'forbidden' },
    { event: 'snapshot', participation: chunk(0, 1) },
    { event: 'snapshot', participation: { ...chunk(32, 1), is_host: true, participants: [person('user_032')] } },
    { event: 'snapshot', participation: { ...chunk(32, 1), self: { user_id: 'user_000', hand_raised: true } } },
  ];
  for (const event of invalid) {
    const app = await setup(); app.control.sync(); await flush();
    const old = app.control.participation;
    app.control.receive(encode(app.snapshot(chunk(0, 32), true)));
    app.control.receive(encode(event));
    assert.equal(app.control.participation, old); assert.equal(app.control.ready, false);
    app.control.close();
  }
});

test('strict malformed UTF-8, JSON, unknown fields, old protocol and inconsistent snapshots trigger recovery', async () => {
  const invalid = [
    { event: 'snapshot', version: 1, participation: participation() },
    { event: 'snapshot', participation: participation(), more: false },
    { event: 'snapshot', participation: { ...participation(), self: { user_id: 'bridge:edge', hand_raised: false } } },
    { event: 'snapshot', participation: { ...participation(), roster: ['me', 'me', 'teacher'] } },
    { event: 'snapshot', participation: { ...participation(), count: 4 } },
    { event: 'snapshot', participation: { ...participation(), raised_hands: [{ user_id: 'outsider' }] } },
    { event: 'snapshot', participation: { ...participation(), raised_hands: [{ user_id: 'me' }] } },
    { event: 'snapshot', participation: { ...participation(), participants: [] } },
    { event: 'snapshot', participation: { ...participation(true), participants: [person()] } },
    { event: 'snapshot', participation: { ...participation(true), participants: [{ ...person(), pending: false }, person('teacher', 'PA_teacher')] } },
    { event: 'error', error: 'timeout' }, { event: 'error', error: 'stale_revision' },
    { event: 'room_ended', error: 'meeting_ended' }, { event: 'hand_changed', user_id: 'me', raised: null },
    null, [], {},
  ].map(encode);
  invalid.push(new Uint8Array(65_537), new Uint8Array([0xff]), new Uint8Array(),
    new TextEncoder().encode(String.fromCharCode(0xfeff) + '{"event":"room_ended"}'),
    new TextEncoder().encode('{"event":"room_ended","event":"snapshot"}'),
    new TextEncoder().encode('{"event":"room_ended","\\u0065vent":"room_ended"}'));
  for (const payload of invalid) {
    const app = await setup(); const old = app.control.participation;
    app.control.receive(payload); await flush();
    assert.equal(app.control.participation, old); assert.equal(app.control.ready, false);
    assert.equal(app.sent.length, 2); app.control.close();
  }
});

test('names validate roster membership, Unicode and normalization while accepting identical names', async () => {
  for (const display_names of [null, [], { outsider: 'Анна' }, { student: '' }, { student: 'А'.repeat(65) },
    { student: ' Анна' }, { student: 'Анна ' }, { student: 'Анна\u202e' }, { student: 'Анна\n' }, { student: '\ud800' }]) {
    const app = await setup({ synced: false });
    app.control.receive(encode(app.snapshot({ ...participation(), display_names })));
    assert.equal(app.control.ready, false); app.control.close();
  }
  const app = await setup({ synced: false });
  const display_names = { student: 'Анна', teacher: 'Анна', me: '\ufeff' + '😃'.repeat(62) + '\ufeff' };
  app.control.receive(encode(app.snapshot({ ...participation(), display_names })));
  assert.equal(app.control.ready, true); assert.deepEqual(app.control.participation.display_names, display_names);
  app.control.close();
});

test('snapshot byte ceiling accepts 65535 and 65536 but rejects 65537 without state loss', async () => {
  for (const size of [65_535, 65_536, 65_537]) {
    const app = await setup({ synced: false });
    const text = JSON.stringify(app.snapshot());
    app.control.receive(new TextEncoder().encode(text.padEnd(size, ' ')));
    assert.equal(app.control.ready, size <= 65_536);
    assert.equal(app.control.participation?.count, size <= 65_536 ? 3 : undefined);
    app.control.close();
  }
});

test('outgoing commands reject unknown fields, wrong types and legacy IDs without publishing', async () => {
  const app = await setup();
  for (const command of [
    { action: 'set_hand', raised: null }, { action: 'set_hand', raised: true, request_id: 'old' },
    { action: 'sync', version: 1 }, { action: 'set_permission', user_id: 'student', participant_sid: 'bad',
      source: 'camera', allowed: true },
    { action: 'set_permission', user_id: 'student', participant_sid: 'PA_student', source: 'screen_audio', allowed: true },
    { action: 'set_permission', user_id: 'student', participant_sid: 'PA_has_underscore', source: 'camera', allowed: true },
    { action: 'set_permission', user_id: 'student', participant_sid: 'PA_has-hyphen', source: 'camera', allowed: true },
    { action: 'set_permission', user_id: 'student', participant_sid: 'PA_' + 'a'.repeat(126), source: 'camera', allowed: true },
  ]) await assert.rejects(app.control.request(command), { code: 'invalid_request' });
  assert.deepEqual(app.sent, [{ action: 'sync' }]);
  app.control.close();
});

test('abort, close and reconnect before publication prevent stale sends without ACK timers', async () => {
  for (const reason of ['abort', 'close', 'interrupted']) {
    const app = await setup(), lifetime = new AbortController();
    const request = app.control.request({ action: 'set_hand', raised: true }, lifetime.signal);
    if (reason === 'abort') lifetime.abort(); else app.control[reason]();
    await assert.rejects(request, { code: 'cancelled' });
    assert.equal(app.sent.length, 1); assert.equal(app.timers.size, 0); app.control.close();
  }
});

test('late publish failures from interrupted sessions cannot alter a new sync', async () => {
  let reject;
  const app = await setup();
  app.control.publish = () => new Promise((_resolve, fail) => { reject = fail; });
  const request = app.control.request({ action: 'set_hand', raised: true }); await flush();
  app.control.interrupted(); app.control.publish = async () => {};
  app.control.sync(); await flush(); app.control.receive(encode(app.snapshot()));
  reject(new Error('old transport'));
  await assert.rejects(request, { code: 'cancelled' });
  assert.equal(app.control.ready, true); assert.deepEqual(app.errors, []); app.control.close();
});

test('send failures report authority unavailable without replay or automatic retries', async () => {
  const app = await setup(); app.control.publish = async () => { throw new Error('send'); };
  await assert.rejects(app.control.request({ action: 'set_hand', raised: true }), { code: 'authority_unavailable' });
  assert.equal(app.control.ready, false); assert.equal(app.timers.size, 0); app.control.close();
  const initial = await setup({ synced: false, publish: async () => { throw new Error('send'); } });
  assert.deepEqual(initial.errors, ['authority_unavailable']); assert.equal(initial.timers.size, 0); initial.control.close();
});

test('room ended is irreversible during initial sync, multipart sync and live operation', async () => {
  for (const phase of ['initial', 'multipart', 'ready']) {
    const app = await setup({ synced: phase !== 'initial' });
    if (phase === 'multipart') { app.control.sync(); await flush(); app.control.receive(encode(app.snapshot(chunk(0, 32), true))); }
    app.control.receive(encode({ event: 'room_ended' }));
    assert.equal(app.control.ready, false); assert.deepEqual(app.errors, ['meeting_ended']);
    const count = app.sent.length;
    app.control.interrupted(); app.control.sync(); app.control.receive(encode(app.snapshot()));
    await assert.rejects(app.control.request({ action: 'set_hand', raised: true }), { code: 'meeting_ended' });
    assert.equal(app.sent.length, count); assert.equal(app.control.ready, false); app.control.close();
  }
});
