import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { test } from 'node:test';
import { RoomEvent, ParticipantEvent, LocalParticipant, LocalVideoTrack, ConnectionState, DataPacket_Kind, Track, LogLevel } from 'livekit-client';
import { browser, Element, flush, load } from './helpers.mjs';

const identity = await load('identity');
const stage = await load('stage', { './identity': identity });
const controlModule = await load('room-control', { './identity': identity });
async function setup({ failProcessor = false, deferProcessor = false, deferCapture = false, deferPublish = false, offered = [],
  allowed = ['microphone', 'camera', 'screen'], sdkVideo = false, respondControl = true } = {}) {
  const dom = browser();
  const packets = [];
  const server = { identity: 'vks:control', trackPublications: new Map() };
  const rooms = [];
  const captured = [], notifications = [], published = [], exits = [], controlErrors = [];
  let finishCapture, finishPublish;
  const capture = async () => {
    const raw = Object.assign(new EventTarget(), {
      readyState: 'live', enabled: true, kind: 'video', id: `capture-${captured.length}`,
      getConstraints: () => ({}), getSettings: () => ({}),
      stop() { if (this.readyState === 'live') this.owner.stopped++; this.readyState = 'ended'; },
    });
    const track = { mediaStreamTrack: raw, stopped: 0,
      stop() { this.mediaStreamTrack.stop(); },
      async setProcessor(processor) {
        if (failProcessor) throw new Error('Unsupported worklet');
        if (deferProcessor) await new Promise(resolve => { this.finish = resolve; });
        this.processor = processor;
      } };
    raw.owner = track;
    captured.push(track);
    if (deferCapture) await new Promise(resolve => { finishCapture = track.finishCapture = resolve; });
    return track;
  };
  const previousNavigator = globalThis.navigator;
  Object.defineProperty(globalThis, 'navigator', { configurable: true, value: {
    ...previousNavigator,
    mediaDevices: { getUserMedia: async () => {
      const track = await capture();
      return { getVideoTracks: () => [track.mediaStreamTrack] };
    } },
  } });
  const proto = source => Track.sourceToProto({ microphone: Track.Source.Microphone, camera: Track.Source.Camera, screen: Track.Source.ScreenShare }[source]);
  class Room extends EventEmitter {
    state = ConnectionState.Disconnected;
    remoteParticipants = new Map();
    disposed = 0;
    canPlaybackAudio = true;
    constructor(options) {
      super(); this.options = options; rooms.push(this);
      const publications = new Map();
      this.localParticipant = Object.assign(new EventEmitter(), {
        identity: 'me', sid: 'PA_main', isLocal: true, trackPublications: publications,
        permissions: { canPublish: true, canPublishSources: allowed.map(proto) },
        getTrackPublication: source => [...publications.values()].find(p => p.source === source),
        createTracks: async () => [await capture()],
        publishData: async (payload, options) => {
          const request = JSON.parse(new TextDecoder().decode(payload));
          packets.push({ request, options });
          if (respondControl && request.action === 'sync') this.emit(RoomEvent.DataReceived, new TextEncoder().encode(JSON.stringify({
            event: 'snapshot',
            participation: { is_host: false, self: { user_id: 'me', hand_raised: false }, raised_hands: [], count: 1, roster: ['me'] },
          })), undefined, DataPacket_Kind.RELIABLE, 'vks.control.state.v2', undefined, 'vks:control');
        },
        publishTrack: async (track, options) => {
          if (options.source === Track.Source.Microphone) assert.ok(track.processor, 'voice gate must be ready before encoding begins');
          track.source = options.source;
          published.push(track);
          if (deferPublish) await new Promise(resolve => { finishPublish = track.finishPublish = resolve; });
          publications.set(track, { track, ...options });
        },
        unpublishTrack: async track => publications.delete(track),
      });
    }
    async connect(_url, _token, options) {
      this.connection = options;
      for (const participant of offered) this.remoteParticipants.set(participant.identity, participant);
      this.remoteParticipants.set(server.identity, server);
      this.state = ConnectionState.Connected;
      this.emit(RoomEvent.Connected);
    }
    async dispose() { this.disposed++; this.state = ConnectionState.Disconnected; }
    async startAudio() { this.started = true; }
  }
  const { PersonalAudio } = await load('audio', {
    'livekit-client': { Room, RoomEvent, ConnectionState, DataPacket_Kind, Track }, './stage': stage,
  });
  class VoiceGate { async destroy() {} }
  const { Call } = await load('media', {
    'livekit-client': { Room, RoomEvent, ParticipantEvent, ConnectionState, DataPacket_Kind, Track, LogLevel, setLogLevel() {}, supportsVP9: () => true,
      LocalVideoTrack: sdkVideo ? LocalVideoTrack : class {
        constructor(raw, _constraints, userProvided) { raw.owner.isUserProvided = userProvided; return raw.owner; }
      },
      createLocalScreenTracks: async options => {
        assert.equal(options.audio, false); assert.equal(options.systemAudio, 'exclude');
        return [await capture()];
      } },
    './stage': sdkVideo ? { ...stage, Stage: class { count = 1; update() {} clear() {} speakersChanged() {} } } : stage,
    './audio': { PersonalAudio }, './vad': { VoiceGate }, './room-control': controlModule,
  });
  const root = new Element();
  const call = new Call(root, () => {}, () => exits.push(true), () => {}, message => notifications.push(message),
    error => controlErrors.push(error.code));
  await call.connect('wss://edge', 'main');
  await flush();
  return { ...dom, packets, server, call, room: rooms[0], rooms, root, captured, published, notifications, exits, controlErrors,
    finishCapture: () => finishCapture(), finishPublish: () => finishPublish(),
    permissions(sources) {
      rooms[0].localParticipant.permissions = { canPublish: sources.length > 0, canPublishSources: sources.map(proto) };
      rooms[0].localParticipant.emit(ParticipantEvent.ParticipantPermissionsChanged);
    },
  };
}
function publication(kind, name) {
  return { kind, trackName: name, isDesired: false, setSubscribed(value) { this.isDesired = value; } };
}

test('main room subscribes dynamic video but no audio, service media or mirrored local camera', async () => {
  const app = await setup();
  assert.deepEqual(app.room.connection, { autoSubscribe: false });
  const camera = publication(Track.Kind.Video, 'alice');
  const mic = publication(Track.Kind.Audio, 'alice');
  const self = publication(Track.Kind.Video, 'me');
  const service = publication(Track.Kind.Video, 'audio:slots');
  app.room.remoteParticipants.set('bridge:edge-2', { identity: 'bridge:edge-2', trackPublications: new Map([['cam', camera], ['mic', mic], ['self', self], ['service', service]]) });
  app.room.emit(RoomEvent.TrackPublished);
  assert.equal(camera.isDesired, true);
  assert.equal(mic.isDesired, false);
  assert.equal(self.isDesired, false);
  assert.equal(service.isDesired, false);
  mic.isDesired = true;
  app.room.emit(RoomEvent.Reconnected);
  assert.equal(mic.isDesired, false, 'SDK reconnect must not re-enable original audio');
  assert.equal(app.captured.length, 0, 'joining never captures a device');
  await app.call.disconnect();
});

test('microphone is processed before publication with Opus DTX, and mute stops capture rather than reopening the gate', async () => {
  const app = await setup();
  assert.equal(app.room.options.publishDefaults.dtx, true);
  await app.call.toggle('microphone');
  const mic = app.captured[0];
  assert.equal(app.call.enabled('microphone'), true);
  await app.call.toggle('microphone');
  assert.equal(mic.stopped, 1);
  assert.equal(app.call.enabled('microphone'), false);
  assert.equal(app.captured.length, 1);
  await app.call.disconnect();
});

test('failed processor setup releases microphone without publishing an unprocessed fallback', async () => {
  const app = await setup({ failProcessor: true });
  await assert.rejects(app.call.toggle('microphone'), /Unsupported worklet/);
  assert.equal(app.captured[0].stopped, 1);
  assert.equal(app.call.enabled('microphone'), false);
  assert.equal(app.room.localParticipant.trackPublications.size, 0);
  await app.call.disconnect();
});

test('leave during processor setup stops already acquired microphone immediately and never publishes it', async () => {
  const app = await setup({ deferProcessor: true });
  const toggling = app.call.toggle('microphone');
  await new Promise(resolve => setImmediate(resolve));
  const mic = app.captured[0];
  await app.call.disconnect();
  assert.equal(mic.stopped, 1, 'capture is released before asynchronous processor setup completes');
  mic.finish();
  await toggling;
  assert.equal(app.room.localParticipant.trackPublications.size, 0);
});

test('native first room description explicitly subscribes all five slots without RTP or a second room', async () => {
  const slots = Array.from({ length: 5 }, (_, i) => {
    const p = publication(Track.Kind.Audio, `slot:${i}`);
    p.isDesired = true;
    p.requests = [];
    p.setSubscribed = function(value) { this.isDesired = value; this.requests.push(value); };
    return p;
  });
  const virtual = { identity: 'audio:slots', trackPublications: new Map(slots.map((p, i) => [i, p])) };
  const app = await setup({ offered: [virtual] });
  assert.equal(app.rooms.length, 1);
  assert.deepEqual(slots.map(p => p.requests), [[true], [true], [true], [true], [true]]);
  assert.equal(app.call.count, 1, 'the virtual publisher is not a person');
  const camera = publication(Track.Kind.Video, 'camera');
  const microphone = publication(Track.Kind.Audio, 'microphone');
  microphone.isDesired = true;
  app.room.remoteParticipants.set('alice', { identity: 'alice', trackPublications: new Map([['cam', camera], ['mic', microphone]]) });
  app.room.emit(RoomEvent.TrackPublished);
  assert.equal(camera.isDesired, true);
  assert.equal(microphone.isDesired, false);
  assert.equal(slots.every(p => p.isDesired), true, 'video refresh must not cancel slots');
  assert.equal(app.rooms.length, 1);
  await app.call.startAudio();
  assert.equal(app.room.started, true);
  await app.call.disconnect();
  assert.equal(app.room.disposed, 1);
});

test('closed or absent explicit source permissions forbid capture even with global canPublish', async () => {
  const app = await setup({ allowed: [] });
  for (const source of ['microphone', 'camera', 'screen']) {
    assert.equal(app.call.allowed(source), false);
    await app.call.toggle(source);
  }
  app.room.localParticipant.permissions = { canPublish: true };
  app.room.localParticipant.emit(ParticipantEvent.ParticipantPermissionsChanged);
  await app.call.toggle('microphone');
  assert.equal(app.captured.length, 0);
  app.permissions(['microphone']);
  assert.equal(app.call.allowed('microphone'), true);
  assert.equal(app.call.allowed('camera'), false);
  assert.deepEqual(app.notifications, ['Можно включить микрофон']);
  assert.equal(app.captured.length, 0, 'grant does not turn on a device');
  await app.call.disconnect();
  assert.equal(app.room.localParticipant.listenerCount(ParticipantEvent.ParticipantPermissionsChanged), 0);
  assert.equal(app.call.allowed('microphone'), false);
});

test('permission announcements combine grants and remove revoked sources', async () => {
  const app = await setup({ allowed: [] });
  app.permissions(['microphone', 'camera', 'screen']);
  assert.equal(app.notifications.at(-1), 'Можно включить камеру, микрофон, показ экрана');
  app.permissions(['camera', 'screen']);
  assert.equal(app.notifications.at(-1), 'Можно включить камеру, показ экрана');
  app.permissions([]);
  assert.equal(app.notifications.at(-1), '');
  const count = app.notifications.length;
  app.permissions([]);
  assert.equal(app.notifications.length, count, 'unchanged snapshots do not repeat announcements');
  await app.call.disconnect();
});

test('application-owned camera never restarts through the SDK after an ended event and delayed permission result', async () => {
  const previousStream = globalThis.MediaStream;
  globalThis.MediaStream = class { constructor(tracks) { this.tracks = tracks; } getTracks() { return this.tracks; } };
  let finishQuery, queries = 0;
  const query = new Promise(resolve => { finishQuery = resolve; });
  try {
    const app = await setup({ sdkVideo: true });
    navigator.permissions = { query: () => { queries++; return query; } };
    await app.call.toggle('camera');
    const track = app.published[0];
    assert.equal(track.isUserProvided, true);
    const participant = new LocalParticipant('PA_sdk', 'me', new EventEmitter(), {});
    // Use the real pinned SDK's ended/recovery handler, not a reconstruction.
    const ended = participant.handleTrackEnded(track);
    app.permissions([]);
    finishQuery({ state: 'granted' });
    await ended;
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(queries, 0, 'application-owned camera bypasses SDK permission-query/restart recovery');
    assert.equal(app.captured.length, 1, 'no hidden getUserMedia after revoke');
    assert.equal(track.mediaStreamTrack.readyState, 'ended');
    assert.equal(app.room.localParticipant.trackPublications.size, 0);
    await app.call.disconnect();
  } finally { globalThis.MediaStream = previousStream; }
});

test('local permission event revokes only its source before SDK removes publications', async () => {
  const app = await setup();
  await app.call.toggle('microphone');
  await app.call.toggle('camera');
  await app.call.toggle('screen');
  const [mic, camera, screen] = app.captured;
  app.permissions(['camera', 'screen']);
  assert.equal(mic.mediaStreamTrack.readyState, 'ended');
  assert.equal(camera.mediaStreamTrack.readyState, 'live');
  assert.equal(screen.mediaStreamTrack.readyState, 'live');
  assert.equal(app.call.enabled('microphone'), false);
  assert.equal(app.call.enabled('camera'), true);
  assert.equal(app.call.enabled('screen'), true);
  app.permissions(['microphone', 'camera', 'screen']);
  assert.equal(app.captured.length, 3, 'regrant never reacquires a device');
  await app.call.disconnect();
});

for (const phase of ['capture', 'processor', 'publish']) {
  for (const outcome of ['regrant', 'leave']) {
    test(`${outcome} invalidates a microphone attempt during ${phase}`, async () => {
      const app = await setup({ deferCapture: phase === 'capture', deferProcessor: phase === 'processor', deferPublish: phase === 'publish' });
      const toggling = app.call.toggle('microphone');
      await new Promise(resolve => setImmediate(resolve));
      const track = app.captured[0];
      if (outcome === 'leave') await app.call.disconnect();
      else { app.permissions([]); app.permissions(['microphone']); }
      if (phase !== 'capture') assert.equal(track.mediaStreamTrack.readyState, 'ended', 'already acquired capture stops immediately');
      if (phase === 'capture') track.finishCapture();
      if (phase === 'processor') track.finish();
      if (phase === 'publish') track.finishPublish();
      await toggling;
      assert.equal(track.mediaStreamTrack.readyState, 'ended');
      assert.equal(app.room.localParticipant.trackPublications.size, 0);
      assert.equal(app.published.length, phase === 'publish' ? 1 : 0);
      if (outcome !== 'leave') await app.call.disconnect();
    });
  }
}

test('revoked then regranted screen selection is discarded when the chooser finally returns', async () => {
  const app = await setup({ deferCapture: true });
  const toggling = app.call.toggle('screen');
  await new Promise(resolve => setImmediate(resolve));
  app.permissions(['microphone', 'camera']);
  app.permissions(['microphone', 'camera', 'screen']);
  app.captured[0].finishCapture();
  await toggling;
  assert.equal(app.captured[0].mediaStreamTrack.readyState, 'ended');
  assert.equal(app.published.length, 0);
  assert.equal(app.call.enabled('screen'), false);
  await app.call.disconnect();
});

test('a late revoked publication never removes a newer same-source publication', async () => {
  const app = await setup({ deferPublish: true });
  const first = app.call.toggle('microphone');
  await new Promise(resolve => setImmediate(resolve));
  const old = app.captured[0];
  app.permissions([]); app.permissions(['microphone']);
  const second = app.call.toggle('microphone');
  await new Promise(resolve => setImmediate(resolve));
  const fresh = app.captured[1];
  fresh.finishPublish(); await second;
  assert.equal(app.call.enabled('microphone'), true);
  old.finishPublish(); await first;
  assert.equal(old.mediaStreamTrack.readyState, 'ended');
  assert.equal(fresh.mediaStreamTrack.readyState, 'live');
  assert.deepEqual([...app.room.localParticipant.trackPublications.keys()], [fresh]);
  await app.call.disconnect();
});

test('reconnected rereads permissions without a second room or recapture', async () => {
  const app = await setup();
  await app.call.toggle('microphone');
  app.room.localParticipant.permissions = { canPublish: false, canPublishSources: [] };
  app.room.emit(RoomEvent.Reconnected);
  assert.equal(app.captured[0].mediaStreamTrack.readyState, 'ended');
  assert.equal(app.call.allowed('microphone'), false);
  assert.equal(app.rooms.length, 1);
  assert.equal(app.captured.length, 1);
  await app.call.disconnect();
});

test('Call authenticates reliable reserved server snapshots and resyncs on SDK reconnect', async () => {
  const app = await setup({ respondControl: false });
  assert.deepEqual(app.packets[0].options, { reliable: true, topic: 'vks.control.request.v2' });
  assert.equal(app.packets[0].request.action, 'sync');
  const payload = new TextEncoder().encode(JSON.stringify({
    event: 'snapshot',
    participation: { is_host: false, self: { user_id: 'me', hand_raised: true }, raised_hands: [{ user_id: 'me' }], count: 42, roster: ['me', ...Array.from({ length: 41 }, (_, i) => `user_${i}`)] },
  }));
  const deliver = (participant, kind = DataPacket_Kind.RELIABLE, topic = 'vks.control.state.v2', identity = 'vks:control') =>
    app.room.emit(RoomEvent.DataReceived, payload, participant, kind, topic, undefined, identity);
  deliver({ identity: 'vks:control' });
  deliver(app.server);
  deliver(undefined, DataPacket_Kind.LOSSY);
  deliver(undefined, DataPacket_Kind.RELIABLE, 'other');
  deliver(undefined, DataPacket_Kind.RELIABLE, 'vks.control.state.v2', 'attacker');
  deliver(undefined, DataPacket_Kind.RELIABLE, 'vks.control.state.v1');
  assert.equal(app.call.control.ready, false);
  deliver(undefined);
  await flush();
  assert.equal(app.call.count, 42, 'count is authoritative, not media topology');
  assert.equal(app.call.control.participation.self.hand_raised, true);
  app.room.emit(RoomEvent.SignalReconnecting);
  assert.equal(app.call.control.ready, false);
  app.room.emit(RoomEvent.Reconnected);
  await flush();
  assert.equal(app.packets.at(-1).request.action, 'sync');
  assert.equal(app.packets.length, 2);
  assert.deepEqual(app.packets.at(-1).request, { action: 'sync' });
  await app.call.disconnect();
  assert.equal(app.timers.size, 0);
  deliver(undefined);
  assert.equal(app.call.control.participation, undefined);
});

test('invalid authenticated recovery stream disposes Call and ignores delayed SDK/control callbacks', async () => {
  const app = await setup({ respondControl: false });
  const deliver = value => app.room.emit(RoomEvent.DataReceived,
    new TextEncoder().encode(JSON.stringify(value)), undefined, DataPacket_Kind.RELIABLE,
    'vks.control.state.v2', undefined, 'vks:control');
  deliver({ event: 'snapshot', participation: { is_host: false, self: { user_id: 'me', hand_raised: false },
    roster: ['me'], count: 1, raised_hands: [] } });
  deliver({ event: 'unknown' }); await flush();
  assert.equal(app.room.disposed, 0);
  deliver({ event: 'unknown' }); await flush();
  assert.equal(app.room.disposed, 1);
  assert.deepEqual(app.exits, [true]);
  const sent = app.packets.length;
  app.room.emit(RoomEvent.Reconnected);
  deliver({ event: 'room_ended' }); await flush();
  assert.equal(app.packets.length, sent);
  assert.deepEqual(app.controlErrors, []);
  assert.equal(app.call.control.participation, undefined);
});

test('SDK disconnect immediately disables commands while preserving the last picture until exit', async () => {
  const app = await setup();
  app.room.emit(RoomEvent.Disconnected);
  assert.equal(app.call.control.ready, false);
  assert.equal(app.call.control.participation.count, 1);
  assert.deepEqual(app.exits, [true]);
  await assert.rejects(app.call.command({ action: 'set_hand', raised: true }), { code: 'authority_unavailable' });
  await app.call.disconnect();
});

test('accepted roster updates immediately, survives interruption and ignores late SDK media after leave', async () => {
  const app = await setup({ respondControl: false });
  const send = (roster, extra = {}) => app.room.emit(RoomEvent.DataReceived,
    new TextEncoder().encode(JSON.stringify({
      event: 'snapshot',
      participation: { is_host: false, self: { user_id: 'me', hand_raised: false }, raised_hands: [], count: roster.length, roster },
      ...extra,
    })), undefined, DataPacket_Kind.RELIABLE, 'vks.control.state.v2', undefined, 'vks:control');
  const tiles = () => app.root.children.filter(element => element.className === 'tile');
  const captions = () => tiles().map(tile => tile.children[2].textContent);
  assert.deepEqual(captions(), []);
  send(['me', 'absent']);
  await flush();
  assert.deepEqual(captions(), ['absent', 'me · Вы']);
  const [remote, local] = tiles();
  app.room.emit(RoomEvent.DataReceived, new TextEncoder().encode(JSON.stringify({
    event: 'hand_changed', user_id: 'absent', raised: true,
  })), undefined, DataPacket_Kind.RELIABLE, 'vks.control.state.v2', undefined, 'vks:control');
  assert.equal(tiles()[0], remote);
  assert.equal(tiles()[1], local);
  app.room.remoteParticipants.set('absent', { identity: 'absent', name: 'Анна', trackPublications: new Map() });
  app.room.emit(RoomEvent.ParticipantConnected);
  assert.deepEqual(captions(), ['Анна', 'me · Вы']);
  app.room.emit(RoomEvent.SignalReconnecting);
  assert.deepEqual(captions(), ['Анна', 'me · Вы']);
  app.room.emit(RoomEvent.TrackSubscribed);
  assert.deepEqual(captions(), ['Анна', 'me · Вы']);
  await app.call.disconnect();
  app.room.emit(RoomEvent.TrackSubscribed);
  send(['me', 'late']);
  assert.deepEqual(captions(), []);
  assert.equal(app.timers.size, 0);
});

test('name-only local resync reuses trackless tiles and survives SDK refresh without capture', async () => {
  const app = await setup({ respondControl: false });
  const a = 'guest_ABCDEF', b = 'guest_UVWXYZ';
  const send = names => app.room.emit(RoomEvent.DataReceived,
    new TextEncoder().encode(JSON.stringify({
      event: 'snapshot',
      participation: { is_host: false, self: { user_id: 'me', hand_raised: false }, raised_hands: [],
        count: 3, roster: ['me', a, b], display_names: names },
    })), undefined, DataPacket_Kind.RELIABLE, 'vks.control.state.v2', undefined, 'vks:control');
  const tiles = () => app.root.children.filter(element => element.className === 'tile');
  send({ [a]: 'Анна', [b]: 'Анна' }); await flush();
  const original = tiles();
  assert.deepEqual(original.map(tile => tile.children[2].textContent), ['Анна · гость ABCDEF', 'Анна · гость UVWXYZ', 'me · Вы']);
  app.call.control.sync(); await flush();
  send({ [a]: 'Мария', [b]: 'Анна' }); await flush();
  assert.deepEqual(tiles(), original);
  assert.equal(tiles()[0].children[2].textContent, 'Мария · гость ABCDEF');
  app.room.emit(RoomEvent.TrackSubscribed);
  assert.equal(tiles()[0].children[2].textContent, 'Мария · гость ABCDEF');
  app.call.control.sync(); await flush();
  send(undefined); await flush();
  assert.equal(tiles()[0].children[2].textContent, a);
  assert.deepEqual(tiles(), original);
  assert.equal(app.captured.length, 0);
  await app.call.disconnect();
});

test('SDK automatic unpublish and stopped screen can be followed by an explicit new capture', async () => {
  const app = await setup();
  await app.call.toggle('screen');
  app.captured[0].stop();
  app.room.localParticipant.trackPublications.clear();
  app.room.emit(RoomEvent.LocalTrackUnpublished);
  assert.equal(app.call.enabled('screen'), false);
  await app.call.toggle('screen');
  assert.equal(app.call.enabled('screen'), true);
  assert.equal(app.captured.length, 2);
  await app.call.disconnect();
});
