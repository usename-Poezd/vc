import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { test } from 'node:test';
import { RoomEvent, ConnectionState, DataPacket_Kind, Track } from 'livekit-client';
import { browser, Element, flush, load } from './helpers.mjs';

const stage = await load('stage');

async function setup({ defer = false } = {}) {
  browser();
  const rooms = [];
  const maps = [];
  const root = new Element();
  class Room extends EventEmitter {
    state = ConnectionState.Disconnected;
    canPlaybackAudio = true;
    remoteParticipants = new Map();
    disposed = 0;
    constructor() { super(); rooms.push(this); }
    async connect(url, token, options) {
      this.connection = { url, token, options };
      if (defer) await new Promise(resolve => { this.finish = resolve; });
      this.state = ConnectionState.Connected;
      this.emit(RoomEvent.Connected);
    }
    async dispose() { this.disposed++; this.state = ConnectionState.Disconnected; this.emit(RoomEvent.Disconnected); }
    async startAudio() {}
  }
  const { PersonalAudio } = await load('audio', {
    'livekit-client': { Room, RoomEvent, ConnectionState, DataPacket_Kind, Track }, './stage': stage,
  });
  const audio = new PersonalAudio(root, () => 'me', sources => maps.push([...sources]), () => {});
  return { audio, rooms, maps, root };
}

function slot(name = 'slot:0', kind = Track.Kind.Audio) {
  const attached = new Set();
  return {
    kind, trackName: name, isDesired: false, isMuted: false,
    subscriptions: [],
    setSubscribed(value) { this.isDesired = value; this.subscriptions.push(value); },
    track: { attach(element) { attached.add(element); }, detach(element) { attached.delete(element); }, attached },
  };
}
function publisher(room, publications, identity = 'audio:slots') {
  const participant = { identity, trackPublications: new Map(publications.map((p, index) => [index, p])) };
  room.remoteParticipants.set(identity, participant);
  room.emit(RoomEvent.ParticipantConnected, participant);
  return participant;
}
function snapshot(room, sources, identity = 'audio:slots', topic = 'audio.slots') {
  room.emit(RoomEvent.DataReceived, new TextEncoder().encode(JSON.stringify({ sources })), { identity }, 0, topic);
}

test('five permanent slots play before maps, through silent assignments, with no element churn', async () => {
  const app = await setup();
  await app.audio.connect('wss://edge', 'private');
  const room = app.rooms[0];
  assert.deepEqual(room.connection.options, { autoSubscribe: false });
  const slots = Array.from({ length: 5 }, (_, i) => slot(`slot:${i}`));
  publisher(room, slots);
  assert.equal(app.root.children.length, 5, 'audio must not wait for a data snapshot');
  const elements = [...app.root.children];
  snapshot(room, ['alice', '', '', '', '']);
  snapshot(room, ['', '', '', '', '']);
  snapshot(room, ['bob', '', '', '', '']);
  assert.deepEqual(app.root.children, elements);
  assert.deepEqual(slots.map(p => p.subscriptions), [[true], [true], [true], [true], [true]]);
  assert.equal(app.maps.at(-1)[0], 'bob');
  snapshot(room, ['me', '', '', '', '']);
  assert.equal(app.maps.at(-1)[0], 'bob');
  assert.equal(elements[0].muted, true, 'explicit local source is never echoed');
  snapshot(room, ['alice', '', '', '', '']);
  assert.equal(elements[0].muted, false);
  await app.audio.disconnect();
  assert.equal(app.root.children.length, 0);
  assert.equal(slots.every(p => p.track.attached.size === 0), true);
});

test('only server slots subscribe and only authenticated exact topic maps affect highlighting', async () => {
  const app = await setup();
  await app.audio.connect('wss://origin', 'private');
  const room = app.rooms[0];
  const valid = slot();
  const rogue = slot();
  const invalid = slot('slot:5');
  const video = slot('slot:1', Track.Kind.Video);
  publisher(room, [valid, invalid, video]);
  publisher(room, [rogue], 'attacker');
  assert.equal(valid.isDesired, true);
  assert.equal(rogue.isDesired, false);
  assert.equal(invalid.isDesired, false);
  assert.equal(video.isDesired, false);
  snapshot(room, ['alice', '', '', '', '']);
  const map = app.maps.at(-1);
  snapshot(room, ['bob', '', '', '', ''], 'attacker');
  snapshot(room, ['bob', '', '', '', ''], 'audio:slots', 'other');
  snapshot(room, ['bob']);
  snapshot(room, ['audio:slots', '', '', '', '']);
  snapshot(room, ['bob', 'bob', '', '', '']);
  room.emit(RoomEvent.DataReceived, new TextEncoder().encode(JSON.stringify({sources:['bob','','','','']})),
    {identity:'audio:slots'}, DataPacket_Kind.LOSSY, 'audio.slots');
  room.emit(RoomEvent.DataReceived, new TextEncoder().encode('{'), { identity: 'audio:slots' }, 0, 'audio.slots');
  assert.deepEqual(app.maps.at(-1), map);
  room.remoteParticipants.delete('audio:slots');
  room.emit(RoomEvent.ParticipantDisconnected, { identity: 'audio:slots' });
  assert.deepEqual(app.maps.at(-1), ['', '', '', '', '']);
  assert.equal(app.root.children.length, 0);
  await app.audio.disconnect();
});

test('token renewal does not duplicate rooms; disconnected retry disposes old playback before reconnect', async () => {
  const app = await setup();
  await app.audio.connect('wss://edge', 'one');
  const room = app.rooms[0];
  const track = slot();
  publisher(room, [track]);
  snapshot(room, ['alice', '', '', '', '']);
  await app.audio.connect('wss://edge', 'two');
  assert.equal(app.rooms.length, 1);
  room.state = ConnectionState.Disconnected;
  room.emit(RoomEvent.Disconnected);
  assert.equal(track.track.attached.size, 0);
  assert.deepEqual(app.maps.at(-1), ['', '', '', '', '']);
  await app.audio.connect('wss://edge', 'three');
  assert.equal(app.rooms.length, 2);
  assert.equal(room.disposed, 1);
  assert.equal(app.rooms[1].connection.token, 'three');
  await app.audio.disconnect();
});

test('leave during private room connect never resurrects playback from the late completion', async () => {
  const app = await setup({ defer: true });
  const connecting = app.audio.connect('wss://edge', 'private');
  await flush();
  const room = app.rooms[0];
  const closing = app.audio.disconnect();
  publisher(room, [slot()]);
  snapshot(room, ['alice', '', '', '', '']);
  room.finish();
  await Promise.all([connecting, closing]);
  assert.equal(app.root.children.length, 0);
  assert.deepEqual(app.maps.at(-1), ['', '', '', '', '']);
  await app.audio.connect('wss://edge', 'late');
  assert.equal(app.rooms.length, 1);
});
