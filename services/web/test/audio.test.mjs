import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { test } from 'node:test';
import { RoomEvent, ConnectionState, DataPacket_Kind, Track } from 'livekit-client';
import { browser, Element, load } from './helpers.mjs';

const stage = await load('stage', { './identity': await load('identity') });

async function setup() {
  const dom = browser();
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
      this.state = ConnectionState.Connected;
      this.emit(RoomEvent.Connected);
    }
    async dispose() { this.disposed++; this.state = ConnectionState.Disconnected; this.emit(RoomEvent.Disconnected); }
    async startAudio() {}
  }
  const { PersonalAudio } = await load('audio', {
    'livekit-client': { Room, RoomEvent, ConnectionState, DataPacket_Kind, Track }, './stage': stage,
  });
  const main = new Room();
  const audio = new PersonalAudio(root, () => 'me', sources => maps.push([...sources]), () => {}, main);
  await main.connect('wss://edge', 'main', { autoSubscribe: false });
  return { audio, rooms, maps, root, ...dom };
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
  room.emit(RoomEvent.DataReceived, new TextEncoder().encode(JSON.stringify({ sources })),
    room.remoteParticipants.get(identity) ?? { identity }, 0, topic);
}

test('five permanent slots play before maps, through silent assignments, with no element churn', async () => {
  const app = await setup();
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
  assert.deepEqual(app.maps.at(-1), ['', '', '', '', '']);
  assert.equal(elements[0].muted, true, 'explicit local source is never echoed');
  snapshot(room, ['alice', '', '', '', '']);
  assert.equal(elements[0].muted, false);
  await app.audio.disconnect();
  assert.equal(app.root.children.length, 0);
  assert.equal(slots.every(p => p.track.attached.size === 0), true);
});

test('only server slots subscribe and only authenticated exact topic maps affect highlighting', async () => {
  const app = await setup();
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

test('track updates preserve playback elements and disconnect clears playback without owning the room', async () => {
  const app = await setup();
  const room = app.rooms[0];
  const track = slot();
  publisher(room, [track]);
  snapshot(room, ['alice', '', '', '', '']);
  const elements = [...app.root.children];
  room.emit(RoomEvent.TrackSubscribed);
  assert.deepEqual(app.root.children, elements);
  assert.equal(track.track.attached.size, 1);
  assert.equal(app.rooms.length, 1);
  room.state = ConnectionState.Disconnected;
  room.emit(RoomEvent.Disconnected);
  assert.equal(track.track.attached.size, 0);
  assert.deepEqual(app.maps.at(-1), ['', '', '', '', '']);
  await app.audio.disconnect();
  assert.equal(room.disposed, 0);
  room.emit(RoomEvent.TrackSubscribed);
  snapshot(room, ['alice', '', '', '', '']);
  assert.equal(app.root.children.length, 0);
  assert.equal(app.timers.size, 0);
});

test('native subscriptions are explicit before RTP and playback never requires grants', async () => {
  const app = await setup();
  const room = app.rooms[0];
  const slots = Array.from({ length: 5 }, (_, i) => slot(`slot:${i}`));
  for (const publication of slots) {
    publication.isDesired = true;
    publication.savedTrack = publication.track;
    publication.track = undefined;
  }
  const video = slot('alice', Track.Kind.Video);
  video.isDesired = true;
  publisher(room, [...slots, video]);
  const original = slot('microphone');
  original.isDesired = true;
  publisher(room, [original], 'alice');
  assert.deepEqual(slots.map(p => p.subscriptions), [[true], [true], [true], [true], [true]]);
  assert.equal(original.isDesired, false);
  assert.deepEqual(video.subscriptions, []);
  assert.equal(app.root.children.length, 0);
  for (const publication of slots) publication.track = publication.savedTrack;
  room.emit(RoomEvent.TrackSubscribed);
  assert.equal(app.root.children.length, 5);
  snapshot(room, ['alice', '', '', '', '']);
  assert.equal(app.maps.at(-1)[0], 'alice');
  assert.equal([...app.timers.values()].every(timer => timer.delay === 5000), true, 'only speaker maps expire');
  await app.tick(5000);
  assert.deepEqual(app.maps.at(-1), ['', '', '', '', '']);
  room.emit(RoomEvent.TrackSubscribed);
  assert.equal(app.root.children.length, 5);
  assert.equal(app.rooms.length, 1);
  await app.audio.disconnect();
  assert.equal(room.disposed, 0, 'the audio owner must not dispose the main room');
  assert.equal(app.timers.size, 0);
  assert.equal(room.listenerCount(RoomEvent.TrackSubscribed), 0);
});

test('native reconnect discards stale maps and restores slots immediately without another room', async () => {
  const app = await setup();
  const room = app.rooms[0];
  publisher(room, [slot()]);
  snapshot(room, ['alice', '', '', '', '']);
  room.emit(RoomEvent.SignalReconnecting);
  assert.equal(app.root.children.length, 0);
  assert.deepEqual(app.maps.at(-1), ['', '', '', '', '']);
  assert.equal(app.timers.size, 0);
  room.emit(RoomEvent.Reconnected);
  assert.equal(app.root.children.length, 1);
  snapshot(room, ['bob', '', '', '', '']);
  assert.equal(app.root.children.length, 1);
  assert.equal(app.maps.at(-1)[0], 'bob');
  assert.equal(app.rooms.length, 1);
  await app.audio.disconnect();
  assert.equal(app.timers.size, 0);
});

test('slot maps expire despite malformed, stale-sender or unreliable snapshots', async () => {
  const app = await setup();
  const room = app.rooms[0];
  const participant = publisher(room, [slot()]);
  snapshot(room, ['alice', '', '', '', '']);
  const [id, expire] = [...app.timers].find(([, timer]) => timer.delay === 5000);
  const payload = new TextEncoder().encode(JSON.stringify({ sources: ['bob', '', '', '', ''] }));
  room.emit(RoomEvent.DataReceived, payload, { ...participant }, DataPacket_Kind.RELIABLE, 'audio.slots');
  room.emit(RoomEvent.DataReceived, payload, participant, DataPacket_Kind.LOSSY, 'audio.slots');
  room.emit(RoomEvent.DataReceived, new TextEncoder().encode('null'), participant, DataPacket_Kind.RELIABLE, 'audio.slots');
  room.emit(RoomEvent.DataReceived, new TextEncoder().encode(JSON.stringify({ sources: ['bob', '', '', '', ''], extra: true })),
    participant, DataPacket_Kind.RELIABLE, 'audio.slots');
  assert.equal(app.timers.size, 1);
  assert.equal(app.maps.at(-1)[0], 'alice');
  app.timers.delete(id);
  expire();
  assert.deepEqual(app.maps.at(-1), ['', '', '', '', '']);
  assert.equal(app.root.children.length, 1, 'map age must not gate RTP playback');
  await app.audio.disconnect();
  assert.equal(app.timers.size, 0);
});

