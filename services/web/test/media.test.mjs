import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { test } from 'node:test';
import { RoomEvent, ConnectionState, Track, LogLevel } from 'livekit-client';
import { browser, Element, load } from './helpers.mjs';

const stage = await load('stage');
async function setup({ failProcessor = false, deferProcessor = false } = {}) {
  browser();
  const rooms = [];
  const captured = [];
  class Room extends EventEmitter {
    state = ConnectionState.Disconnected;
    remoteParticipants = new Map();
    constructor(options) {
      super(); this.options = options; rooms.push(this);
      const publications = new Map();
      this.localParticipant = {
        identity: 'me', isLocal: true, trackPublications: publications,
        getTrackPublication: source => [...publications.values()].find(p => p.source === source),
        createTracks: async () => {
          const track = { mediaStreamTrack: { readyState: 'live' }, stopped: 0,
            stop() { this.stopped++; this.mediaStreamTrack.readyState = 'ended'; },
            async setProcessor(processor) {
              if (failProcessor) throw new Error('Unsupported worklet');
              if (deferProcessor) await new Promise(resolve => { this.finish = resolve; });
              this.processor = processor;
            } };
          captured.push(track);
          return [track];
        },
        publishTrack: async (track, options) => {
          assert.ok(track.processor, 'voice gate must be ready before encoding begins');
          publications.set('mic', { track, ...options });
        },
        unpublishTrack: async () => publications.clear(),
      };
    }
    async connect(_url, _token, options) { this.connection = options; this.state = ConnectionState.Connected; this.emit(RoomEvent.Connected); }
    async dispose() { this.state = ConnectionState.Disconnected; }
  }
  class PersonalAudio {
    blocked = false;
    async connect() {} async disconnect() {} async start() {}
  }
  class VoiceGate { async destroy() {} }
  const { Call } = await load('media', {
    'livekit-client': { Room, RoomEvent, ConnectionState, Track, LogLevel, setLogLevel() {}, supportsVP9: () => true },
    './stage': stage, './audio': { PersonalAudio }, './vad': { VoiceGate },
  });
  const call = new Call(new Element(), () => {}, () => {}, () => {});
  await call.connect('wss://edge', 'main');
  return { call, room: rooms[0], captured };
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
