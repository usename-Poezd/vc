import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Track } from 'livekit-client';
import { browser, Element, load } from './helpers.mjs';

const { Stage } = await load('stage', { './identity': await load('identity') });

function media() {
  return {
    mediaStreamTrack: { readyState: 'live' },
    attached: new Set(),
    attach(element) { this.attached.add(element); },
    detach(element) { this.attached.delete(element); },
  };
}

function publication(user, source, sid) {
  return { trackName: user, source, trackSid: sid, isMuted: false, track: media(),
    kind: [Track.Source.Microphone, Track.Source.ScreenShareAudio].includes(source) ? Track.Kind.Audio : Track.Kind.Video };
}

function participant(identity, publications = [], extra = {}) {
  return { identity, isLocal: false, isSpeaking: false, trackPublications: new Map(publications.map(p => [p.trackSid, p])),
    getTrackPublication(source) { return [...this.trackPublications.values()].find(p => p.source === source); }, ...extra };
}

function room(remotes, local = participant('viewer', [], { isLocal: true })) {
  return { localParticipant: local, remoteParticipants: new Map(remotes.map(p => [p.identity, p])) };
}

function captions(root) {
  return root.children.filter(element => element.tagName === 'div').map(tile => tile.children[2].textContent);
}

test('one bridge renders all people and screens but never plays original audio', () => {
  browser();
  const root = new Element();
  const stage = new Stage(root);
  const tracks = [
    publication('teacher', Track.Source.Camera, 'cam_a'),
    publication('teacher', Track.Source.Microphone, 'mic_a'),
    publication('teacher', Track.Source.ScreenShare, 'screen_a'),
    publication('teacher', Track.Source.ScreenShareAudio, 'screen_audio_a'),
    publication('student', Track.Source.Camera, 'cam_b'),
    publication('student', Track.Source.Microphone, 'mic_b'),
    publication('student', Track.Source.ScreenShare, 'screen_b'),
    publication('audio_only', Track.Source.Microphone, 'mic_c'),
  ];
  stage.update(room([participant('bridge:edge-1', tracks, { isSpeaking: true })]), ['viewer', 'teacher', 'student', 'audio_only']);

  assert.deepEqual(new Set(captions(root)), new Set(['viewer · Вы', 'teacher', 'student', 'audio_only', 'teacher · Экран', 'student · Экран']));
  assert.equal(stage.count, 4, 'bridge transport identity is not a person');
  assert.equal(root.children.filter(element => element.tagName === 'audio').length, 0);
  assert.equal(root.classList.contains('sharing'), true);
  for (const track of tracks) assert.equal(track.track.attached.size, track.kind === Track.Kind.Video ? 1 : 0, track.trackSid);
  for (const tile of root.children) assert.equal(tile.classList.contains('speaking'), false, 'bridge activity must not highlight every original speaker');
});

test('mute, replacement, unpublish and bridge disconnect detach only the affected media', () => {
  browser();
  const root = new Element();
  const stage = new Stage(root);
  const a = publication('a', Track.Source.Camera, 'a_cam');
  const b = publication('b', Track.Source.Camera, 'b_cam');
  const audio = publication('b', Track.Source.Microphone, 'b_mic');
  const screen = publication('a', Track.Source.ScreenShare, 'a_screen');
  const bridge = participant('bridge:edge-1', [a, b, audio, screen]);
  const call = room([bridge]);
  stage.update(call, ['viewer', 'a', 'b']);
  const bVideo = [...b.track.attached][0];
  const original = a.track;
  a.track = media();
  audio.isMuted = true;
  bridge.trackPublications.delete(screen.trackSid);
  stage.update(call, ['viewer', 'a', 'b']);

  assert.equal(original.attached.size, 0);
  assert.equal(a.track.attached.size, 1);
  assert.equal(audio.track.attached.size, 0);
  assert.equal(screen.track.attached.size, 0);
  assert.equal([...b.track.attached][0], bVideo, 'unaffected camera keeps its element');
  assert.equal(root.classList.contains('sharing'), false);
  assert.deepEqual(new Set(captions(root)), new Set(['viewer · Вы', 'a', 'b']));

  audio.isMuted = false;
  stage.update(call, ['viewer', 'a', 'b']);
  assert.equal(audio.track.attached.size, 0);
  call.remoteParticipants.clear();
  stage.update(call, ['viewer', 'a', 'b']);
  assert.equal(stage.count, 3);
  for (const p of [a, b, audio]) assert.equal(p.track.attached.size, 0);
  stage.clear();
  assert.equal(root.children.length, 0);
});

test('Origin keeps display names, avatars, local silence and per-participant speaker highlighting', () => {
  browser();
  const root = new Element();
  const stage = new Stage(root);
  const localMic = publication('me', Track.Source.Microphone, 'local');
  const remoteMic = publication('teacher', Track.Source.Microphone, 'remote');
  const remote = participant('teacher', [remoteMic], { name: 'Анна', isSpeaking: true });
  stage.update(room([remote], participant('me', [localMic], { isLocal: true, name: 'Иван' })), ['me', 'teacher']);
  assert.deepEqual(captions(root), ['Иван · Вы', 'Анна']);
  assert.equal(localMic.track.attached.size, 0);
  assert.equal(remoteMic.track.attached.size, 0);
  const teacher = root.children.find(tile => tile.children[2]?.textContent === 'Анна');
  assert.equal(teacher.classList.contains('speaking'), false, 'SDK activity is not a slot assignment');
  stage.speakersChanged(['teacher', '', '', '', '']);
  assert.equal(teacher.classList.contains('speaking'), true);
  stage.speakersChanged(['', '', '', '', '']);
  assert.equal(teacher.classList.contains('speaking'), false);
});

test('an Edge viewer avatar with the same original identity cannot hide the bridged camera', () => {
  browser();
  const root = new Element();
  const stage = new Stage(root);
  const camera = publication('teacher', Track.Source.Camera, 'camera');
  const bridge = participant('bridge:edge-1', [camera]);
  const call = room([bridge, participant('teacher')]);
  stage.update(call, ['viewer', 'teacher']);
  const video = [...camera.track.attached][0];
  stage.update(call, ['viewer', 'teacher']);
  assert.equal(stage.count, 2);
  assert.deepEqual(new Set(captions(root)), new Set(['viewer · Вы', 'teacher']));
  assert.equal([...camera.track.attached][0], video);
});

test('roster gates early and late media, retains avatars and keeps repeated tiles stable', () => {
  browser();
  const root = new Element();
  const stage = new Stage(root);
  const camera = publication('teacher', Track.Source.Camera, 'cam');
  const screen = publication('teacher', Track.Source.ScreenShare, 'screen');
  const outsider = publication('outsider', Track.Source.Camera, 'outside');
  const call = room([participant('bridge:edge', [camera, screen, outsider])]);
  stage.update(call);
  assert.deepEqual(captions(root), []);
  assert.equal(camera.track.attached.size, 0);
  stage.update(call, ['viewer', 'teacher', 'absent']);
  assert.deepEqual(captions(root), ['viewer · Вы', 'teacher', 'absent', 'teacher · Экран']);
  const tiles = [...root.children];
  assert.equal(tiles[2].children[0].hidden, false);
  assert.equal(outsider.track.attached.size, 0);
  stage.speakersChanged(['teacher']);
  assert.equal(tiles[1].classList.contains('speaking'), true);
  assert.equal(tiles[3].classList.contains('speaking'), true);
  stage.update(call, ['viewer', 'teacher', 'absent']);
  assert.deepEqual(root.children, tiles);
  stage.update(call, ['viewer', 'absent']);
  stage.update(call, ['viewer', 'absent']);
  assert.deepEqual(captions(root), ['viewer · Вы', 'absent']);
  assert.equal(camera.track.attached.size, 0);
  assert.equal(screen.track.attached.size, 0);
  assert.equal(root.classList.contains('sharing'), false);
  stage.update(call, []);
  assert.deepEqual(captions(root), []);
  assert.equal(stage.count, 0);
});

test('names distinguish trackless twins and rename camera and bridged screen without recreating tiles', () => {
  browser();
  const root = new Element();
  const stage = new Stage(root);
  const a = 'guest_ABCDEF', b = 'guest_UVWXYZ';
  const camera = publication(a, Track.Source.Camera, 'cam');
  const screen = publication(a, Track.Source.ScreenShare, 'screen');
  const call = room([participant('bridge:edge', [camera, screen], { name: 'Never use bridge name' })]);
  stage.update(call, [a, b], { [a]: 'Анна', [b]: 'Анна' });
  assert.deepEqual(captions(root), ['Анна · гость ABCDEF', 'Анна · гость UVWXYZ', 'Анна · гость ABCDEF · Экран']);
  const tiles = [...root.children];
  const video = [...camera.track.attached][0];
  stage.update(call, [a, b], { [a]: 'Мария', [b]: 'Анна' });
  assert.deepEqual(root.children, tiles);
  assert.equal([...camera.track.attached][0], video);
  assert.deepEqual(captions(root), ['Мария · гость ABCDEF', 'Анна · гость UVWXYZ', 'Мария · гость ABCDEF · Экран']);
  const inherited = Object.create({ [a]: 'Forged' });
  stage.update(call, [a, b], inherited);
  assert.deepEqual(captions(root), [a, b, `${a} · Экран`]);
});

test('account, anonymous owner and guest twins keep neutral owner labels on avatars, camera and screen', () => {
  browser();
  const root = new Element();
  const stage = new Stage(root);
  const a = 'acct_ABCDEF', b = 'anon_UVWXYZ', guest = 'guest_GHIJKL';
  const camera = publication(a, Track.Source.Camera, 'account-camera');
  const screen = publication(b, Track.Source.ScreenShare, 'owner-screen');
  const call = room([participant('bridge:edge', [camera, screen])]);
  const names = { [a]: 'Анна', [b]: 'Анна', [guest]: 'Анна' };
  stage.update(call, [a, b, guest], names);
  assert.deepEqual(captions(root), ['Анна · ABCDEF', 'Анна · UVWXYZ', 'Анна · гость GHIJKL', 'Анна · UVWXYZ · Экран']);
  const tiles = [...root.children];
  const video = [...camera.track.attached][0];
  stage.update(call, [a, b, guest], { ...names, [b]: 'Мария' });
  assert.deepEqual(root.children, tiles);
  assert.equal([...camera.track.attached][0], video);
  assert.deepEqual(captions(root), ['Анна · ABCDEF', 'Мария · UVWXYZ', 'Анна · гость GHIJKL', 'Мария · UVWXYZ · Экран']);
  stage.update(call, [a, b, guest]);
  assert.deepEqual(captions(root), [a, b, guest, `${b} · Экран`], 'missing names keep the original ID fallback');
});

test('malformed bridge publications and mirrored local media do not appear or play', () => {
  browser();
  const root = new Element();
  const stage = new Stage(root);
  const invalid = publication('bridge:upstream', Track.Source.Camera, 'invalid');
  const self = publication('viewer', Track.Source.Microphone, 'self');
  stage.update(room([participant('bridge:edge-1', [invalid, self])]), ['viewer']);
  assert.deepEqual(captions(root), ['viewer · Вы']);
  assert.equal(stage.count, 1);
  assert.equal(invalid.track.attached.size, 0);
  assert.equal(self.track.attached.size, 0);
});
