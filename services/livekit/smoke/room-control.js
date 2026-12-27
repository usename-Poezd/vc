/* global LivekitClient */
(async () => {
  'use strict';
  const { Room, RoomEvent, LocalAudioTrack, Track } = LivekitClient;
  const rooms = [];
  const media = [];
  let context;
  let stage = 'room-control-initializing';
  const assert = (value, message) => { if (!value) throw new Error(message); };
  const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  async function post(path, body = {}) {
    const response = await fetch(path, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    const value = await response.json();
    if (!response.ok) throw new Error(value.error || `HTTP ${response.status}`);
    return value;
  }
  async function event(name, detail = {}) {
    stage = name;
    document.querySelector('#status').textContent = stage;
    await post('event', { stage, ...detail });
  }
  async function until(description, predicate, timeout = 10000) {
    const deadline = performance.now() + timeout;
    while (performance.now() < deadline) {
      const value = await predicate();
      if (value) return value;
      await delay(120);
    }
    throw new Error(`Timed out: ${description}`);
  }
  async function join(identity, edge = false, credentials) {
    credentials ||= await post('token', { identity, edge });
    const room = new Room({ singlePeerConnection: true });
    room.smoke = { identity, credentials, control: window.smokeControl(room), reconnects: 0 };
    room.on(RoomEvent.Reconnected, () => { room.smoke.reconnects++; });
    rooms.push(room);
    await room.connect(credentials.wsURL, credentials.token, { autoSubscribe: false });
    await room.smoke.control.command('sync');
    return room;
  }
  const sync = (room) => room.smoke.control.command('sync');
  const entry = (state, room) => state.participation.participants.find((participant) => participant.user_id === room.smoke.identity);
  async function permission(host, target, source, allowed, expectedError) {
    return host.smoke.control.command('set_permission', { user_id: target.smoke.identity,
      participant_sid: target.localParticipant.sid, source, allowed }, expectedError);
  }
  async function settled(host, target, expected) {
    return until('settled host projection and SDK publication permissions', async () => {
      const state = await sync(host);
      const participant = entry(state, target);
      if (!participant || participant.pending || !Object.entries(expected).every(([source, allowed]) => participant.permissions[source] === allowed)) return false;
      return state;
    });
  }
  async function microphone(room) {
    context ||= new AudioContext();
    await context.resume();
    const oscillator = context.createOscillator();
    const destination = context.createMediaStreamDestination();
    oscillator.connect(destination);
    oscillator.start();
    const track = new LocalAudioTrack(destination.stream.getAudioTracks()[0], undefined, true);
    media.push({ oscillator, track });
    return room.localParticipant.publishTrack(track, { source: Track.Source.Microphone });
  }
  let outcome;
  try {
    let host = await join('host');
    let guest = await join('guest');
    const remote = await join('remote', true);
    const initial = await sync(host);
    const epoch = initial.epoch;
    assert(initial.participation.is_host && initial.participation.count === 3, 'Origin count must include Edge participant exactly once');
    assert(initial.participation.participants.length === 2, 'Host participant list must exclude self');
    const guestView = await sync(guest);
    assert(!guestView.participation.is_host && !guestView.participation.participants, 'Guest received privileged host participant list');
    const remoteView = await sync(remote);
    assert(remoteView.epoch === epoch, 'Edge has independent authority epoch');
    for (const view of [initial, guestView, remoteView]) {
      assert(view.participation.roster.join(',') === 'guest,host,remote', 'Trackless users missing from public roster');
    }
    assert(!remoteView.participation.participants, 'Edge guest received host controls');
    await permission(guest, remote, 'microphone', true, 'forbidden');
    await remote.smoke.control.command('set_hand', { raised: 'true' }, 'invalid_request');
    await host.smoke.control.command('set_permission', { user_id: 'remote', participant_sid: remote.localParticipant.sid, source: 'other', allowed: true }, 'invalid_request');
    await remote.smoke.control.command('set_hand', { raised: true });
    await until('unsolicited Edge hand push reaches Origin host', () => host.smoke.control.states.some((state) =>
      !state.request_id && state.participation?.raised_hands.some((hand) => hand.user_id === 'remote')));
    await remote.smoke.control.command('set_hand', { raised: true });
    assert((await sync(host)).participation.raised_hands.filter((hand) => hand.user_id === 'remote').length === 1, 'Explicit hand assignment duplicated hand');
    await permission(host, remote, 'microphone', true);
    await settled(host, remote, { microphone: true });
    await until('Edge SDK receives microphone permission', () => remote.localParticipant.permissions?.canPublish);
    const remotePublication = await microphone(remote);
    assert(remotePublication.trackSid, 'Edge microphone did not publish after Origin command');
    await permission(host, remote, 'microphone', false);
    await settled(host, remote, { microphone: false });
    await until('Origin revocation removes real Edge microphone', () => !remote.localParticipant.trackPublications.has(remotePublication.trackSid));
    await event('origin-edge-shared-authority-hands-and-real-publication', { epoch });

    await permission(host, guest, 'microphone', false);
    await permission(host, guest, 'camera', true);
    await permission(host, guest, 'screen', true);
    await settled(host, guest, { microphone: false, camera: true, screen: true });
    await guest.smoke.control.command('set_hand', { raised: true });
    let sid = guest.localParticipant.sid;
    const reconnects = guest.smoke.reconnects;
    await guest.simulateScenario('signal-reconnect');
    await until('same-session resume completes', () => guest.smoke.reconnects > reconnects, 20000);
    const resumed = await sync(guest);
    assert(guest.localParticipant.sid === sid && resumed.epoch === epoch && resumed.participation.self.hand_raised, 'Signal resume lost session or hand');
    await settled(host, guest, { microphone: false, camera: true, screen: true });
    await event('signal-resume-preserves-hand-and-permissions');

    const fullReconnects = guest.smoke.reconnects;
    await guest.simulateScenario('full-reconnect');
    await until('full transport reconnect completes', () => guest.smoke.reconnects > fullReconnects, 25000);
    const rebuilt = await sync(guest);
    assert(rebuilt.epoch === epoch && rebuilt.participation.self.hand_raised, 'SDK full reconnect lost authority state');
    await settled(host, guest, { microphone: false, camera: true, screen: true });
    if (guest.localParticipant.sid !== sid) {
      await host.smoke.control.command('set_permission', { user_id: 'guest', participant_sid: sid, source: 'microphone', allowed: true }, 'stale_session');
    }
    sid = guest.localParticipant.sid;
    await event('full-reconnect-preserves-state-and-retires-old-SID');

    const staleCredentials = guest.smoke.credentials;
    await guest.disconnect();
    guest = await join('guest');
    assert(guest.localParticipant.sid !== sid, 'Manual admission did not create a new SID');
    assert(!(await sync(guest)).participation.self.hand_raised, 'New manual SID retained raised hand');
    await settled(host, guest, { microphone: false, camera: false, screen: false });
    await host.smoke.control.command('set_permission', { user_id: 'guest', participant_sid: sid, source: 'microphone', allowed: true }, 'stale_session');
    let staleConnected = false;
    try { await join('guest', false, staleCredentials); staleConnected = true; } catch { /* The real admission fixture denies the superseded join. */ }
    assert(!staleConnected, 'Superseded join replaced current session');
    assert((await sync(guest)).participation.self.user_id === 'guest', 'Stale join disrupted current session');
    await event('manual-new-SID-resets-true-preserves-false-and-fences-stale-session');

    await guest.disconnect();
    await host.disconnect();
    await until('Edge receives departures without requesting sync', () =>
      remote.smoke.control.states.at(-1)?.participation?.roster.join(',') === 'remote');
    // Cross the normal upstream idle-room sweep with short private SFU timeouts.
    // Keep checking actual snapshots and ListRooms, not merely sleeping.
    const keepAliveUntil = performance.now() + 12000;
    while (performance.now() < keepAliveUntil) {
      const state = await sync(remote);
      assert(state.epoch === epoch && state.participation.self.hand_raised, 'Origin lost authority while Edge participant remained');
      assert((await post('room-exists')).exists, 'Remote participants failed to keep actual Origin room alive');
      await delay(500);
    }
    host = await join('host');
    assert((await sync(host)).epoch === epoch, 'Origin local rejoin created competing authority');
    await until('Edge receives trackless Origin rejoin', () =>
      remote.smoke.control.states.at(-1)?.participation?.roster.join(',') === 'host,remote');
    await event('remote-only-participant-keeps-origin-room-alive');
    await host.disconnect();
    await remote.disconnect();
    await until('actual Origin room deletion after all participants leave', async () => !(await post('room-exists')).exists, 25000);
    host = await join('host');
    guest = await join('guest');
    const reset = await sync(host);
    assert(reset.epoch !== epoch, 'Deleted room reused old authority epoch');
    assert(reset.participation.count === 2 && reset.participation.raised_hands.length === 0, 'New room retained old presence or raised hands');
    await settled(host, guest, { microphone: true, camera: false, screen: false });
    await event('all-leave-deletes-room-and-resets-authority', { previousEpoch: epoch, epoch: reset.epoch });
    for (const room of rooms) assert(room.smoke.control.errors.length === 0, room.smoke.control.errors.join('\\n'));
    outcome = { ok: true };
  } catch (error) {
    outcome = { ok: false, stage, error: error.stack || String(error), diagnostics: rooms.map((room) => ({
      identity: room.smoke.identity, sid: room.localParticipant.sid, states: room.smoke.control.states.slice(-3), errors: room.smoke.control.errors,
    })) };
  } finally {
    for (const room of rooms) { try { await room.disconnect(); } catch { /* Release other test transports too. */ } }
    for (const { oscillator, track } of media) { oscillator.stop(); track.stop(); }
    if (context) await context.close();
  }
  if (outcome.ok && window.smokeMode === 'all') {
    const script = document.createElement('script');
    script.src = 'audio.js';
    script.onerror = () => { void post('done', { ok: false, stage: 'loading-native-audio', error: 'Could not load audio.js' }); };
    document.body.append(script);
  } else await post('done', outcome);
})();
