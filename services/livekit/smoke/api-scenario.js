/* global LivekitClient */
(async () => {
  'use strict';
  const { Room, RoomEvent, LocalAudioTrack, Track } = LivekitClient;
  const rooms = [];
  let context;
  let oscillator;
  let track;
  let stage = 'api-join';
  let sockets = 0;
  const NativeWebSocket = window.WebSocket;
  window.WebSocket = new Proxy(NativeWebSocket, { construct(target, args) { sockets++; return Reflect.construct(target, args); } });
  const now = () => performance.timeOrigin + performance.now();
  const assert = (value, message) => { if (!value) throw new Error(message); };
  const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  async function post(path, body = {}) {
    const response = await fetch(path, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    const value = await response.json();
    if (!response.ok) throw new Error(value.error || `HTTP ${response.status}`);
    return value;
  }
  async function until(description, predicate, timeout = 10000) {
    const deadline = performance.now() + timeout;
    while (performance.now() < deadline) {
      for (const room of rooms) assert(!room.smoke.control.failures.length, 'Invalid control delivery');
      if (await predicate()) return;
      await delay(25);
    }
    throw new Error(`Timed out: ${description}`);
  }
  const metric = (name, started) => post('event', { metric: name, duration_ms: now() - started });
  const micAllowed = (room) => !!room.localParticipant.permissions?.canPublish &&
    !!room.localParticipant.permissions.canPublishSources?.includes(Track.sourceToProto(Track.Source.Microphone));
  async function join(identity) {
    const credentials = await post('token', { identity });
    const started = credentials.joinStartedAt;
    const room = new Room({ singlePeerConnection: true });
    room.smoke = { credentials, control: window.smokeControl(room), reconnects: 0 };
    room.on(RoomEvent.Reconnected, () => { room.smoke.reconnects++; });
    rooms.push(room);
    const before = sockets;
    await room.connect(credentials.wsURL, credentials.token, { autoSubscribe: false });
    await metric('join_to_sdk_connected_ms', started);
    room.smoke.control.sync();
    await until('first effective rights', () => room.smoke.control.ready && room.smoke.control.participation && micAllowed(room));
    await metric('join_to_control_ready_and_effective_microphone_ms', started);
    await post('event', { stage: 'join_observed', node_id: credentials.nodeID, signaling_websockets: sockets - before });
    const snapshot = await post('inspect', { nodeID: credentials.nodeID });
    if (snapshot.available) {
      assert(snapshot.participants.some((p) => p.sid === room.localParticipant.sid && p.state === 'active'), 'SDK/control ready without matching local ACTIVE transport');
      await metric('join_to_inspected_active_ms', started);
    }
    return room;
  }
  async function denied(credentials) {
    const attempt = new Room({ singlePeerConnection: true });
    let rejected = false;
    try { await attempt.connect(credentials.wsURL, credentials.token, { autoSubscribe: false }); }
    catch { rejected = true; }
    finally { await attempt.disconnect(); }
    assert(rejected, 'Revoked token opened signaling');
  }
  let outcome;
  try {
    const host = await join('host');
    let guest = await join('guest');
    if (window.smokeMode === 'metrics') {
      stage = 'five-join-metrics';
      const guests = [guest];
      for (const identity of ['guest2', 'guest3', 'guest4']) guests.push(await join(identity));
      for (const target of guests) {
        const revoking = now();
        await host.smoke.control.command('set_permission', {
          user_id: target.localParticipant.identity, participant_sid: target.localParticipant.sid, source: 'microphone', allowed: false,
        });
        await until('SDK grant revoke', () => !micAllowed(target));
        await metric('permission_command_to_sdk_grant_revoked_ms', revoking);
      }
      await post('event', { stage, signaling_websockets: sockets });
      outcome = { ok: true };
    } else {
    const hostControl = host.smoke.control;
    const permission = (allowed) => hostControl.command('set_permission', {
      user_id: guest.localParticipant.identity, participant_sid: guest.localParticipant.sid, source: 'microphone', allowed,
    });
    stage = 'publish-and-revoke';
    context = new AudioContext(); await context.resume();
    oscillator = context.createOscillator();
    const destination = context.createMediaStreamDestination();
    oscillator.connect(destination); oscillator.start();
    track = new LocalAudioTrack(destination.stream.getAudioTracks()[0], undefined, true);
    const publication = await guest.localParticipant.publishTrack(track, { source: Track.Source.Microphone });
    const revoking = now();
    await permission(false);
    await until('actual publication revoked', () => !micAllowed(guest) && !guest.localParticipant.trackPublications.has(publication.trackSid));
    await metric('permission_command_to_sdk_publication_revoked_ms', revoking);
    const old = guest.smoke.credentials;
    stage = 'manual-replacement';
    // New POST join alone must not replace the live transport; the following
    // Upgrade performs serialized replacement and waits the exact close barrier.
    const replacement = await post('token', { identity: 'guest' });
    assert(guest.state === 'connected', 'Candidate issuance displaced the current transport');
    const next = new Room({ singlePeerConnection: true });
    next.smoke = { credentials: replacement, control: window.smokeControl(next), reconnects: 0 };
    next.on(RoomEvent.Reconnected, () => { next.smoke.reconnects++; });
    rooms.push(next);
    const replaceStarted = now();
    await next.connect(replacement.wsURL, replacement.token, { autoSubscribe: false });
    next.smoke.control.sync();
    await until('replacement effective rights', () => next.smoke.control.ready && next.smoke.control.participation && !micAllowed(next));
    await metric('manual_replacement_upgrade_to_control_ready_ms', replaceStarted);
    guest = next;
    assert(!micAllowed(guest), 'Explicit microphone ban was lost on manual join');
    await denied(old);
    stage = 'resume-and-full-reconnect';
    let reconnects = guest.smoke.reconnects;
    const sid = guest.localParticipant.sid;
    await guest.simulateScenario('signal-reconnect');
    await until('resume', () => guest.smoke.reconnects > reconnects && guest.smoke.control.ready, 15000);
    assert(guest.localParticipant.sid === sid && !micAllowed(guest), 'Resume changed SID or reopened microphone');
    reconnects = guest.smoke.reconnects;
    await guest.simulateScenario('full-reconnect');
    await until('full reconnect', () => guest.smoke.reconnects > reconnects && guest.smoke.control.ready, 20000);
    assert(!micAllowed(guest), 'Full reconnect reopened microphone');
    stage = 'end';
    const ending = now();
    await post('end');
    await until('end publication grants', () => rooms.filter((room) => room.state === 'connected').every((room) => !room.localParticipant.permissions?.canPublish));
    await metric('end_request_to_sdk_publication_revoked_ms', ending);
    assert(host.state === 'connected' && guest.state === 'connected', 'End interrupted listening');
    await denied(guest.smoke.credentials);
    await post('event', { stage: 'completed', signaling_websockets: sockets });
    outcome = { ok: true };
    }
  } catch (error) {
    outcome = { ok: false, stage, error: error.message, signaling_websockets: sockets };
  } finally {
    for (const room of rooms) { try { await room.disconnect(); } catch { /* Release other test transports. */ } }
    track?.stop(); oscillator?.stop();
    if (context) await context.close();
  }
  await post('done', outcome);
})();
