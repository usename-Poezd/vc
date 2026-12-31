/* global LivekitClient */
(async () => {
  'use strict';
  const { Room, RoomEvent, LocalAudioTrack, Track } = LivekitClient;
  const rooms = [];
  const peerConnections = [];
  const probes = new Map();
  const fatal = [];
  let owner;
  let context;
  let stage = 'initializing';
  const post = async (path, body) => {
    const response = await fetch(path, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    const value = await response.json();
    if (!response.ok) throw new Error(value.error || `HTTP ${response.status}`);
    return value;
  };
  const assert = (condition, message) => { if (!condition) throw new Error(message); };
  const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  async function until(description, predicate, timeout = 10000) {
    const deadline = performance.now() + timeout;
    while (performance.now() < deadline) {
      if (fatal.length) throw new Error(fatal.join('\n'));
      const value = await predicate();
      if (value) return value;
      await delay(80);
    }
    throw new Error(`Timed out: ${description}`);
  }
  async function event(name, detail = {}) {
    stage = name;
    document.querySelector('#status').textContent = name;
    await post('event', { stage: name, ...detail });
  }

  // Instrument actual browser transports, not SDK mocks. This also sees empty
  // receivers before Chromium emits ontrack/SDK TrackSubscribed after first RTP.
  const NativePC = window.RTCPeerConnection;
  window.RTCPeerConnection = new Proxy(NativePC, {
    construct(target, args) {
      const pc = new target(...args);
      const record = { pc, owner, offers: 0 };
      peerConnections.push(record);
      const setLocal = pc.setLocalDescription.bind(pc);
      pc.setLocalDescription = async (description) => {
        await setLocal(description);
        if (pc.localDescription?.type === 'offer') record.offers++;
      };
      const setRemote = pc.setRemoteDescription.bind(pc);
      pc.setRemoteDescription = async (description) => {
        if (description.type === 'offer') record.offers++;
        return setRemote(description);
      };
      return pc;
    },
  });
  function connections(room) {
    return peerConnections.filter((record) => record.owner === room && record.pc.signalingState !== 'closed');
  }
  function publisher(room) { return room.remoteParticipants.get('audio:slots'); }
  function slots(room) {
    const participant = publisher(room);
    return participant ? [...participant.audioTrackPublications.values()].sort((a, b) => a.trackName.localeCompare(b.trackName)) : [];
  }
  function subscribeSlots(room) {
    for (const publication of slots(room)) {
      if (room.smoke.requestedSlots.has(publication)) continue;
      room.smoke.requestedSlots.add(publication);
      publication.setSubscribed(true);
    }
  }
  async function join(identity) {
    const credentials = await post('token', { identity });
    const room = new Room({ adaptiveStream: false, dynacast: false, singlePeerConnection: true });
    room.smoke = { identity, credentials, maps: [], subscribed: [], unsubscribed: [], elements: new Map(),
      requestedSlots: new WeakSet(), reconnected: 0 };
    room.smoke.control = window.smokeControl(room);
    rooms.push(room);
    room.on(RoomEvent.TrackSubscribed, (track, publication, participant) => {
      room.smoke.subscribed.push({ sid: publication.trackSid, owner: participant.identity });
      if (participant.identity !== 'audio:slots') {
        fatal.push(`${identity}: original/foreign track subscribed: ${participant.identity}/${publication.trackSid}`);
      } else {
        if (!room.smoke.elements.has(publication.trackSid)) {
          const element = track.attach();
          element.muted = true; // Analysis below uses the real decoded receiver, never the speakers.
          document.body.append(element);
          room.smoke.elements.set(publication.trackSid, element);
        }
      }
    });
    room.on(RoomEvent.TrackUnsubscribed, (_track, publication) => room.smoke.unsubscribed.push(publication.trackSid));
    room.on(RoomEvent.TrackPublished, (_publication, participant) => {
      if (participant.identity === 'audio:slots') subscribeSlots(room);
    });
    room.on(RoomEvent.Reconnected, () => { room.smoke.reconnected++; subscribeSlots(room); });
    room.on(RoomEvent.DataReceived, (bytes, participant, kind, topic) => {
      if (topic !== 'audio.slots') return;
      try {
        assert(participant?.identity === 'audio:slots', `${identity}: untrusted map sender`);
        assert(kind === 0, `${identity}: unreliable slot map`);
        const map = JSON.parse(new TextDecoder().decode(bytes));
        assert(Array.isArray(map.sources) && map.sources.length === 5, `${identity}: invalid map length`);
        assert(map.sources.every((source) => typeof source === 'string'), `${identity}: invalid map value`);
        const nonempty = map.sources.filter(Boolean);
        assert(!nonempty.includes(identity), `${identity}: self in map`);
        assert(new Set(nonempty).size === nonempty.length, `${identity}: duplicate map author`);
        assert(nonempty.every((source) => source === 'alice' || source === 'bob'), `${identity}: unexpected map author`);
        room.smoke.maps.push({ at: Date.now(), sources: map.sources });
      } catch (error) { fatal.push(error.message); }
    });
    owner = room;
    await room.connect(credentials.wsURL, credentials.token, { autoSubscribe: false });
    room.smoke.control.sync();
    await until(`готовность управления ${identity}`, () => room.smoke.control.ready && room.smoke.control.participation);
    subscribeSlots(room);
    return room;
  }
  async function tone(room, frequency) {
    const oscillator = context.createOscillator();
    oscillator.frequency.value = frequency;
    const gain = context.createGain();
    gain.gain.value = 0.25;
    const destination = context.createMediaStreamDestination();
    oscillator.connect(gain).connect(destination);
    oscillator.start();
    const track = new LocalAudioTrack(destination.stream.getAudioTracks()[0], undefined, true);
    await track.mute();
    const publication = await room.localParticipant.publishTrack(track, {
      source: Track.Source.Microphone, name: `microphone-${frequency}`, red: false, dtx: false,
      audioPreset: { maxBitrate: 64000 },
    });
    return { track, publication, oscillator };
  }
  function probe(track) {
    if (!probes.has(track)) {
      const source = context.createMediaStreamSource(new MediaStream([track]));
      const analyser = context.createAnalyser();
      analyser.fftSize = 8192;
      analyser.smoothingTimeConstant = 0;
      const silent = context.createGain();
      silent.gain.value = 0;
      source.connect(analyser).connect(silent).connect(context.destination);
      probes.set(track, { analyser, source, silent,
        time: new Float32Array(analyser.fftSize), spectrum: new Float32Array(analyser.frequencyBinCount) });
    }
    const { analyser, time, spectrum } = probes.get(track);
    analyser.getFloatTimeDomainData(time);
    analyser.getFloatFrequencyData(spectrum);
    let energy = 0;
    for (const sample of time) energy += sample * sample;
    let peak = 1;
    for (let bin = 2; bin < spectrum.length; bin++) if (spectrum[bin] > spectrum[peak]) peak = bin;
    return { rms: Math.sqrt(energy / time.length), frequency: peak * context.sampleRate / analyser.fftSize, peakDB: spectrum[peak] };
  }
  async function snapshot(room) {
    const publications = slots(room);
    const transports = [];
    for (const record of connections(room)) {
      const stats = await record.pc.getStats();
      const inbound = [...stats.values()].filter((report) => report.type === 'inbound-rtp' && (report.kind || report.mediaType) === 'audio');
      const tracks = [];
      for (const transceiver of record.pc.getTransceivers()) {
        const receiver = transceiver.receiver;
        if (receiver.track.kind !== 'audio' || transceiver.stopped ||
          !['recvonly', 'sendrecv'].includes(transceiver.currentDirection)) continue;
        const sid = publications.find((publication) => publication.track?.mediaStreamTrack === receiver.track || publication.trackSid === receiver.track.id)?.trackSid;
        const report = inbound.find((item) => item.trackIdentifier === receiver.track.id || String(item.mid) === String(transceiver.mid));
        const codec = report?.codecId ? stats.get(report.codecId) : undefined;
        tracks.push({ sid, id: receiver.track.id, mid: transceiver.mid, direction: transceiver.currentDirection,
          ssrc: report?.ssrc, packets: report?.packetsReceived || 0, bytes: report?.bytesReceived || 0,
          codec: codec?.mimeType, clockRate: codec?.clockRate, ...probe(receiver.track) });
      }
      transports.push({ offers: record.offers, sdp: record.pc.remoteDescription?.sdp || '', tracks });
    }
    return { participantSID: room.localParticipant.sid, publisherSID: publisher(room)?.sid,
      publications: publications.map((publication) => ({ name: publication.trackName, sid: publication.trackSid })),
      maps: room.smoke.maps.slice(-3), transports,
      subscribed: room.smoke.subscribed, unsubscribed: room.smoke.unsubscribed };
  }
  function audioTracks(state) { return state.transports.flatMap((transport) => transport.tracks); }
  function offerCount(state) { return state.transports.reduce((sum, transport) => sum + transport.offers, 0); }
  function validateSlots(state) {
    assert(state.publications.length === 5, 'Expected exactly five personal publications');
    assert(state.publications.every((publication, index) => publication.name === `slot:${index}`), 'Slot names do not match slot:0..4');
    assert(new Set(state.publications.map((publication) => publication.sid)).size === 5, 'Duplicate slot SID');
    const tracks = audioTracks(state);
    assert(tracks.length === 5, `Expected five negotiated audio receivers, got ${tracks.length}`);
    for (const publication of state.publications) {
      const section = state.transports.flatMap((transport) => transport.sdp.split(/(?=m=)/)).find((part) =>
        part.startsWith('m=audio ') && part.includes(publication.sid));
      assert(section, `Missing SDP/MSID for ${publication.name}/${publication.sid}`);
      assert(/a=rtpmap:\d+ opus\/48000(?:\/2)?\r?\n/i.test(section), `${publication.name}: not Opus/48000`);
      assert(section.includes(state.publisherSID), `${publication.name}: SDP stream not bound to virtual publisher SID`);
      assert(/a=ssrc:\d+ /.test(section), `${publication.name}: missing negotiated SSRC`);
    }
  }
  async function readySlots(room) {
    return until('five slot descriptions, SDP and empty receivers', async () => {
      subscribeSlots(room);
      const state = await snapshot(room);
      if (state.publications.length !== 5 || audioTracks(state).length !== 5) return false;
      validateSlots(state);
      return state;
    });
  }
  async function audible(room, author, frequency, expectedSlot) {
    return until(`decoded ${author}/${frequency}Hz and matching slot map`, async () => {
      const state = await snapshot(room);
      const map = state.maps.at(-1)?.sources;
      if (!map || map.filter(Boolean).length !== 1 || !map.includes(author)) return false;
      const index = map.indexOf(author);
      if (expectedSlot !== undefined) assert(index === expectedSlot, `Author moved slot ${expectedSlot} -> ${index}`);
      const sid = state.publications[index]?.sid;
      const track = audioTracks(state).find((candidate) => candidate.sid === sid);
      if (!track || track.packets < 5 || track.rms < 0.02 || Math.abs(track.frequency - frequency) > 15) return false;
      assert(track.codec?.toLowerCase() === 'audio/opus' && track.clockRate === 48000, 'Decoded slot is not Opus/48000');
      assert(Number.isInteger(track.ssrc) && track.ssrc > 0, 'Missing received SSRC');
      assert(room.smoke.subscribed.some((item) => item.sid === sid && item.owner === 'audio:slots'), 'SDK failed to associate active RTP with slot publication');
      assert(audioTracks(state).filter((candidate) => candidate.rms > 0.01).length === 1, 'Multiple audible slots for one source');
      return { state, slot: index, sid, track };
    });
  }
  async function noMedia(room, milliseconds = 1200) {
    const before = await snapshot(room);
    const beforeBytes = audioTracks(before).reduce((sum, track) => sum + track.bytes, 0);
    await delay(milliseconds);
    const after = await snapshot(room);
    const afterBytes = audioTracks(after).reduce((sum, track) => sum + track.bytes, 0);
    assert(beforeBytes === afterBytes, `${room.smoke.identity}: unauthorized RTP received (${beforeBytes} -> ${afterBytes})`);
    assert(audioTracks(after).every((track) => track.rms < 0.001), `${room.smoke.identity}: unauthorized decoded audio`);
    return after;
  }
  function stable(baseline, next, baselineElements, room) {
    assert(JSON.stringify(baseline.publications) === JSON.stringify(next.publications), 'Speaker switch changed track SID/name');
    assert(baseline.publisherSID === next.publisherSID, 'Speaker switch changed virtual publisher SID');
    assert(offerCount(baseline) === offerCount(next), 'Speaker switch renegotiated SDP');
    assert(JSON.stringify(audioTracks(baseline).map((track) => [track.mid, track.id])) ===
      JSON.stringify(audioTracks(next).map((track) => [track.mid, track.id])), 'Speaker switch replaced receiver');
    assert(next.unsubscribed.length === 0, 'Speaker switch unsubscribed a slot');
    assert(next.subscribed.length === baseline.subscribed.length, 'Speaker switch resubscribed a slot');
    for (const [sid, element] of baselineElements) assert(room.smoke.elements.get(sid) === element, 'Speaker switch replaced audio element');
  }
  function summarize(state) {
    return { ...state, transports: state.transports.map(({ sdp, ...transport }) => ({ ...transport,
      sdp: sdp.split('\r\n').filter((line) => /^(m=|a=(mid:|msid:|ssrc:|rtpmap:|sendonly|recvonly|sendrecv))/.test(line)).join('\n') })) };
  }

  let outcome;
  try {
    context = new AudioContext({ sampleRate: 48000 });
    await context.resume();
    assert(context.state === 'running', 'AudioContext suspended; enable Chromium autoplay');
    const alice = await join('alice');
    const bob = await join('bob');
    const a = await tone(alice, 440);
    const b = await tone(bob, 880);
    const listener = await join('listener');
    const empty = await readySlots(listener);
    assert(audioTracks(empty).every((track) => track.bytes === 0), 'Empty slots received RTP before a microphone was enabled');
    await event('five-empty-slots-without-TrackSubscribed', { state: summarize(empty) });

    const intruder = await join('intruder');
    const foreign = await readySlots(intruder);
    const foreignSIDs = new Set(foreign.publications.map((publication) => publication.sid));
    assert(empty.publications.every((publication) => !foreignSIDs.has(publication.sid)), 'Personal slot SIDs shared across listeners');
    // Raw SDK signal request deliberately bypasses its publication lookup. This
    // is an adversarial client, not just autoSubscribe:false on a polite client.
    await intruder.engine.client.sendUpdateSubscription({ trackSids: empty.publications.map((publication) => publication.sid), participantTracks: [], subscribe: true });
    await event('foreign-personal-slot-SIDs-requested');
    await a.track.unmute();
    let active = await audible(listener, 'alice', 440);
    const slot = active.slot;
    const baseline = active.state;
    // Copy event arrays: later SDK events must not mutate our baseline.
    baseline.subscribed = [...baseline.subscribed];
    baseline.unsubscribed = [...baseline.unsubscribed];
    const baselineElements = new Map(listener.smoke.elements);
    const outputSSRC = active.track.ssrc;
    const intruderWhileAuthorized = await snapshot(intruder);
    validateSlots(intruderWhileAuthorized);
    assert(intruderWhileAuthorized.transports.every((transport) => empty.publications.every((publication) => !transport.sdp.includes(publication.sid))), 'Foreign personal SID reached intruder SDP');
    await event('A-440Hz', { slot, state: summarize(active.state) });
    await a.track.mute();
    await b.track.unmute();
    active = await audible(listener, 'bob', 880, slot);
    stable(baseline, active.state, baselineElements, listener);
    assert(active.track.ssrc === outputSSRC, 'A -> B changed output SSRC');
    await event('B-880Hz-stable-SID-SSRC', { slot, state: summarize(active.state) });
    await b.track.mute();
    await a.track.unmute();
    active = await audible(listener, 'alice', 440, slot);
    stable(baseline, active.state, baselineElements, listener);
    assert(active.track.ssrc === outputSSRC, 'B -> A changed output SSRC');
    await event('A-440Hz-again-no-resubscribe', { slot, state: summarize(active.state) });

    // Explicit ordinary-microphone subscriptions must be refused server-side.
    for (const room of [listener, intruder]) {
      for (const participant of room.remoteParticipants.values()) {
        if (participant.identity === 'audio:slots') continue;
        for (const publication of participant.audioTrackPublications.values()) publication.setSubscribed(true);
      }
    }
    // Every admitted listener receives personal slots without a lease.
    await readySlots(alice);
    const steadyStart = Date.now();
    const steadyMapCount = listener.smoke.maps.length;
    await delay(4300);
    assert(alice.smoke.maps.some((map) => map.sources.every((source) => source === '')), 'No empty self-excluding map for Alice');
    const periodic = listener.smoke.maps.slice(steadyMapCount);
    assert(periodic.length >= 2 && periodic.every((map) => map.sources[slot] === 'alice'), 'No periodic reliable map refresh during steady RTP');
    const heartbeatTimes = [steadyStart, ...periodic.map((map) => map.at), Date.now()];
    assert(heartbeatTimes.slice(1).every((at, index) => at - heartbeatTimes[index] < 3000), 'Reliable slot-map heartbeat exceeds 2s plus scheduling tolerance');
    await noMedia(alice);
    validateSlots(await snapshot(listener));
    validateSlots(await snapshot(intruder));
    assert(fatal.length === 0, fatal.join('\n'));
    await event('original-microphones-denied-self-excluded-periodic-map');

    const publication = slots(listener)[slot];
    publication.setSubscribed(false);
    await delay(400);
    await noMedia(listener, 650);
    publication.setSubscribed(true);
    active = await audible(listener, 'alice', 440, slot);
    assert(active.track.ssrc === outputSSRC, 'Resubscribe changed SSRC');
    await event('explicit-unsubscribe-and-resubscribe');

    // Same-session signaling resume must keep the actual five receivers.
    const beforeResume = await snapshot(listener);
    const resumeEvents = listener.smoke.reconnected;
    const mapsBeforeResume = listener.smoke.maps.length;
    owner = listener;
    await listener.simulateScenario('signal-reconnect');
    await until('signal resume event', () => listener.smoke.reconnected > resumeEvents, 20000);
    await until('fresh map after resume', () => listener.smoke.maps.length > mapsBeforeResume);
    const resumed = await audible(listener, 'alice', 440, slot);
    assert(resumed.state.participantSID === beforeResume.participantSID, 'Resume changed participant SID');
    assert(JSON.stringify(resumed.state.publications) === JSON.stringify(beforeResume.publications), 'Resume duplicated/replaced slot publications');
    assert(JSON.stringify(audioTracks(resumed.state).map((track) => [track.id, track.ssrc])) ===
      JSON.stringify(audioTracks(beforeResume).map((track) => [track.id, track.ssrc])), 'Resume replaced slots/SSRCs');
    await event('signal-resume', { state: summarize(resumed.state) });

    // Same-session replacement uses the exact old-transport cleanup barrier.
    const previousSID = listener.localParticipant.sid;
    const reconnectEvents = listener.smoke.reconnected;
    const mapsBeforeFullReconnect = listener.smoke.maps.length;
    owner = listener;
    const replacing = listener.simulateScenario('full-reconnect');
    await post('close', { identity: 'listener' });
    await replacing;
    await until('full reconnect event', () => listener.smoke.reconnected > reconnectEvents, 25000);
    await until('готовность управления после полного reconnect', () =>
      listener.smoke.control.ready && listener.smoke.control.participation);
    await readySlots(listener);
    await until('fresh map after full reconnect', () => listener.smoke.maps.length > mapsBeforeFullReconnect);
    const rebuilt = await audible(listener, 'alice', 440);
    assert(audioTracks(rebuilt.state).length === 5, 'Full reconnect duplicated five receivers');
    for (const participant of listener.remoteParticipants.values()) {
      if (participant.identity === 'audio:slots') continue;
      assert([...participant.audioTrackPublications.values()].every((publication) => !publication.isSubscribed), 'Reconnect restored forbidden original subscription');
    }
    await event('full-reconnect-current-SID', { previousSID, state: summarize(rebuilt.state) });

    // Listening is continuous without grant or renewal commands.
    const uninterrupted = await audible(listener, 'alice', 440);
    const isolated = await audible(intruder, 'alice', 440);
    assert(audioTracks(isolated.state).length === 5, 'Foreign SID request created a receiver');
    assert(isolated.state.publications.every((publication) => foreignSIDs.has(publication.sid)), 'Foreign SID entered own publication set');
    assert(JSON.stringify(uninterrupted.state.publications) === JSON.stringify(rebuilt.state.publications), 'Lease-free listening replaced slots');
    await event('room-owned-decoded-audio-persists', { state: summarize(uninterrupted.state), intruder: summarize(isolated.state) });
    assert(fatal.length === 0, fatal.join('\n'));
    outcome = { ok: true };
  } catch (error) {
    const diagnostics = [];
    for (const room of rooms) {
      try { diagnostics.push({ identity: room.smoke.identity, state: summarize(await snapshot(room)) }); }
      catch (snapshotError) { diagnostics.push({ identity: room.smoke.identity, error: snapshotError.message }); }
    }
    outcome = { ok: false, stage, error: error.stack || String(error), fatal, diagnostics };
  } finally {
    for (const room of rooms) { try { await room.disconnect(); } catch { /* Continue releasing the other test sessions. */ } }
    for (const { source, analyser, silent } of probes.values()) { source.disconnect(); analyser.disconnect(); silent.disconnect(); }
    if (context) await context.close();
    await post('done', outcome);
  }
})();
