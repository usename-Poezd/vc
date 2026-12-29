/* global LivekitClient */
(async () => {
  'use strict';
  const { Room, RoomEvent } = LivekitClient;
  const members = [[], []];
  let stage = 'initial-roots';
  const assert = (ok, reason) => { if (!ok) throw new Error(reason); };
  async function post(path, body) {
    const response = await fetch(path, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    const value = await response.json();
    if (!response.ok) throw new Error(value.error || `HTTP ${response.status}`);
    return value;
  }
  async function until(description, predicate) {
    const deadline = performance.now() + 12000;
    while (performance.now() < deadline) {
      if (predicate()) return;
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    throw new Error(`Timed out: ${description}`);
  }
  async function join(room, resource) {
    const credentials = await post('mesh-join', { room, resource });
    const connection = new Room({ singlePeerConnection: true });
    const member = { connection, control: window.smokeControl(connection), identity: credentials.identity, interrupted: false };
    members[room].push(member);
    for (const event of [RoomEvent.Reconnecting, RoomEvent.Disconnected]) connection.on(event, () => { member.interrupted = true; });
    await connection.connect(credentials.wsURL, credentials.token, { autoSubscribe: false });
    member.sid = connection.localParticipant.sid;
    member.control.sync();
    await until(`control ${member.identity}`, () => member.control.ready && member.control.participation);
  }
  async function converged() {
    for (const group of members) {
      const expected = group.map((member) => member.identity).sort().join(',');
      await until(`roster ${expected}`, () => group.every((member) => member.control.participation?.roster.join(',') === expected));
      for (const member of group) {
        assert(!member.interrupted && member.connection.localParticipant.sid === member.sid, `Unexpected reconnect ${member.identity}`);
        assert(!member.control.failures.length && !member.control.errors.length, `Control error ${member.identity}`);
      }
    }
  }
  let outcome;
  try {
    await Promise.all([join(0, 0), join(1, 1)]);
    stage = 'reciprocal-child-links';
    await Promise.all([join(0, 1), join(1, 0)]);
    await converged();
    stage = 'third-resource-hot-add';
    await Promise.all([join(0, 2), join(1, 2)]);
    await converged();
    stage = 'independent-bridge-sessions';
    for (const group of members) {
      const actor = group[2];
      await actor.control.command('set_hand', { raised: true });
      await until(`hand ${actor.identity}`, () => group.every((member) => member.control.participation?.raised_hands.some((hand) => hand.user_id === actor.identity)));
    }
    await converged();
    await post('event', { stage, rooms: members.map((group) => group.map((member) => member.identity)), reconnects: members.flat().filter((member) => member.interrupted).length });
    outcome = { ok: true };
  } catch (error) { outcome = { ok: false, stage, error: error.message }; }
  finally { await Promise.allSettled(members.flat().map((member) => member.connection.disconnect())); }
  await post('done', outcome);
})();
