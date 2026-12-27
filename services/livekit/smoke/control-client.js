/* global LivekitClient */
'use strict';
// Actual reliable LiveKit DataChannel traffic; never HTTP/NATS control commands.
window.smokeControl = (room) => {
  const pending = new Map();
  const states = [];
  const errors = [];
  let sequence = 0;
  room.on(LivekitClient.RoomEvent.DataReceived, (bytes, participant, kind, topic) => {
    if (topic === 'vks.control.request.v1') { errors.push('Server forwarded a reserved client control request'); return; }
    if (topic !== 'vks.control.state.v1') return;
    try {
      if (kind !== 0 || (participant && participant.identity !== 'vks:control')) throw new Error('Untrusted control snapshot');
      const state = JSON.parse(new TextDecoder().decode(bytes));
      if (state.version !== 1) throw new Error('Invalid control version');
      const previous = states.at(-1);
      if (previous?.epoch === state.epoch && state.revision < previous.revision) throw new Error('Control revision regressed');
      if (state.participation && (!state.epoch || !Number.isInteger(state.revision))) throw new Error('Invalid control authority revision');
      states.push(state);
      pending.get(state.request_id)?.(state);
    } catch (error) { errors.push(error.message); }
  });
  return {
    states, errors,
    async command(action, fields = {}, expectedError = undefined) {
      const request_id = `smoke-${++sequence}`;
      const response = new Promise((resolve, reject) => {
        const timer = setTimeout(() => { pending.delete(request_id); reject(new Error(`Control ${action} timed out`)); }, 10000);
        pending.set(request_id, (state) => { clearTimeout(timer); pending.delete(request_id); resolve(state); });
      });
      try {
        await room.localParticipant.publishData(new TextEncoder().encode(JSON.stringify({ version: 1, request_id, action, ...fields })),
          { reliable: true, topic: 'vks.control.request.v1' });
      } catch (error) {
        // Observe the response promise even when the SDK rejects the send.
        pending.get(request_id)?.({ error: 'send_failed' });
        await response;
        throw error;
      }
      const state = await response;
      if (state.error !== expectedError) throw new Error(`Control ${action}: expected ${expectedError || 'success'}, got ${JSON.stringify(state)}`);
      if (errors.length) throw new Error(errors.join('\n'));
      return state;
    },
  };
};
