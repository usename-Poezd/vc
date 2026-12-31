import { RoomControl, requestTopic, stateTopic, serverIdentity } from '../../web/src/room-control.ts';

// The production parser/state machine consumes actual reliable SDK packets.
window.smokeControl = (room) => {
  const states = [];
  const errors = [];
  const failures = [];
  const control = new RoomControl(
    (bytes) => room.localParticipant.publishData(bytes, { reliable: true, topic: requestTopic }),
    () => {
      if (control.participation) states.push({ participation: structuredClone(control.participation), ready: control.ready });
    },
    (error) => errors.push(error.code),
  );
  room.on(LivekitClient.RoomEvent.DataReceived, (bytes, participant, kind, topic) => {
    if (topic === requestTopic) { failures.push('Сервер переслал зарезервированный запрос'); return; }
    if (topic !== stateTopic) return;
    if (kind !== 0 || (participant && participant.identity !== serverIdentity)) {
      failures.push('Недоверенный отправитель управления'); return;
    }
    control.receive(bytes);
  });
  room.on(LivekitClient.RoomEvent.Reconnecting, () => control.interrupted());
  room.on(LivekitClient.RoomEvent.Reconnected, () => control.sync());
  room.on(LivekitClient.RoomEvent.Disconnected, () => control.close());
  return {
    states, errors, failures,
    get ready() { return control.ready; },
    get participation() { return control.participation; },
    sync() { control.sync(); },
    command(action, fields = {}, signal) { return control.request({ action, ...fields }, signal); },
    // Deliberately malformed traffic still travels over the real SDK transport.
    raw(command) {
      return room.localParticipant.publishData(new TextEncoder().encode(JSON.stringify(command)), { reliable: true, topic: requestTopic });
    },
  };
};
