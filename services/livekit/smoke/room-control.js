/* global LivekitClient */
(async () => {
  'use strict';
  const { Room, RoomEvent, LocalAudioTrack, Track } = LivekitClient;
  const rooms = [];
  const media = [];
  let context;
  let iframe;
  let stage = 'подготовка-управления';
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
      for (const room of rooms) assert(!room.smoke.control.failures.length, room.smoke.control.failures.join('\n'));
      const value = await predicate();
      if (value) return value;
      await delay(100);
    }
    throw new Error(`Превышено время ожидания: ${description}`);
  }
  const state = (room) => room.smoke.control.participation;
  const entry = (host, target) => state(host)?.participants?.find((person) => person.user_id === target.smoke.identity);
  const raised = (room, user) => !!state(room)?.raised_hands.some((hand) => hand.user_id === user);
  async function ready(room) {
    await until(`готовность ${room.smoke.identity}`, () => room.smoke.control.ready && state(room));
    return state(room);
  }
  async function join(identity, edge = false) {
    const credentials = await post('token', { identity, edge });
    const room = new Room({ singlePeerConnection: true });
    room.smoke = { identity, credentials, control: window.smokeControl(room), reconnects: 0, disconnected: false };
    room.on(RoomEvent.Reconnected, () => { room.smoke.reconnects++; });
    room.on(RoomEvent.Disconnected, () => { room.smoke.disconnected = true; });
    rooms.push(room);
    await room.connect(credentials.wsURL, credentials.token, { autoSubscribe: false });
    room.smoke.control.sync();
    await ready(room);
    return room;
  }
  async function expectDenied(credentials) {
    // Check signaling rejection: a successful Join followed by a missing snapshot
    // must not be mistaken for rejection of a stale credential.
    const attempt = new Room({ singlePeerConnection: true });
    try {
      await attempt.connect(credentials.wsURL, credentials.token, { autoSubscribe: false });
    } catch {
      return;
    } finally {
      await attempt.disconnect();
    }
    throw new Error('SFU разрешила вход по устаревшему JWT');
  }
  async function expectError(room, code, send) {
    const before = room.smoke.control.errors.length;
    await send();
    await until(`адресный отказ ${code}`, () => room.smoke.control.errors.length > before);
    assert(room.smoke.control.errors[before] === code, `Ожидался ${code}, получен ${room.smoke.control.errors[before]}`);
  }
  const permission = (host, target, source, allowed) => host.smoke.control.command('set_permission', {
    user_id: target.smoke.identity, participant_sid: target.localParticipant.sid, source, allowed,
  });
  async function settled(host, target, expected) {
    const sources = { microphone: Track.Source.Microphone, camera: Track.Source.Camera, screen: Track.Source.ScreenShare };
    await until('решение Origin и реальные SDK grants', () => {
      const person = entry(host, target);
      const grants = target.localParticipant.permissions;
      if (!person || person.participant_sid !== target.localParticipant.sid || !grants) return false;
      return Object.entries(expected).every(([source, allowed]) => person.permissions[source] === allowed &&
        (!!grants.canPublish && !!grants.canPublishSources?.includes(Track.sourceToProto(sources[source]))) === allowed);
    });
  }
  async function microphone(room) {
    context ||= new AudioContext();
    await context.resume();
    const oscillator = context.createOscillator();
    const destination = context.createMediaStreamDestination();
    oscillator.connect(destination); oscillator.start();
    const track = new LocalAudioTrack(destination.stream.getAudioTracks()[0], undefined, true);
    media.push({ oscillator, track });
    return room.localParticipant.publishTrack(track, { source: Track.Source.Microphone });
  }
  let outcome;
  try {
    await event('запуск-настоящего-Bridge');
    const firstPair = await post('bridge-start');
    let host = await join('host');
    let guest = await join('guest');
    let remote = await join('remote', true);
    await until('три участника без треков', () => [host, guest, remote].every((room) => state(room)?.roster.join(',') === 'guest,host,remote'));
    assert(state(host).is_host && state(host).participants.length === 2, 'Список организатора должен исключать его самого');
    for (const room of [guest, remote]) assert(!state(room).is_host && !state(room).participants, 'Гость получил чужие SID/права');
    await expectError(guest, 'forbidden', () => permission(guest, remote, 'microphone', true));
    assert(!host.smoke.control.errors.length && !remote.smoke.control.errors.length, 'Адресный отказ разослан другим участникам');
    await expectError(remote, 'invalid_request', () => remote.smoke.control.raw({ action: 'set_hand', raised: 'true' }));
    await expectError(host, 'invalid_request', () => host.smoke.control.raw({ action: 'set_permission', user_id: 'remote', participant_sid: remote.localParticipant.sid, source: 'other', allowed: true }));

    const transitions = new Map([host, guest, remote].map((room) => [room, room.smoke.control.states.length]));
    await remote.smoke.control.command('set_hand', { raised: true });
    await until('рука Edge доставлена всем без sync', () => [host, guest, remote].every((room) => raised(room, 'remote')));
    await remote.smoke.control.command('set_hand', { raised: true });
    await remote.smoke.control.command('set_hand', { raised: false });
    await until('опускание руки Edge доставлено всем', () => [host, guest, remote].every((room) => !raised(room, 'remote')));
    for (const room of [host, guest, remote]) {
      const changes = room.smoke.control.states.slice(transitions.get(room)).map((item) => item.participation.raised_hands.some((hand) => hand.user_id === 'remote'));
      assert(JSON.stringify(changes) === '[true,false]', 'Повторное присваивание породило лишнее событие или нарушен порядок');
    }
    await remote.smoke.control.command('set_hand', { raised: true });
    await until('рука для проверки восстановления', () => raised(host, 'remote'));
    await permission(host, remote, 'microphone', true);
    await settled(host, remote, { microphone: true, camera: false, screen: false });
    const publication = await microphone(remote);
    assert(publication.trackSid, 'Edge не опубликовал микрофон после решения Origin');
    await permission(host, remote, 'microphone', false);
    await settled(host, remote, { microphone: false, camera: false, screen: false });
    await until('реальный Edge микрофон снят', () => !remote.localParticipant.trackPublications.has(publication.trackSid));
    await event('единая-власть-Origin-руки-и-реальная-публикация');

    await permission(host, guest, 'microphone', false);
    await permission(host, guest, 'camera', true);
    await permission(host, guest, 'screen', true);
    await settled(host, guest, { microphone: false, camera: true, screen: true });
    await guest.smoke.control.command('set_hand', { raised: true });
    await until('рука гостя', () => raised(host, 'guest'));
    let sid = guest.localParticipant.sid;
    let reconnects = guest.smoke.reconnects;
    await guest.simulateScenario('signal-reconnect');
    await until('возврат сигнального соединения', () => guest.smoke.reconnects > reconnects, 20000);
    await ready(guest);
    assert(guest.localParticipant.sid === sid && state(guest).self.hand_raised, 'Resume потерял SID или руку');
    await settled(host, guest, { microphone: false, camera: true, screen: true });
    await event('resume-сохраняет-SID-руку-и-права');
    reconnects = guest.smoke.reconnects;
    // The isolated regression uses the same exact RTC-close barrier that the
    // real API invokes before allowing a new SID in this logical session.
    const replacing = guest.simulateScenario('full-reconnect');
    await post('close', { identity: 'guest' });
    await replacing;
    await until('полное SDK переподключение', () => guest.smoke.reconnects > reconnects, 25000);
    await ready(guest);
    assert(state(guest).self.hand_raised, 'SDK переподключение потеряло руку');
    await settled(host, guest, { microphone: false, camera: true, screen: true });
    if (guest.localParticipant.sid !== sid) await expectError(host, 'stale_session', () => host.smoke.control.command('set_permission', {
      user_id: 'guest', participant_sid: sid, source: 'microphone', allowed: true,
    }));
    sid = guest.localParticipant.sid;
    const staleGuest = guest.smoke.credentials;
    await guest.disconnect();
    guest = await join('guest');
    assert(guest.localParticipant.sid !== sid && !state(guest).self.hand_raised, 'Ручной вход сохранил старый SID или руку');
    await settled(host, guest, { microphone: false, camera: false, screen: false });
    await expectError(host, 'stale_session', () => host.smoke.control.command('set_permission', {
      user_id: 'guest', participant_sid: sid, source: 'microphone', allowed: true,
    }));
    await expectDenied(staleGuest);
    assert(guest.state === 'connected', 'Старый JWT заменил текущего гостя');
    await settled(host, guest, { microphone: false, camera: false, screen: false });
    await event('ручной-вход-сбрасывает-разрешения-и-отсекает-старый-SID');

    // Real production room fragment and enterRoom; no copied UI or fake state.
    iframe = document.createElement('iframe');
    iframe.id = 'listener-ui'; iframe.title = 'Настоящий интерфейс участника Edge';
    iframe.width = '1200'; iframe.height = '760'; iframe.src = 'ui';
    document.body.append(iframe);
    await until('интерфейс listener готов', () => {
      assert(!iframe.contentWindow?.smokeUI?.error, 'Ошибка настоящего интерфейса');
      return iframe.contentWindow?.smokeUI?.connected && iframe.contentDocument.querySelector('#hand:enabled');
    });
    await until('четвёртый участник в Origin', () => state(host)?.roster.join(',') === 'guest,host,listener,remote');
    iframe.contentDocument.querySelector('#hand').click();
    await until('кнопка руки и состояние организатора', () => iframe.contentDocument.querySelector('#hand').textContent === 'Опустить руку' && raised(host, 'listener'));
    await event('настоящий-интерфейс-Edge-рука-поднята');
    await post('screenshot');

    // Keep the signed human credential: this isolates the Bridge-pair fence.
    const staleRemote = remote.smoke.credentials;
    const oldRemoteSID = remote.localParticipant.sid;
    await post('bridge-stop');
    await until('оба человека Edge отключены при остановке пары', () => remote.smoke.disconnected && iframe.contentWindow.smokeUI.exit !== undefined);
    assert(iframe.contentWindow.smokeUI.exit === 'Соединение прервано. Войдите во встречу повторно.', 'Интерфейс не предложил новый вход');
    await until('все пользователи и руки Edge исчезли', () => state(host)?.roster.join(',') === 'guest,host' && !raised(host, 'listener') && !raised(host, 'remote'));
    assert(host.state === 'connected' && guest.state === 'connected', 'Потеря Edge отключила Origin-local');
    iframe.remove(); iframe = undefined;
    const secondPair = await post('bridge-start');
    assert(secondPair.session !== firstPair.session, 'Новая команда не сменила пару');
    await expectDenied(staleRemote);
    remote = await join('remote', true);
    assert(remote.localParticipant.sid !== oldRemoteSID && !state(remote).self.hand_raised, 'Новый API-вход сохранил прежний SID/руку');
    await until('свежий Edge в списке', () => state(host)?.roster.join(',') === 'guest,host,remote');
    await settled(host, remote, { microphone: false, camera: false, screen: false });
    await event('потеря-пары-отключает-только-Edge-старый-JWT-отклонён');

    await guest.disconnect(); await host.disconnect();
    await until('только Edge остаётся в проекции', () => state(remote)?.roster.join(',') === 'remote');
    const deadline = performance.now() + 12000;
    while (performance.now() < deadline) {
      assert(remote.smoke.control.ready && state(remote).roster.join(',') === 'remote', 'Потеря проекции единственного Edge участника');
      assert((await post('room-exists')).exists, 'Реальная Origin комната исчезла при живом Edge');
      await delay(500);
    }
    host = await join('host');
    await until('локальный повторный вход Origin', () => state(remote)?.roster.join(',') === 'host,remote');
    await event('только-Edge-удерживает-реальную-комнату-Origin');
    await host.disconnect(); await remote.disconnect();
    await post('bridge-stop');
    await until('фактическое удаление Origin после leave и stop', async () => !(await post('room-exists')).exists, 25000);
    host = await join('host'); guest = await join('guest');
    await until('новая комната без истории', () => state(host)?.roster.join(',') === 'guest,host');
    assert(!state(host).raised_hands.length, 'Удалённая комната сохранила руки');
    await settled(host, guest, { microphone: true, camera: false, screen: false });
    await event('удаление-комнаты-сбрасывает-историю-и-запреты');
    const beforeEnd = new Map(rooms.map((room) => [room, room.smoke.control.errors.length]));
    for (const room of rooms) {
      assert(room.smoke.control.errors.every((code) => ['forbidden', 'invalid_request', 'stale_session'].includes(code)),
        `Неожиданная ошибка управления до end: ${room.smoke.identity}`);
    }
    const revokeStarted = performance.now();
    await post('end');
    await until('terminal end revokes actual grants', () => [host, guest].every((room) =>
      !room.localParticipant.permissions?.canPublish && !room.localParticipant.trackPublications.size));
    assert(host.state === 'connected' && guest.state === 'connected', 'End разорвал прослушивание');
    await post('event', { metric: 'end_to_sdk_publication_revoked_ms', duration_ms: performance.now() - revokeStarted });
    await until('оба слушателя получили room_ended', () => [host, guest].every((room) =>
      !room.smoke.control.ready && room.smoke.control.errors.length > beforeEnd.get(room)));
    await expectDenied(host.smoke.credentials);
    for (const room of rooms) {
      const expected = room === host || room === guest ? ['meeting_ended'] : [];
      const actual = room.smoke.control.errors.slice(beforeEnd.get(room));
      assert(JSON.stringify(actual) === JSON.stringify(expected),
        `Неверное завершение управления ${room.smoke.identity}: ${JSON.stringify(actual)}`);
    }
    outcome = { ok: true };
  } catch (error) {
    outcome = { ok: false, stage, error: error.stack || String(error), diagnostics: rooms.map((room) => ({
      identity: room.smoke.identity, sid: room.localParticipant.sid, states: room.smoke.control.states.slice(-3),
      errors: room.smoke.control.errors, failures: room.smoke.control.failures,
    })) };
  } finally {
    if (iframe) { iframe.contentDocument?.querySelector('#leave')?.click(); iframe.remove(); }
    for (const room of rooms) { try { await room.disconnect(); } catch { /* Release other test transports too. */ } }
    for (const { oscillator, track } of media) { oscillator.stop(); track.stop(); }
    if (context) await context.close();
    try { await post('bridge-stop'); } catch (error) { outcome = { ok: false, stage: 'остановка-Bridge', error: error.message, previous: outcome }; }
  }
  if (outcome.ok && window.smokeMode === 'all') {
    await post('next-audio');
    const script = document.createElement('script'); script.src = 'audio.js';
    script.onerror = () => { void post('done', { ok: false, stage: 'загрузка-аудио', error: 'Не удалось загрузить audio.js' }); };
    document.body.append(script);
  } else await post('done', outcome);
})();
