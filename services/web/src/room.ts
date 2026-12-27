import { Api, type Connection, type Meeting, type Participation, RequestError } from './api';
import { Call, type Source } from './media';

const panel = document.querySelector<HTMLElement>('#room')!;
const stage = document.querySelector<HTMLElement>('#stage')!;
const status = document.querySelector<HTMLElement>('#status')!;
const play = document.querySelector<HTMLButtonElement>('#play')!;
const leave = document.querySelector<HTMLButtonElement>('#leave')!;
const hand = document.querySelector<HTMLButtonElement>('#hand')!;
const participants = document.querySelector<HTMLElement>('#participants')!;
const participantList = document.querySelector<HTMLElement>('#participant-list')!;
const requests = document.querySelector<HTMLElement>('#requests')!;
const hands = document.querySelector<HTMLElement>('#hands')!;
const participationStatus = document.querySelector<HTMLElement>('#participation-status')!;
const mediaStatus = document.querySelector<HTMLElement>('#media-status')!;
const devices = panel.querySelectorAll<HTMLButtonElement>('[data-source]');

const names: Record<Source, string> = {
  microphone: 'микрофон', camera: 'камеру', screen: 'демонстрацию экрана',
};

// Одна сессия на вход. Незавершённый запрос разрешений старой комнаты
// не должен менять кнопки или показывать ошибки поверх нового звонка.
export async function enterRoom(
  meeting: Meeting,
  connection: Connection,
  api: Api,
  onExit: (message?: string) => void,
  notify: (message?: string) => void,
  onExpired: () => void,
) {
  let closed = false;
  let connected = false;
  let controlBusy = false;
  let apiAvailable = true;
  let expiredMessage = '';
  let audioMessage = '';
  let audioTimer: number | undefined;
  let audioVersion = 0;
  let audioLifetime = new AbortController();
  let revision = 0;
  let state: Participation | undefined;
  let pollTimer: number | undefined;
  let participationMessage = '';
  const lifetime = new AbortController();
  const pending = new Map<Source, number>();
  let deviceAttempt = 0;
  const rows = new Map<string, {
    element: HTMLElement; sid: string; label: HTMLElement;
    buttons: Map<Source, HTMLButtonElement>;
  }>();
  const handRows = new Map<string, HTMLElement>();
  const root = document.createElement('div');
  root.className = 'media-stage';
  stage.replaceChildren(root);
  hands.replaceChildren();
  participantList.replaceChildren();
  mediaStatus.textContent = '';

  const call = new Call(root, update, () => {
    void close('Соединение прервано. Войдите во встречу повторно.');
  }, message => {
    if (!closed) report(message);
  }, () => {
    if (!closed) resetAudio();
  }, message => {
    if (!closed) mediaStatus.textContent = message;
  });

  function update() {
    if (closed) return;

    status.textContent = !connected ? 'Подключение…' : call.reconnecting
      ? 'Восстановление связи…' : `${connection.node_id} · Участников: ${call.count}`;
    play.hidden = !connected || !call.blockedAudio;

    for (const button of devices) {
      const source = button.dataset.source as Source;
      const active = call.enabled(source);
      if (!call.allowed(source)) pending.delete(source);
      button.hidden = false;
      button.disabled = !connected || call.reconnecting || pending.has(source) || !call.allowed(source);
      button.setAttribute('aria-pressed', String(active));
      button.title = call.allowed(source) ? `${active ? 'Выключить' : 'Включить'} ${names[source]}` : 'Запрещено организатором';
    }

    const disabled = !connected || controlBusy || !apiAvailable || !state;
    hand.hidden = false;
    hand.disabled = disabled;
    hand.textContent = state?.self.hand_raised ? 'Опустить руку' : 'Поднять руку';
    participationStatus.textContent = expiredMessage || audioMessage || participationMessage;
    participationStatus.hidden = !participationStatus.textContent;
    requests.hidden = false;
    participants.hidden = !state?.is_host;

    const waiting = new Set(state?.raised_hands.map(item => item.user_id));
    for (const [id, element] of handRows) {
      if (!waiting.has(id)) { element.remove(); handRows.delete(id); }
    }
    for (const id of waiting) {
      if (handRows.has(id)) continue;
      const element = document.createElement('li');
      element.textContent = id;
      hands.append(element);
      handRows.set(id, element);
    }
    document.querySelector<HTMLElement>('#no-hands')!.hidden = waiting.size > 0;

    const people = state?.is_host ? state.participants ?? [] : [];
    const present = new Set(people.map(person => person.user_id));
    for (const [id, row] of rows) {
      if (!present.has(id)) {
        for (const button of row.buttons.values()) button.onclick = null;
        row.element.remove();
        rows.delete(id);
      }
    }
    for (const person of people) {
      let row = rows.get(person.user_id);
      if (!row) {
        const element = document.createElement('li');
        const label = document.createElement('span');
        const buttons = new Map<Source, HTMLButtonElement>();
        element.append(label);
        for (const source of Object.keys(names) as Source[]) {
          const button = document.createElement('button');
          button.onclick = () => void control(async () => {
            const sid = rows.get(person.user_id)!.sid;
            const allowed = !state!.participants!.find(item => item.user_id === person.user_id)!.permissions[source];
            const result = await api.setPermission(meeting, person.user_id, sid, source, allowed, lifetime.signal);
            if (closed || !apiAvailable) return;
            const target = state?.participants?.find(item => item.user_id === person.user_id && item.participant_sid === sid);
            if (target) { target.permissions[source] = allowed; target.pending = !!result?.pending; }
          });
          buttons.set(source, button);
          element.append(button);
        }
        row = { element, sid: person.participant_sid, label, buttons };
        participantList.append(element);
        rows.set(person.user_id, row);
      }
      row.sid = person.participant_sid;
      row.label.textContent = `${person.user_id}${person.pending ? ' · Ожидаем подтверждения' : ''}`;
      for (const [source, button] of row.buttons) {
        button.textContent = `${person.permissions[source] ? 'Запретить' : 'Разрешить'} ${names[source]}`;
        button.setAttribute('aria-label', `${person.user_id}: ${button.textContent}`);
        button.disabled = disabled;
      }
    }
    document.querySelector<HTMLElement>('#no-participants')!.hidden = people.length > 0;
  }

  function report(message?: string) {
    notify(expiredMessage || message);
  }

  function resetAudio(start = true) {
    audioVersion++;
    audioLifetime.abort();
    audioLifetime = new AbortController();
    window.clearTimeout(audioTimer);
    if (start && !closed && connected && apiAvailable) void renewAudio(audioVersion);
  }

  async function renewAudio(version: number) {
    if (closed || version !== audioVersion || !apiAvailable) return;
    const target = call;
    const node = connection;
    try {
      const sid = target.participantSID;
      if (!sid) throw new Error('Participant session is not ready.');
      const result = await api.audio(meeting, node.node_id, sid, audioLifetime.signal);
      if (closed || version !== audioVersion || !apiAvailable || target !== call || sid !== target.participantSID) return;
      if (result.audio_mode !== 'native' || 'token' in result) {
        throw new Error('Unexpected native audio response.');
      }
      target.authorizeAudio(result.expires_at);
      if (closed || version !== audioVersion || !apiAvailable) return;
      audioMessage = '';
    } catch (error) {
      if (closed || version !== audioVersion || !apiAvailable) return;
      if (error instanceof RequestError && error.expired) apiError(error);
      else audioMessage = error instanceof RequestError && [403, 404, 409].includes(error.status!)
        ? 'Персональный звук недоступен: проверьте доступ и состояние встречи.'
        : 'Не удалось восстановить персональный звук. Повторяем подключение…';
    } finally {
      if (!closed && version === audioVersion && apiAvailable) {
        update();
        audioTimer = window.setTimeout(() => void renewAudio(version), 5_000);
      }
    }
  }

  function apiError(error: unknown) {
    if (closed) return;
    if (error instanceof RequestError && error.expired && !expiredMessage) {
      apiAvailable = false;
      expiredMessage = 'Пропуск истёк. Звонок продолжается; для действий войдите заново после выхода.';
      window.clearTimeout(pollTimer);
      resetAudio(false);
      onExpired();
    }
    report(error instanceof RequestError ? error.message : 'Не удалось выполнить запрос. Проверьте соединение и доступность API.');
    update();
  }

  // Опрос последовательный; ответ до действия не перезаписывает его результат.
  async function poll() {
    if (closed || !apiAvailable) return;
    const version = revision;
    try {
      if (!controlBusy) {
        const next = await api.participation(meeting, lifetime.signal);
        if (closed || !apiAvailable) return;
        if (version === revision) {
          state = next;
          participationMessage = '';
        }
      }
    } catch (error) {
      if (closed || expiredMessage) return;
      if (error instanceof RequestError && error.expired) apiError(error);
      else if (version === revision) {
        participationMessage = error instanceof RequestError && error.status === 409
          ? 'Встреча завершена. Текущее медиасоединение можно покинуть кнопкой ниже.'
          : 'Не удалось обновить руки и разрешения. Повторяем запрос…';
        if (error instanceof RequestError && [403, 404, 409].includes(error.status!)) apiAvailable = false;
      }
    } finally {
      update();
      if (!closed && apiAvailable) pollTimer = window.setTimeout(() => void poll(), 2_000);
    }
  }

  async function control(operation: () => Promise<void>) {
    if (closed || controlBusy || !apiAvailable) return;
    controlBusy = true;
    revision++;
    report();
    update();
    try {
      await operation();
    } catch (error) {
      if (!closed && error instanceof RequestError && error.status === 409) {
        try {
          const next = await api.participation(meeting, lifetime.signal);
          if (!closed && apiAvailable) state = next;
        } catch (refreshError) { apiError(refreshError); }
      } else apiError(error);
    } finally {
      revision++;
      controlBusy = false;
      update();
    }
  }

  async function close(message?: string) {
    if (closed) return;
    closed = true;
    lifetime.abort();
    resetAudio(false);
    window.clearTimeout(pollTimer);
    window.removeEventListener('pagehide', pageHide);
    leave.disabled = true;
    play.onclick = leave.onclick = hand.onclick = null;
    for (const button of devices) button.onclick = null;
    for (const row of rows.values()) for (const button of row.buttons.values()) button.onclick = null;

    try {
      await call.disconnect();
    } catch {
      message = 'Не удалось закрыть соединение. Перезагрузите страницу.';
    }

    panel.hidden = true;
    onExit(expiredMessage || message);
  }

  function pageHide() {
    void close();
  }

  async function toggle(source: Source) {
    if (closed || !call.allowed(source) || pending.has(source)) return;
    report();
    const attempt = ++deviceAttempt;
    pending.set(source, attempt);
    update();

    try {
      // Захват экрана должен начинаться непосредственно в обработчике жеста.
      await call.toggle(source);
    } catch (error) {
      if (closed || pending.get(source) !== attempt) return;

      const denied = error instanceof DOMException && error.name === 'NotAllowedError';
      report(denied ? 'Доступ не предоставлен. Проверьте разрешения браузера.'
        : `Не удалось переключить ${names[source]}. Проверьте устройство и поддержку захвата в браузере.`);
    } finally {
      if (pending.get(source) === attempt) pending.delete(source);
      update();
    }
  }

  document.querySelector('#room-title')!.textContent = meeting.title;
  panel.hidden = false;
  leave.disabled = false;
  leave.onclick = () => void close();
  hand.onclick = () => void control(async () => {
    const raised = !state!.self.hand_raised;
    await api.hand(meeting, raised, lifetime.signal);
    if (!closed && apiAvailable && state) state.self.hand_raised = raised;
  });
  play.onclick = () => {
    call.startAudio().catch(() => {
      if (!closed) report('Браузер заблокировал звук. Разрешите воспроизведение для этой страницы.');
    });
  };

  for (const button of devices) {
    button.onclick = () => void toggle(button.dataset.source as Source);
  }

  window.addEventListener('pagehide', pageHide);
  update();

  try {
    await call.connect(connection.ws_url, connection.token);
    if (closed) return;
    connected = true;
    update();
    void poll();
    resetAudio();
  } catch {
    await close('Не удалось подключиться к медиасерверу. Проверьте адрес LiveKit и доступность сети.');
  }
}
