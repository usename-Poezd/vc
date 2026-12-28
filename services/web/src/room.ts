import type { Connection, Meeting } from './api';
import type { Participation, ControlError } from './room-control';
import { Call, type Source } from './media';
import { participantLabel } from './identity';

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
  onExit: (message?: string) => void,
  notify: (message?: string) => void,
) {
  let closed = false;
  let connected = false;
  let controlBusy = false;
  let state: Participation | undefined;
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
  }, message => {
    if (!closed) mediaStatus.textContent = message;
  }, controlError);

  function update() {
    if (closed) return;

    if (state !== call.control.participation) participationMessage = '';
    state = call.control.participation;
    status.textContent = !connected ? 'Подключение…' : call.reconnecting
      ? 'Восстановление связи…' : `${connection.node_id} · Участников: ${call.count ?? '…'}`;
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

    const disabled = !connected || call.reconnecting || controlBusy || !call.control.ready || !state;
    hand.hidden = false;
    hand.disabled = disabled;
    hand.textContent = state?.self.hand_raised ? 'Опустить руку' : 'Поднять руку';
    participationStatus.textContent = participationMessage;
    participationStatus.hidden = !participationStatus.textContent;
    requests.hidden = false;
    participants.hidden = !state?.is_host;

    const waiting = new Set(state?.raised_hands.map(item => item.user_id));
    for (const [id, element] of handRows) {
      if (!waiting.has(id)) { element.remove(); handRows.delete(id); }
    }
    for (const id of waiting) {
      let element = handRows.get(id);
      if (!element) {
        element = document.createElement('li');
        hands.append(element);
        handRows.set(id, element);
      }
      element.textContent = participantLabel(id, state?.display_names);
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
            await call.command({ action: 'set_permission', user_id: person.user_id,
              participant_sid: sid, source, allowed }, lifetime.signal);
          });
          buttons.set(source, button);
          element.append(button);
        }
        row = { element, sid: person.participant_sid, label, buttons };
        participantList.append(element);
        rows.set(person.user_id, row);
      }
      row.sid = person.participant_sid;
      const label = participantLabel(person.user_id, state?.display_names);
      row.label.textContent = `${label}${person.pending ? ' · Ожидаем подтверждения' : ''}`;
      for (const [source, button] of row.buttons) {
        button.textContent = `${person.permissions[source] ? 'Запретить' : 'Разрешить'} ${names[source]}`;
        button.setAttribute('aria-label', `${label}: ${button.textContent}`);
        button.disabled = disabled;
      }
    }
    document.querySelector<HTMLElement>('#no-participants')!.hidden = people.length > 0;
  }

  function report(message?: string) {
    notify(message);
  }

  function controlError(error: ControlError) {
    if (closed || error.code === 'cancelled') return;
    const messages: Record<string, string> = {
      forbidden: 'Действие запрещено организатором.',
      stale_session: 'Сессия участника изменилась. Выберите участника снова.',
      stale_revision: 'Состояние комнаты изменилось. Повторите действие.',
      meeting_ended: 'Встреча завершена. Текущее медиасоединение можно покинуть кнопкой ниже.',
      authority_unavailable: 'Управление комнатой временно недоступно. Проверьте соединение.',
      invalid_request: 'Не удалось выполнить действие.',
      timeout: 'Сервер не подтвердил действие. Повторите запрос.',
    };
    participationMessage = messages[error.code] ?? 'Не удалось выполнить действие.';
    report(participationMessage);
    update();
  }

  async function control(operation: () => Promise<void>) {
    if (closed || controlBusy || !call.control.ready) return;
    controlBusy = true;
    participationMessage = '';
    report();
    update();
    try {
      await operation();
    } catch (error) {
      controlError(error as ControlError);
    } finally {
      controlBusy = false;
      update();
    }
  }

  async function close(message?: string) {
    if (closed) return;
    closed = true;
    lifetime.abort();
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
    onExit(message);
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
    await call.command({ action: 'set_hand', raised }, lifetime.signal);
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
  } catch {
    await close('Не удалось подключиться к медиасерверу. Проверьте адрес LiveKit и доступность сети.');
  }
}
