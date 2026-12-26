import { Api, type Connection, type Meeting, type Participation, RequestError } from './api';
import { Call, type Source } from './media';

const panel = document.querySelector<HTMLElement>('#room')!;
const stage = document.querySelector<HTMLElement>('#stage')!;
const status = document.querySelector<HTMLElement>('#status')!;
const play = document.querySelector<HTMLButtonElement>('#play')!;
const leave = document.querySelector<HTMLButtonElement>('#leave')!;
const hand = document.querySelector<HTMLButtonElement>('#hand')!;
const promote = document.querySelector<HTMLButtonElement>('#promote')!;
const requests = document.querySelector<HTMLElement>('#requests')!;
const hands = document.querySelector<HTMLElement>('#hands')!;
const participationStatus = document.querySelector<HTMLElement>('#participation-status')!;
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
  let transferring = false;
  let controlBusy = false;
  let apiAvailable = true;
  const conference = meeting.mode === 'conference';
  let expiredMessage = '';
  let audioMessage = '';
  let audioTimer: number | undefined;
  let audioVersion = 0;
  let audioLifetime = new AbortController();
  let revision = 0;
  let state: Participation | undefined;
  let pollTimer: number | undefined;
  let participationMessage = '';
  let candidate: Call | undefined;
  let current = connection;
  const lifetime = new AbortController();
  const pending = new Set<Source>();
  const approvals = new Map<string, { element: HTMLElement; button: HTMLButtonElement }>();
  let root = document.createElement('div');
  root.className = 'media-stage';
  stage.replaceChildren(root);
  hands.replaceChildren();

  function createCall(target: HTMLElement): Call {
    const instance = new Call(target, () => {
      if (call === instance) update();
    }, () => {
      if (call === instance) void close('Соединение прервано. Войдите во встречу повторно.');
    }, message => {
      if (!closed && call === instance) report(message);
    }, () => {
      if (!closed && call === instance) resetAudio();
    });
    return instance;
  }

  let call = createCall(root);

  function update() {
    if (closed) return;

    const speaker = current.can_publish;
    status.textContent = transferring ? (conference ? 'Смена роли…' : 'Переход на Origin…') : !connected ? 'Подключение…' : call.reconnecting
      ? 'Восстановление связи…' : `${current.node_id} · Участников: ${call.count}`;
    play.hidden = !connected || !call.blockedAudio;
    document.querySelector<HTMLElement>('#viewer')!.hidden = speaker;

    for (const button of devices) {
      const source = button.dataset.source as Source;
      const active = call.enabled(source);
      button.hidden = !speaker;
      button.disabled = !connected || transferring || call.reconnecting || pending.has(source);
      button.setAttribute('aria-pressed', String(active));
      button.title = `${active ? 'Выключить' : 'Включить'} ${names[source]}`;
    }

    const disabled = !connected || transferring || controlBusy || !apiAvailable || (!conference && !state);
    hand.hidden = conference || speaker || !!state?.is_host || !!state?.self.can_publish;
    hand.disabled = disabled;
    hand.textContent = state?.self.hand_raised ? 'Опустить руку' : 'Поднять руку';
    promote.hidden = speaker || (!conference && !state?.self.can_publish);
    promote.disabled = disabled;
    participationStatus.textContent = expiredMessage || audioMessage || participationMessage || (!speaker && state?.self.can_publish
      ? 'Выступление разрешено. Перейдите на Origin; устройства останутся выключены.'
      : !speaker && state?.self.hand_raised ? 'Рука поднята. Ожидайте разрешения ведущего.' : '');
    participationStatus.hidden = !participationStatus.textContent;
    requests.hidden = conference || !state?.is_host;

    const waiting = new Set(state?.pending_hands?.map(item => item.user_id));
    for (const [id, entry] of approvals) {
      if (!waiting.has(id)) {
        entry.element.remove();
        approvals.delete(id);
      }
    }
    for (const id of waiting) {
      let entry = approvals.get(id);
      if (!entry) {
        const element = document.createElement('li');
        const name = document.createElement('span');
        name.textContent = id;
        const button = document.createElement('button');
        button.textContent = 'Разрешить выступить';
        button.onclick = () => void control(async () => {
          await api.approve(meeting, id, lifetime.signal);
          if (state) state.pending_hands = state.pending_hands?.filter(item => item.user_id !== id);
        });
        element.append(name, button);
        hands.append(element);
        entry = { element, button };
        approvals.set(id, entry);
      }
      entry.button.disabled = disabled;
    }
    document.querySelector<HTMLElement>('#no-hands')!.hidden = waiting.size > 0;
  }

  function report(message?: string) {
    notify(expiredMessage || message);
  }

  function resetAudio(start = true) {
    audioVersion++;
    audioLifetime.abort();
    audioLifetime = new AbortController();
    window.clearTimeout(audioTimer);
    if (start && !closed && connected && !transferring && apiAvailable) void renewAudio(audioVersion);
  }

  async function renewAudio(version: number) {
    if (closed || version !== audioVersion || !apiAvailable || transferring) return;
    const target = call;
    const node = current;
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

  // Только активный звонок, один запрос опроса за раз. Ответ, начавшийся до
  // hand/approve/join, не перезаписывает результат пользовательского действия.
  async function poll() {
    if (closed || !apiAvailable || conference || (current.can_publish && state && !state.is_host)) return;
    try {
      if (!controlBusy) {
        const version = revision;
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
      else {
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
      apiError(error);
    } finally {
      controlBusy = false;
      update();
    }
  }

  async function becomeSpeaker() {
    // Сначала сервер проверяет разрешение и ёмкость. При 403/503 текущее
    // соединение, звук и плитки остаются совершенно нетронутыми.
    const next = await api.join(meeting, 'speaker', lifetime.signal);
    if (closed || !apiAvailable) return;
    if (!next.can_publish) throw new RequestError('API не разрешил публикацию. Вы остались зрителем.');

    transferring = true;
    resetAudio(false);
    const previous = call;
    const sameNode = current.node_id === next.node_id;
    const nextRoot = document.createElement('div');
    nextRoot.className = 'media-stage';
    const replacement = createCall(nextRoot);
    candidate = replacement;
    update();
    try {
      // На разных SFU сначала устанавливаем Origin-соединение. На том же SFU
      // одинаковые identity несовместимы: разрываем старое лишь после fresh join.
      if (sameNode) {
        connected = false;
        await previous.disconnect();
      }
      if (closed) return;
      await replacement.connect(next.ws_url, next.token);
      if (closed) return;
      call = replacement;
      candidate = undefined;
      current = next;
      root = nextRoot;
      stage.replaceChildren(root);
      connected = true;
      await previous.disconnect();
      if (!closed) report('Вы вошли как спикер. Включите микрофон, когда будете готовы.');
    } catch {
      await replacement.disconnect();
      if (closed) return;
      if (sameNode) {
        await close('Не удалось переподключиться к Origin. Войдите во встречу повторно.');
      } else {
        throw new RequestError('Не удалось подключиться к Origin. Вы остались зрителем; попробуйте выступить ещё раз.');
      }
    } finally {
      if (closed) await replacement.disconnect();
      candidate = undefined;
      transferring = false;
      resetAudio();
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
    play.onclick = leave.onclick = hand.onclick = promote.onclick = null;
    for (const button of devices) button.onclick = null;
    for (const entry of approvals.values()) entry.button.onclick = null;

    try {
      await Promise.all([call.disconnect(), candidate?.disconnect()]);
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
    report();
    pending.add(source);
    update();

    try {
      // Захват экрана должен начинаться непосредственно в обработчике жеста.
      await call.toggle(source);
    } catch (error) {
      if (closed) return;

      const denied = error instanceof DOMException && error.name === 'NotAllowedError';
      report(denied ? 'Доступ не предоставлен. Проверьте разрешения браузера.'
        : `Не удалось переключить ${names[source]}. Проверьте устройство и поддержку захвата в браузере.`);
    } finally {
      pending.delete(source);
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
    if (state) state.self.hand_raised = raised;
  });
  promote.onclick = () => void control(becomeSpeaker);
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
