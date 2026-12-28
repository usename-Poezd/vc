import { Api, type Bootstrap, type Meeting, type LobbyEvent, type Page, RequestError, cookieContext } from './api';
import { enterRoom } from './room';
import { participantLabel, validID, validDisplayName, normalizeDisplayName } from './identity';

const header = document.querySelector<HTMLElement>('header')!;
const profile = document.querySelector<HTMLElement>('#profile')!;
const welcome = document.querySelector<HTMLElement>('#welcome')!;
const login = document.querySelector<HTMLFormElement>('#login')!;
const guest = document.querySelector<HTMLFormElement>('#guest')!;
const access = document.querySelector<HTMLElement>('#access')!;
const account = document.querySelector<HTMLFormElement>('#account')!;
const email = document.querySelector<HTMLInputElement>('#email')!;
const password = document.querySelector<HTMLInputElement>('#password')!;
const accountName = document.querySelector<HTMLInputElement>('#account-name')!;
const ownerName = document.querySelector<HTMLInputElement>('#owner-name')!;
const meetings = document.querySelector<HTMLElement>('.meetings')!;
const anonymousCreate = document.querySelector<HTMLButtonElement>('#anonymous-create')!;
const returnAccount = document.querySelector<HTMLButtonElement>('#return-account')!;
const returnAnonymous = document.querySelector<HTMLButtonElement>('#return-anonymous')!;
const bootstrapRetry = document.querySelector<HTMLButtonElement>('#bootstrap-retry')!;
const home = document.querySelector<HTMLButtonElement>('#home')!;
const exit = document.querySelector<HTMLButtonElement>('#logout')!;
const controls = ['#account-login', '#account-register', '#use-guest', '#use-pass', '#anonymous-create',
  '#return-account', '#return-anonymous', '#bootstrap-retry', '#guest-back', '#pass-back', '#account-back',
  '#anonymous-back', '#account-submit', '#create-submit', '#guest-submit', '#pass-submit', '#choose', '#home', '#logout']
  .map(selector => document.querySelector<HTMLButtonElement>(selector)!);
const meetingID = document.querySelector<HTMLInputElement>('#meeting-id')!;
const displayName = document.querySelector<HTMLInputElement>('#display-name')!;
const token = document.querySelector<HTMLInputElement>('#token')!;
const file = document.querySelector<HTMLInputElement>('#passfile')!;
const notice = document.querySelector<HTMLElement>('#notice')!;
const lobby = document.querySelector<HTMLElement>('#lobby')!;
const create = document.querySelector<HTMLFormElement>('#create')!;
const title = document.querySelector<HTMLInputElement>('#title')!;
const defaults = {
  microphone: document.querySelector<HTMLInputElement>('#default-microphone')!,
  camera: document.querySelector<HTMLInputElement>('#default-camera')!,
  screen: document.querySelector<HTMLInputElement>('#default-screen')!,
};
const list = document.querySelector<HTMLElement>('#list')!;
const more = document.querySelector<HTMLButtonElement>('#more')!;
const refresh = document.querySelector<HTMLButtonElement>('#refresh')!;
const connectionStatus = document.querySelector<HTMLElement>('#lobby-status')!;
type State = Meeting['states']['meeting_state'];
interface Session {
  api: Api; canCreate: boolean; ownedMeetingID?: string; kind?: 'account' | 'anonymous';
  inRoom: boolean; stop?: () => void; watch: number; retry?: number; attempt: number;
  rows: Map<string, { meeting: Meeting; element: HTMLElement }>;
  states: Map<string, State>; local: Set<string>; cursor: string | null;
  queue: Promise<void>; syncing?: Promise<void>; again: boolean;
}
let session: Session | undefined;
let epoch = 0;
let operation = 0;
let busy = false;
let paused = false;
let nextFocus: HTMLElement | undefined;

function focus(element: HTMLElement) {
  if (busy) nextFocus = element;
  else element.focus();
}
type Mode = 'access' | 'guest' | 'pass' | 'login' | 'register' | 'anonymous';
let mode: Mode = 'access';
let capabilities: Bootstrap | undefined;
let bootstrapRequest = 0;

function requireCookies() {
  if (!cookieContext()) throw new RequestError('Для входа и создания встречи откройте страницу через HTTPS или на localhost / 127.0.0.1.');
}

function menu() {
  returnAccount.hidden = !capabilities?.account;
  returnAnonymous.hidden = !capabilities?.anonymous;
  anonymousCreate.hidden = !capabilities?.allow_anonymous_meetings || !!capabilities.anonymous || !cookieContext();
}

function notify(message = '') {
  notice.querySelector('span')!.textContent = message;
  notice.hidden = !message;
}

function form(next: Mode = 'access') {
  epoch++;
  mode = next;
  password.value = '';
  password.setCustomValidity('');
  notify();
  access.hidden = next !== 'access';
  login.hidden = next !== 'pass';
  guest.hidden = next !== 'guest';
  account.hidden = next !== 'login' && next !== 'register';
  const anonymous = next === 'anonymous';
  welcome.hidden = anonymous;
  lobby.hidden = !anonymous;
  profile.hidden = true;
  meetings.hidden = anonymous;
  create.hidden = !anonymous;
  ownerName.disabled = ownerName.hidden = !anonymous;
  ownerName.required = anonymous;
  document.querySelector<HTMLElement>('#owner-field')!.hidden = !anonymous;
  document.querySelector<HTMLElement>('#anonymous-hint')!.hidden = !anonymous;
  document.querySelector<HTMLElement>('#anonymous-back')!.hidden = !anonymous;
  lobby.setAttribute('aria-labelledby', anonymous ? 'create-title' : 'list-title');
  accountName.disabled = next !== 'register';
  accountName.required = next === 'register';
  document.querySelector<HTMLElement>('#account-name-field')!.hidden = next !== 'register';
  password.autocomplete = next === 'register' ? 'new-password' : 'current-password';
  document.querySelector<HTMLElement>('#account-submit')!.textContent = next === 'register' ? 'Зарегистрироваться' : 'Войти';
  document.querySelector<HTMLElement>('#welcome-title')!.textContent = {
    access: 'Добро пожаловать', guest: 'Войти как гость', pass: 'Вход по пропуску',
    login: 'Войти', register: 'Регистрация', anonymous: 'Новая встреча',
  }[next];
  menu();
  const first = next === 'pass' ? token : next === 'guest' ? meetingID.value ? displayName : meetingID
    : next === 'login' || next === 'register' ? email : anonymous ? ownerName
    : !returnAccount.hidden ? returnAccount : !returnAnonymous.hidden ? returnAnonymous
    : document.querySelector<HTMLButtonElement>('#account-login')!;
  focus(first);
  if ((next === 'login' || next === 'register' || anonymous) && !cookieContext()) {
    notify('Для входа и создания встречи откройте страницу через HTTPS или на localhost / 127.0.0.1.');
  }
}

// Bootstrap never replaces a form opened while the request was in flight.
async function bootstrap(auto = false) {
  const request = ++bootstrapRequest;
  const generation = epoch;
  const initialMode = mode;
  capabilities = undefined;
  menu();
  notify();
  bootstrapRetry.hidden = true;
  if (!cookieContext()) return;
  bootstrapRetry.disabled = true;
  try {
    const value = await Api.session();
    if (request !== bootstrapRequest || generation !== epoch || mode !== initialMode || session || paused) return;
    capabilities = value;
    menu();
    const profiles = [value.account, value.anonymous].filter(value => value !== null);
    if (auto && profiles.length === 1) await run(() => load(new Api(profiles[0]!)));
  } catch {
    if (request !== bootstrapRequest || generation !== epoch || mode !== initialMode || session || paused) return;
    capabilities = undefined;
    menu();
    bootstrapRetry.hidden = false;
    notify('Не удалось загрузить настройки входа. Входы доступны. Нажмите «Повторить».');
  } finally {
    if (request === bootstrapRequest) bootstrapRetry.disabled = false;
  }
}

function disconnect(s: Session) {
  s.watch++;
  window.clearTimeout(s.retry);
  s.retry = undefined;
  s.stop?.();
  s.stop = undefined;
}

function reset(keepFragment = false) {
  if (session) disconnect(session);
  session = undefined;
  epoch++;
  operation++;
  busy = false;
  nextFocus = undefined;
  header.inert = lobby.inert = welcome.inert = false;
  lobby.removeAttribute('aria-busy');
  welcome.removeAttribute('aria-busy');
  list.replaceChildren();
  more.onclick = null;
  more.hidden = true;
  create.reset();
  login.reset();
  guest.reset();
  account.reset();
  meetingID.value = displayName.value = token.value = file.value = '';
  email.value = password.value = accountName.value = ownerName.value = title.value = '';
  for (const input of Object.values(defaults)) input.checked = false;
  for (const input of [meetingID, displayName, email, password, accountName, ownerName]) input.setCustomValidity('');
  for (const control of controls) control.disabled = false;
  capabilities = undefined;
  bootstrapRetry.hidden = true;
  recovering(false);
  if (!keepFragment) history.replaceState(null, '', location.pathname + location.search);
  document.querySelector('#user')!.textContent = '';
  lobby.hidden = profile.hidden = true;
  welcome.hidden = false;
  header.hidden = false;
  notify();
  form();
}

function goHome() {
  reset();
  void bootstrap();
}

async function logout() {
  const s = session;
  if (s?.kind === 'account') {
    await s.api.logout();
    if (session !== s || paused) return;
  }
  goHome();
}

function recovering(value: boolean) {
  connectionStatus.textContent = value ? 'Восстанавливаем связь…' : '';
  refresh.hidden = !value;
}

// A late API response belongs to its session, never to the next login or call.
async function run(execute: () => Promise<void>) {
  if (busy) return;
  busy = true;
  const id = ++operation;
  const generation = epoch;
  const owner = session;
  const subscription = owner?.watch;
  const active = welcome.hidden ? lobby : welcome;
  notify();
  active.inert = header.inert = true;
  active.setAttribute('aria-busy', 'true');
  for (const control of controls) control.disabled = true;
  try { await execute(); }
  catch (error) {
    if (generation !== epoch || paused || (owner && (session !== owner || owner.inRoom || owner.watch !== subscription))) return;
    password.value = '';
    if (error instanceof RequestError && error.expired) {
      reset();
      notify('Срок входа истёк. Войдите снова.');
    } else {
      if (error instanceof RequestError && error.status === 409 && session) {
        void synchronize(session).catch(() => {});
      }
      notify(error instanceof RequestError ? error.message : 'Не удалось выполнить запрос. Проверьте соединение и доступность API.');
    }
  } finally {
    if (id === operation) {
      active.removeAttribute('aria-busy');
      active.inert = header.inert = false;
      busy = false;
      for (const control of controls) control.disabled = false;
      const target = nextFocus;
      nextFocus = undefined;
      if (!paused) target?.focus();
    }
  }
}

function advanced(before: State | undefined, after: State): State {
  if (before === 'ended' || before === 'cancelled' || before === 'live' && after === 'scheduled') return before;
  return after;
}

const labels = { scheduled: 'Запланирована', live: 'В эфире', ended: 'Завершена', cancelled: 'Отменена' };

function upsert(s: Session, meeting: Meeting) {
  const old = s.rows.get(meeting.meeting_id);
  const state = advanced(old?.meeting.states.meeting_state, meeting.states.meeting_state);
  const current = advanced(state, s.states.get(meeting.meeting_id) ?? state);
  const value = { ...meeting, states: { meeting_state: current } };
  if (old && old.meeting.title === value.title && old.meeting.states.meeting_state === current) {
    old.meeting = value;
    return old;
  }
  const element = card(s, value);
  const row = { meeting: value, element };
  s.rows.set(meeting.meeting_id, row);
  old?.element.replaceWith(element);
  return row;
}

async function open(s: Session, id: string) {
  if (!window.isSecureContext) throw new RequestError('Для звонка откройте страницу через HTTPS или на 127.0.0.1.');
  const meeting = s.rows.get(id)!.meeting;
  const connection = await s.api.join(meeting);
  if (session !== s || paused || s.inRoom) return;
  s.inRoom = true;
  disconnect(s);
  lobby.hidden = header.hidden = true;
  await enterRoom(meeting, connection, message => {
    if (session !== s) return;
    s.inRoom = false;
    header.hidden = false;
    lobby.hidden = false;
    welcome.hidden = true;
    notify(message);
    resume(s);
  }, message => { if (session === s && s.inRoom) notify(message); });
}

function card(s: Session, meeting: Meeting): HTMLElement {
  const item = document.createElement('article');
  const state = meeting.states.meeting_state;
  const manages = s.canCreate || s.ownedMeetingID === meeting.meeting_id;
  const status = document.createElement('small');
  status.className = state;
  status.textContent = state === 'scheduled' && !manages ? 'Ждём начала встречи' : labels[state];
  const name = document.createElement('h2');
  name.textContent = meeting.title;
  const id = document.createElement('code');
  id.textContent = meeting.meeting_id;
  item.append(status, name, id);
  const actions = document.createElement('div');
  function action(label: string, execute: () => Promise<void>) {
    const button = document.createElement('button');
    button.className = actions.childElementCount ? 'quiet' : 'primary';
    button.textContent = label;
    button.onclick = () => { if (session === s && !s.inRoom) void run(execute); };
    actions.append(button);
  }
  if (state === 'scheduled' && manages) action('Начать и войти', async () => {
    const live = await s.api.transition(s.rows.get(meeting.meeting_id)!.meeting, 'start');
    if (session !== s || s.inRoom) return;
    upsert(s, live);
    await open(s, meeting.meeting_id);
  });
  if (state === 'live') {
    action('Войти во встречу', () => open(s, meeting.meeting_id));
    if (manages) action('Завершить', async () => {
      if (!confirm('Закрыть вход во встречу? Уже подключённые участники должны выйти самостоятельно.')) return;
      const ended = await s.api.transition(s.rows.get(meeting.meeting_id)!.meeting, 'end');
      if (session === s && !s.inRoom) upsert(s, ended);
    });
  }
  if (state === 'scheduled' && s.ownedMeetingID === meeting.meeting_id) action('Отменить', async () => {
    if (!confirm('Отменить встречу?')) return;
    const cancelled = await s.api.transition(s.rows.get(meeting.meeting_id)!.meeting, 'cancel');
    if (session === s && !s.inRoom) upsert(s, cancelled);
  });
  if (manages && (state === 'scheduled' || state === 'live')) {
    action('Скопировать ссылку', async () => {
      const link = `${location.origin}/#meeting=${encodeURIComponent(meeting.meeting_id)}`;
      try { await navigator.clipboard.writeText(link); }
      catch {
        if (session !== s || s.inRoom) return;
        let output = item.querySelector<HTMLElement>('.share-link');
        if (!output) { output = document.createElement('code'); output.className = 'share-link'; item.append(output); }
        output.textContent = link;
      }
    });
    const hint = document.createElement('p');
    hint.textContent = 'Войти сможет любой, кто знает ID встречи';
    item.append(hint);
  }
  if (actions.childElementCount) item.append(actions);
  return item;
}

function pagination(s: Session) {
  more.hidden = !s.cursor;
  more.onclick = s.cursor ? () => void run(() => enqueue(s, async () => {
    const generation = s.watch;
    const page = await s.api.list(s.cursor!);
    if (session !== s || s.inRoom || paused || generation !== s.watch) return;
    for (const meeting of page.items) {
      const existing = s.rows.has(meeting.meeting_id);
      const row = upsert(s, meeting);
      if (!existing) list.append(row.element);
    }
    s.cursor = page.next_cursor;
    pagination(s);
  })) : null;
}

function enqueue(s: Session, execute: () => Promise<void>): Promise<void> {
  const result = s.queue.then(() => {
    if (session === s && !s.inRoom && !paused) return execute();
  });
  s.queue = result.catch(() => {});
  return result;
}

function synchronize(s: Session, restore = true): Promise<void> {
  s.again = true;
  if (s.syncing) return s.syncing;
  const result = enqueue(s, async () => {
    while (s.again && session === s && !s.inRoom && !paused) {
      s.again = false;
      const generation = s.watch;
      const previous = [...s.rows.keys()];
      const last = previous.at(-1);
      const found = new Map<string, Meeting>();
      const cursors = new Set<string>();
      let cursor: string | undefined;
      let next: string | null = null;
      do {
        let page: Page;
        try { page = await s.api.list(cursor); }
        catch (error) {
          if (session !== s || s.inRoom || paused) return;
          if (generation !== s.watch) { s.again = true; break; }
          throw error;
        }
        if (session !== s || s.inRoom || paused) return;
        if (generation !== s.watch) { s.again = true; break; }
        for (const meeting of page.items) if (!found.has(meeting.meeting_id)) found.set(meeting.meeting_id, meeting);
        next = page.next_cursor;
        if (!last || found.has(last) || !next) break;
        if (cursors.has(next)) throw new Error('Repeated cursor');
        cursors.add(next);
        cursor = next;
      } while (true);
      if (generation !== s.watch) continue;
      // A create committed during the scan must survive an older page response.
      const order = [...s.local].filter(id => !found.has(id) && s.rows.has(id));
      order.push(...found.keys());
      for (const meeting of found.values()) upsert(s, meeting);
      const keep = new Set(order);
      for (const [id, row] of s.rows) if (!keep.has(id)) { row.element.remove(); s.rows.delete(id); }
      if (!order.length) {
        list.textContent = s.canCreate ? 'Создайте первую встречу.' : 'Нет доступной встречи. Уточните пропуск у организатора.';
      } else {
        if (!list.childElementCount) list.textContent = '';
        for (let index = 0; index < order.length; index++) {
          const element = s.rows.get(order[index])!.element;
          if (list.children[index] !== element) list.insertBefore(element, list.children[index] ?? null);
        }
      }
      // Rebuild Map order so the next sync remembers the actual loaded depth.
      s.rows = new Map(order.map(id => [id, s.rows.get(id)!]));
      s.cursor = next;
      pagination(s);
    }
  });
  s.syncing = result.catch(error => {
    if (session === s && !s.inRoom && !paused) {
      if (error instanceof RequestError && error.expired) {
        reset();
        notify('Срок входа истёк. Войдите снова.');
      } else {
        recovering(true);
        if (restore) {
          disconnect(s);
          const delay = Math.min(15, 2 ** Math.min(s.attempt++, 4)) * 1000 * (1 + Math.random() * .2);
          s.retry = window.setTimeout(() => { s.retry = undefined; watch(s); }, delay);
        }
      }
    }
    throw error;
  }).finally(() => { s.syncing = undefined; });
  return s.syncing;
}

function watch(s: Session) {
  if (session !== s || s.inRoom || paused || s.stop || s.retry !== undefined) return;
  const generation = ++s.watch;
  const active = () => session === s && !s.inRoom && !paused && generation === s.watch;
  recovering(true);
  s.stop = s.api.watchLobby(async (event: LobbyEvent) => {
    if (!active()) return;
    if (event.type === 'sync') {
      await synchronize(s, false);
      if (active()) { s.attempt = 0; recovering(false); }
    } else {
      const before = s.states.get(event.meeting_id) ?? s.rows.get(event.meeting_id)?.meeting.states.meeting_state;
      s.states.set(event.meeting_id, advanced(before, event.meeting_state));
      const row = s.rows.get(event.meeting_id);
      if (row) upsert(s, row.meeting);
    }
  }, expired => {
    if (!active()) return;
    if (expired) { reset(); notify('Срок входа истёк. Войдите снова.'); }
    else recovering(true);
  });
}

function resume(s: Session) {
  if (s.kind) {
    void synchronize(s).then(() => {
      if (session === s && !paused && !s.inRoom) watch(s);
    }).catch(() => {});
  } else watch(s);
}

async function load(api: Api) {
  const generation = epoch;
  const page = await api.list();
  if (generation !== epoch || paused) return;
  const user = api.profile();
  if (session) disconnect(session);
  const s: Session = { api, canCreate: user.kind === 'account' || !user.kind && !!user.organizer && !user.meeting_id,
    kind: user.kind, ownedMeetingID: user.kind === 'anonymous' ? user.meeting_id : undefined,
    inRoom: false, watch: 0, attempt: 0, rows: new Map(), states: new Map(),
    local: new Set(), cursor: page.next_cursor, queue: Promise.resolve(), again: false };
  session = s;
  login.reset();
  token.value = file.value = password.value = '';
  create.hidden = !s.canCreate;
  meetings.hidden = false;
  ownerName.disabled = ownerName.hidden = true;
  ownerName.required = false;
  document.querySelector<HTMLElement>('#owner-field')!.hidden = true;
  document.querySelector<HTMLElement>('#anonymous-hint')!.hidden = true;
  document.querySelector<HTMLElement>('#anonymous-back')!.hidden = true;
  lobby.setAttribute('aria-labelledby', 'list-title');
  document.querySelector<HTMLElement>('#lobby-hint')!.textContent = 'Встреча завершится через 3 минуты после выхода всех участников'
    + (s.ownedMeetingID ? '. На запуск — 24 часа, в эфире — до 3 часов. Управление сохранится только в этом браузере.' : '.');
  exit.textContent = s.kind === 'anonymous' ? 'На главную' : 'Выйти';
  home.hidden = s.kind === 'anonymous';
  document.querySelector('#user')!.textContent = participantLabel(user.sub, user.display_name ? { [user.sub]: user.display_name } : undefined);
  welcome.hidden = true;
  lobby.hidden = profile.hidden = false;
  list.replaceChildren();
  for (const meeting of page.items) {
    if (!s.rows.has(meeting.meeting_id)) list.append(upsert(s, meeting).element);
  }
  if (!s.rows.size) list.textContent = s.canCreate ? 'Создайте первую встречу.' : 'Нет доступной встречи. Уточните пропуск у организатора.';
  pagination(s);
  watch(s);
}

async function signIn(value: string) {
  const pass = value.trim();
  if (!/^[\w-]+\.[\w-]+\.[\w-]+$/.test(pass)) throw new RequestError('Нужен личный пропуск API в формате JWT.');
  await load(new Api(pass));
}

login.onsubmit = event => { event.preventDefault(); void run(() => signIn(token.value)); };
guest.onsubmit = event => {
  event.preventDefault();
  void run(async () => {
    const id = meetingID.value.trim();
    const name = normalizeDisplayName(displayName.value);
    const idError = validID(id) ? '' : 'Проверьте ID встречи.';
    const nameError = validDisplayName(name) ? '' : 'Укажите имя от 1 до 64 символов.';
    meetingID.setCustomValidity(idError);
    displayName.setCustomValidity(nameError);
    if (idError || nameError) {
      focus(idError ? meetingID : displayName);
      throw new RequestError(idError || nameError);
    }
    const generation = epoch;
    try {
      const api = await Api.guest(id, name);
      if (generation === epoch && !paused) await load(api);
    } catch (error) {
      if (error instanceof RequestError && error.status === 404) throw new RequestError('Встреча не найдена. Проверьте ID.');
      if (error instanceof RequestError && error.status === 409) throw new RequestError('Встреча уже завершена или отменена.');
      throw error;
    }
  });
};
meetingID.oninput = () => meetingID.setCustomValidity('');
displayName.oninput = () => displayName.setCustomValidity('');
document.querySelector<HTMLButtonElement>('#use-pass')!.onclick = () => form('pass');
document.querySelector<HTMLButtonElement>('#use-guest')!.onclick = () => form('guest');
document.querySelector<HTMLButtonElement>('#account-login')!.onclick = () => form('login');
document.querySelector<HTMLButtonElement>('#account-register')!.onclick = () => form('register');
for (const selector of ['#guest-back', '#pass-back', '#account-back', '#anonymous-back']) {
  document.querySelector<HTMLButtonElement>(selector)!.onclick = () => {
    form();
    void bootstrap();
  };
}
anonymousCreate.onclick = () => {
  if (capabilities?.allow_anonymous_meetings && !capabilities.anonymous) form('anonymous');
};
bootstrapRetry.onclick = () => { void bootstrap(); };
returnAccount.onclick = () => {
  const value = capabilities?.account;
  if (value) void run(() => load(new Api(value)));
};
returnAnonymous.onclick = () => {
  const value = capabilities?.anonymous;
  if (value) void run(() => load(new Api(value)));
};
account.onsubmit = event => {
  event.preventDefault();
  void run(async () => {
    requireCookies();
    const register = mode === 'register';
    const name = register ? normalizeDisplayName(accountName.value) : '';
    const secret = password.value;
    password.value = '';
    const nameError = register && !validDisplayName(name) ? 'Укажите имя от 1 до 64 символов.' : '';
    const length = [...secret].length;
    const passwordError = length < 12 || length > 128 ? 'Пароль должен содержать от 12 до 128 символов.' : '';
    accountName.setCustomValidity(nameError);
    password.setCustomValidity(passwordError);
    if (nameError || passwordError) {
      focus(nameError ? accountName : password);
      throw new RequestError(nameError || passwordError);
    }
    const generation = epoch;
    const api = register ? await Api.register(email.value.trim(), secret, name) : await Api.login(email.value.trim(), secret);
    if (generation === epoch && !paused) await load(api);
  });
};
for (const input of [email, password, accountName, ownerName]) input.oninput = () => input.setCustomValidity('');
document.querySelector<HTMLButtonElement>('#choose')!.onclick = () => file.click();
file.onchange = () => {
  const selected = file.files?.[0];
  if (!selected) return;
  void run(async () => {
    const generation = epoch;
    if (selected.size > 4096) throw new RequestError('Файл слишком большой для пропуска.');
    const value = await selected.text();
    if (generation === epoch) await signIn(value);
  });
};
create.onsubmit = event => {
  event.preventDefault();
  void run(async () => {
    const s = session;
    const name = title.value.trim();
    if (!name) throw new RequestError('Укажите название встречи.');
    const permissions = { microphone: defaults.microphone.checked, camera: defaults.camera.checked, screen: defaults.screen.checked };
    if (!s && mode === 'anonymous') {
      requireCookies();
      if (!navigator.locks) throw new RequestError('Для создания без регистрации нужен современный браузер с поддержкой Web Locks.');
      const owner = normalizeDisplayName(ownerName.value);
      const invalid = validDisplayName(owner) ? '' : 'Укажите имя от 1 до 64 символов.';
      ownerName.setCustomValidity(invalid);
      if (invalid) { focus(ownerName); throw new RequestError(invalid); }
      const generation = epoch;
      try {
        const api = await Api.anonymous(name, owner, permissions);
        if (generation === epoch && !paused) await load(api);
      } catch (error) {
        if (generation !== epoch || paused) return;
        if (error instanceof RequestError && error.expired) throw error;
        if (error instanceof RequestError && error.code === 'anonymous_disabled') {
          goHome();
          notify('Создание встреч без регистрации отключено.');
        } else if (error instanceof RequestError && error.status === 401) {
          throw new RequestError('Для создания встречи разрешите cookie сайта в этом браузере и попробуйте снова.');
        } else if ((error instanceof RequestError && error.code === 'anonymous_exists')
          || !(error instanceof RequestError) || !error.status || error.status >= 500) {
          // A lost creation response is not a reason to insert another meeting.
          const exists = error instanceof RequestError && error.code === 'anonymous_exists';
          try {
            const value = await Api.session();
            if (generation !== epoch || paused || session) return;
            capabilities = value;
            if (exists && value.anonymous) await load(new Api(value.anonymous));
            else {
              form();
              menu();
              notify(value.anonymous ? 'Встреча сохранена. Нажмите «Вернуться к своей встрече».'
                : 'Результат создания не подтверждён. Проверьте соединение и настройки cookie перед новой попыткой.');
            }
          } catch (recoveryError) {
            if (generation !== epoch || paused || session) return;
            if (recoveryError instanceof RequestError && recoveryError.expired) throw recoveryError;
            form();
            capabilities = undefined;
            menu();
            bootstrapRetry.hidden = false;
            notify('Не удалось проверить результат создания. Нажмите «Повторить», прежде чем создавать встречу снова.');
          }
        } else throw error;
      }
      return;
    }
    if (!s || !s.canCreate) return;
    const meeting = await s.api.create(name, permissions);
    if (session !== s || s.inRoom) return;
    s.local.add(meeting.meeting_id);
    if (!list.childElementCount) list.textContent = '';
    const row = upsert(s, meeting);
    list.prepend(row.element);
    s.rows = new Map([[meeting.meeting_id, row], ...[...s.rows].filter(([id]) => id !== meeting.meeting_id)]);
    create.reset();
  });
};
refresh.onclick = () => {
  const s = session;
  if (s) void run(async () => {
    await synchronize(s);
    if (session === s && !s.inRoom && !paused) recovering(false);
  });
};
exit.onclick = () => { void run(logout); };
home.onclick = () => goHome();
notice.querySelector('button')!.onclick = () => notify();
window.addEventListener('pagehide', () => {
  paused = true;
  epoch++;
  operation++;
  busy = false;
  nextFocus = undefined;
  header.inert = lobby.inert = welcome.inert = false;
  lobby.removeAttribute('aria-busy');
  welcome.removeAttribute('aria-busy');
  for (const control of controls) control.disabled = false;
  password.value = '';
  if (session) disconnect(session);
});
window.addEventListener('pageshow', () => {
  paused = false;
  if (session && !session.inRoom) resume(session);
});
function showInvitation(fragment: URLSearchParams) {
  const id = fragment.get('meeting')!;
  const valid = validID(id) && fragment.getAll('meeting').length === 1;
  meetingID.value = valid ? id : '';
  form('guest');
  if (!valid) notify('Проверьте ID встречи.');
}

// Pasting an invitation into an open tab changes only the fragment. Leave the
// saved cookies untouched and invalidate pending work just as on a fresh page.
window.addEventListener('hashchange', () => {
  if (session?.inRoom || paused) return;
  const fragment = new URLSearchParams(location.hash.slice(1));
  if (fragment.has('meeting')) {
    reset(true);
    showInvitation(fragment);
  } else if (!location.hash) goHome();
});
const fragment = new URLSearchParams(location.hash.slice(1));
if (fragment.has('meeting')) showInvitation(fragment);
else {
  form();
  void bootstrap(true);
}
