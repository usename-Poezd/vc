import { Api, type Meeting, type Mode, RequestError, type Role } from './api';
import { enterRoom } from './room';

const header = document.querySelector('header')!;
const profile = document.querySelector<HTMLElement>('#profile')!;
const welcome = document.querySelector<HTMLElement>('#welcome')!;
const login = document.querySelector<HTMLFormElement>('#login')!;
const token = document.querySelector<HTMLInputElement>('#token')!;
const file = document.querySelector<HTMLInputElement>('#passfile')!;
const notice = document.querySelector<HTMLElement>('#notice')!;

const lobby = document.querySelector<HTMLElement>('#lobby')!;
const create = document.querySelector<HTMLFormElement>('#create')!;
const title = document.querySelector<HTMLInputElement>('#title')!;
const scenario = document.querySelector<HTMLSelectElement>('#scenario')!;
const mode = document.querySelector<HTMLSelectElement>('#mode')!;
const list = document.querySelector<HTMLElement>('#list')!;
const more = document.querySelector<HTMLButtonElement>('#more')!;

let session: Api | undefined;
let busy = false;

function notify(message = '') {
  notice.querySelector('span')!.textContent = message;
  notice.hidden = !message;
}

function logout(duringCall = false) {
  session = undefined;
  list.replaceChildren();
  more.onclick = null;
  create.reset();
  login.reset();
  document.querySelector('#user')!.textContent = '';

  lobby.hidden = profile.hidden = true;
  welcome.hidden = duringCall;
  notify();
  if (!duringCall) token.focus();
}

// Последовательная отправка не допускает двойного создания встречи и двух
// параллельных join. Выход из самой WebRTC-комнаты от этого флага не зависит.
async function run(operation: () => Promise<void>) {
  if (busy) return;
  busy = true;
  notify();

  const active = welcome.hidden ? lobby : welcome;
  active.inert = header.inert = true;
  active.setAttribute('aria-busy', 'true');

  try {
    await operation();
  } catch (error) {
    if (error instanceof RequestError) {
      if (error.expired) logout();
      notify(error.message);
    } else {
      notify('Не удалось выполнить запрос. Проверьте соединение и доступность API.');
    }
  } finally {
    active.removeAttribute('aria-busy');
    active.inert = header.inert = false;
    busy = false;
  }
}

async function open(meeting: Meeting, role: Role) {
  if (!window.isSecureContext) {
    throw new RequestError('Для звонка откройте страницу через HTTPS или на 127.0.0.1.');
  }

  const api = session!;
  const connection = await api.join(meeting, role);
  lobby.hidden = header.hidden = true;

  await enterRoom(meeting, connection, api, message => {
    header.hidden = false;
    lobby.hidden = !session;
    welcome.hidden = !!session;
    notify(message);
  }, notify, () => logout(true));
}

const labels = {
  scheduled: 'Запланирована', live: 'В эфире', ended: 'Завершена', cancelled: 'Отменена',
};

function card(meeting: Meeting, host: boolean) {
  const item = document.createElement('article');
  const state = meeting.states.meeting_state;
  const format = meeting.scenario === 'lecture' ? 'Лекция' : 'Собеседование';

  const status = document.createElement('small');
  status.className = state;
  const conference = meeting.mode === 'conference';
  status.textContent = `${labels[state]} · ${conference ? 'Конференция' : 'Вебинар'} · ${format}`;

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
    button.onclick = () => void run(execute);
    actions.append(button);
  }

  if (state === 'scheduled' && host) {
    action('Начать и войти', async () => {
      const live = await session!.transition(meeting, 'start');
      // Если после старта сорвётся join, останется вход в уже активную встречу.
      item.replaceWith(card(live, host));
      await open(live, 'speaker');
    });
  }

  if (state === 'live') {
    action(conference ? 'Войти как спикер' : 'Войти во встречу',
      () => open(meeting, conference || host ? 'speaker' : 'viewer'));
    if (conference) action('Войти зрителем', () => open(meeting, 'viewer'));
    if (host) {
      action('Завершить', async () => {
        if (!confirm('Закрыть вход во встречу? Уже подключённые участники должны выйти самостоятельно.')) return;
        item.replaceWith(card(await session!.transition(meeting, 'end'), host));
      });
    } else if (!conference) {
      action('Войти как спикер', () => open(meeting, 'speaker'));
    }
  }

  if (actions.childElementCount) item.append(actions);
  return item;
}

async function load(api: Api, cursor?: string) {
  const page = await api.list(cursor);
  const user = api.profile();
  session = api;

  create.hidden = !user.organizer;
  document.querySelector('#user')!.textContent = user.sub;
  welcome.hidden = true;
  lobby.hidden = profile.hidden = false;

  if (!cursor) list.replaceChildren();
  for (const meeting of page.items) list.append(card(meeting, !!user.organizer));
  if (!list.childElementCount) {
    list.textContent = user.organizer ? 'Создайте первую встречу.' : 'Нет доступной встречи. Уточните пропуск у организатора.';
  }

  const next = page.next_cursor;
  more.hidden = !next;
  more.onclick = next ? () => void run(() => load(api, next)) : null;
}

async function signIn(value: string) {
  const pass = value.trim();
  if (!/^[\w-]+\.[\w-]+\.[\w-]+$/.test(pass)) {
    throw new RequestError('Нужен личный пропуск API в формате JWT.');
  }

  await load(new Api(pass));
}

login.onsubmit = event => {
  event.preventDefault();
  const pass = token.value;
  login.reset();
  void run(() => signIn(pass));
};

document.querySelector<HTMLButtonElement>('#choose')!.onclick = () => file.click();
file.onchange = () => {
  const selected = file.files?.[0];
  login.reset();
  if (!selected) return;

  void run(async () => {
    if (selected.size > 4096) throw new RequestError('Файл слишком большой для пропуска.');
    await signIn(await selected.text());
  });
};

create.onsubmit = event => {
  event.preventDefault();
  void run(async () => {
    const name = title.value.trim();
    if (!name) throw new RequestError('Укажите название встречи.');

    const meeting = await session!.create(name, scenario.value, mode.value as Mode);
    if (!list.childElementCount) list.replaceChildren();
    list.prepend(card(meeting, true));
    create.reset();
  });
};

document.querySelector<HTMLButtonElement>('#refresh')!.onclick = () => void run(() => load(session!));
document.querySelector<HTMLButtonElement>('#logout')!.onclick = () => logout();
notice.querySelector('button')!.onclick = () => notify();
