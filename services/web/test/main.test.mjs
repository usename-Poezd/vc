import assert from 'node:assert/strict';
import { test } from 'node:test';
import { browser, flush, load, webSockets } from './helpers.mjs';

const identity = await load('identity');
const apiModule = await load('api', { './identity': identity });
const meeting = (id = 'meeting', state = 'scheduled') => ({ meeting_id: id, title: `Встреча ${id}`,
  default_permissions: { microphone: false, camera: false, screen: false }, states: { meeting_state: state } });
const deferred = () => { let resolve, reject; const promise = new Promise((yes, no) => { resolve = yes; reject = no; }); return { promise, resolve, reject }; };
const error = (status, code, message = 'Отказ') => new Response(JSON.stringify({ error: { message, code } }), { status });
const browserSession = (kind = 'account', id = 'ABCDEF') => ({
  kind, session_id: `ses_${kind}_${id}`, sub: `${kind === 'account' ? 'acct' : 'anon'}_${id}`,
  display_name: 'Анна', expires_at: '2099-01-01T00:00:00Z', ...(kind === 'anonymous' && { meeting_id: `mtg_${id}` }),
});
const emptyBootstrap = () => ({ allow_anonymous_meetings: false, account: null, anonymous: null });
const pass = profile => `header.${Buffer.from(JSON.stringify(profile)).toString('base64url')}.signature`;
const submit = element => element.onsubmit({ preventDefault() {} });
const button = (card, label) => card.children.find(child => child.tagName === 'div')?.children.find(item => item.textContent === label);
const buttons = card => card.children.find(child => child.tagName === 'div')?.children.map(item => item.textContent) ?? [];

async function setup({ items = [], host = true, login = true, hash = '', file = false,
  bootstrap = emptyBootstrap(), locks = true, origin = 'https://meet.example' } = {}) {
  const dom = browser();
  window.isSecureContext = true;
  Object.assign(location, { origin, protocol: new URL(origin).protocol, host: new URL(origin).host, hash });
  const sockets = webSockets();
  const requests = [], joins = [], creates = [], rooms = [], copies = [];
  const token = pass({ sub: host ? 'teacher' : 'guest_ABCDEF', organizer: host, ...(!host && { display_name: 'Анна' }) });
  const lockNames = [];
  Object.defineProperty(globalThis, 'navigator', { configurable: true, value: {
    clipboard: { async writeText(link) { copies.push(link); } },
    ...(locks && { locks: { async request(name, execute) { lockNames.push(name); return execute(); } } }),
  } });
  const controls = {
    session: async () => typeof bootstrap === 'function' ? bootstrap() : bootstrap,
    register: async body => ({ ...browserSession(), display_name: body.display_name }),
    login: async () => browserSession(),
    logout: async () => new Response(null, { status: 204 }),
    prepare: async () => ({ session_id: 'ses_prepared' }),
    anonymous: async () => browserSession('anonymous'),
    list: async () => ({ items, next_cursor: null }),
    guest: async () => ({ token }),
    join: async () => ({ node_id: 'edge', ws_url: 'wss://edge', token: 'join', audio_mode: 'native' }),
    transition: async (id, action) => meeting(id, action === 'start' ? 'live' : action === 'cancel' ? 'cancelled' : 'ended'),
    create: async (title, defaults) => ({ ...meeting(`created_${creates.length}`), title, default_permissions: defaults }),
  };
  globalThis.fetch = async (url, options) => {
    const request = { url, ...options };
    requests.push(request);
    const path = new URL(url, location.origin);
    const parts = path.pathname.split('/');
    let value;
    if (path.pathname === '/v1/auth/session') value = await controls.session();
    else if (path.pathname === '/v1/auth/register') value = await controls.register(JSON.parse(options.body));
    else if (path.pathname === '/v1/auth/login') value = await controls.login(JSON.parse(options.body));
    else if (path.pathname === '/v1/auth/logout') value = await controls.logout();
    else if (path.pathname === '/v1/auth/prepare-anonymous') value = await controls.prepare();
    else if (path.pathname === '/v1/anonymous-meetings') value = await controls.anonymous(JSON.parse(options.body));
    else if (path.pathname.endsWith('/guest')) value = await controls.guest(JSON.parse(options.body));
    else if (options.method === 'GET') value = await controls.list(path.searchParams.get('cursor') ?? undefined);
    else if (path.pathname.endsWith('/join')) { joins.push(parts[3]); value = await controls.join(parts[3]); }
    else if (parts[4]) value = await controls.transition(parts[3], parts[4]);
    else {
      const body = JSON.parse(options.body);
      creates.push([body.title, body.default_permissions]);
      value = await controls.create(body.title, body.default_permissions);
    }
    return value instanceof Response ? value : Response.json(value);
  };
  await load('main', { './api': apiModule, './identity': identity, './room': { async enterRoom(...args) { rooms.push(args); } } });
  await flush();
  if (login) {
    if (file) {
      dom.get('#passfile').files = [{ size: token.length, text: async () => token }];
      dom.get('#passfile').onchange();
    } else { dom.get('#token').value = token; submit(dom.get('#login')); }
    await flush();
  }
  return { ...dom, controls, requests, joins, creates, rooms, copies, sockets, token, lockNames,
    card: id => dom.get('#list').children.find(card => card.children[2]?.textContent === id),
    async sync(socket = sockets.at(-1)) { socket.open(); socket.message({ type: 'sync' }); await flush(); },
    async state(id, state, socket = sockets.at(-1)) { socket.message({ type: 'state', meeting_id: id, meeting_state: state }); await flush(); },
    async retry() { const timer = [...dom.timers.values()].find(fn => fn.delay >= 1000 && fn.delay <= 18000); assert.ok(timer); await dom.tick(timer.delay); },
  };
}

for (const host of [false, true]) {
  test(`live meeting has one explicit role-free entry (host=${host})`, async () => {
    const app = await setup({ items: [meeting('meeting', 'live')], host });
    assert.deepEqual(buttons(app.card('meeting')), host ? ['Войти во встречу', 'Завершить', 'Скопировать ссылку'] : ['Войти во встречу']);
    assert.equal(app.joins.length, 0);
    await app.sync();
    assert.equal(app.sockets.length, 1);
    button(app.card('meeting'), 'Войти во встречу').onclick(); await flush();
    assert.deepEqual(app.joins, ['meeting']);
    assert.equal(app.rooms.length, 1);
    assert.equal(app.sockets[0].closed, true);
  });
}

test('guest link only prefills ID and focuses name; form normalizes Go whitespace without issuing until submit', async () => {
  const app = await setup({ login: false, host: false, hash: '#meeting=mtg_one' });
  assert.equal(app.get('#meeting-id').value, 'mtg_one');
  assert.equal(document.activeElement, app.get('#display-name'));
  assert.equal(app.get('#guest').hidden, false);
  assert.equal(app.get('#login').hidden, true);
  assert.equal(app.requests.length, 0);
  app.get('#display-name').value = '\u0085 Анна \u0085';
  submit(app.get('#guest')); await flush();
  assert.deepEqual(JSON.parse(app.requests[0].body), { display_name: 'Анна' });
  assert.equal(app.requests[0].headers.Authorization, undefined);
  assert.equal(app.requests[1].headers.Authorization, `Bearer ${app.token}`);
  assert.equal(app.get('#user').textContent, 'Анна · гость ABCDEF');
  assert.equal(app.joins.length, 0);
  assert.equal(location.hash, '#meeting=mtg_one');
});

test('same-tab invitation leaves the saved account intact and waits for explicit guest entry', async () => {
  const account = browserSession();
  const app = await setup({ login: false, items: [meeting()], bootstrap: { ...emptyBootstrap(), account } });
  await app.sync();
  const before = app.requests.length;
  location.hash = '#meeting=mtg_invited';
  await app.dispatch('hashchange');
  assert.equal(app.sockets[0].closed, true);
  assert.equal(app.get('#guest').hidden, false);
  assert.equal(app.get('#meeting-id').value, 'mtg_invited');
  assert.equal(document.activeElement, app.get('#display-name'));
  assert.equal(app.requests.length, before);
  location.hash = '#meeting=mtg_invited&meeting=other';
  await app.dispatch('hashchange');
  assert.equal(app.get('#meeting-id').value, '');
  assert.match(app.get('#notice').querySelector('span').textContent, /Проверьте ID/);
  assert.equal(app.requests.length, before);
  location.hash = '';
  await app.dispatch('hashchange');
  assert.equal(app.get('#return-account').hidden, false);
  assert.equal(app.requests.some(request => request.url === '/v1/auth/logout'), false);
});

test('invalid link and invalid guest fields stay editable and keep entered data', async () => {
  const app = await setup({ login: false, hash: '#meeting=bad.id' });
  assert.match(app.get('#notice').querySelector('span').textContent, /Проверьте ID/);
  for (const [id, name, field] of [['bad.id', 'Анна', '#meeting-id'], ['mtg_one', 'А'.repeat(65), '#display-name'], ['mtg_one', 'a\u202eb', '#display-name']]) {
    app.get('#meeting-id').value = id;
    app.get('#display-name').value = name;
    submit(app.get('#guest')); await flush();
    assert.ok(app.get(field).validationMessage);
    assert.equal(app.get('#display-name').value, name);
    assert.equal(app.requests.length, 0);
  }
  app.get('#use-pass').onclick();
  assert.equal(app.get('#login').hidden, false);
  assert.equal(document.activeElement, app.get('#token'));
  app.get('#use-guest').onclick();
  assert.equal(app.get('#guest').hidden, false);
});

test('guest accepts FEFF and 64 Unicode scalars, maps issuance errors without clearing input', async () => {
  const app = await setup({ login: false, host: false });
  app.get('#meeting-id').value = 'mtg_one';
  app.get('#display-name').value = '\ufeff' + '😃'.repeat(62) + '\ufeff';
  for (const status of [404, 409]) {
    app.controls.guest = async () => error(status);
    submit(app.get('#guest')); await flush();
    assert.match(app.get('#notice').querySelector('span').textContent, status === 404 ? /Встреча не найдена/ : /уже завершена или отменена/);
    assert.equal([...JSON.parse(app.requests.at(-1).body).display_name].length, 64);
    assert.ok(app.get('#display-name').value.startsWith('\ufeff'));
  }
});

test('JWT and file use the same successful list flow; a failed list never trusts UI profile', async () => {
  const app = await setup({ file: true, items: [meeting()] });
  assert.equal(app.get('#create').hidden, false);
  assert.equal(app.get('#welcome').hidden, true);
  assert.ok(app.card('meeting'));
  app.get('#logout').onclick();
  app.controls.list = async () => error(403);
  app.get('#token').value = app.token;
  submit(app.get('#login')); await flush();
  assert.equal(app.get('#welcome').hidden, false);
  assert.equal(app.sockets.length, 1);
});

test('share contains only origin and ID, falls back to selectable link, and disappears in terminal cards', async () => {
  const app = await setup({ items: [meeting('mtg_one')] });
  button(app.card('mtg_one'), 'Скопировать ссылку').onclick(); await flush();
  assert.deepEqual(app.copies, ['https://meet.example/#meeting=mtg_one']);
  navigator.clipboard.writeText = async () => { throw new Error('denied'); };
  button(app.card('mtg_one'), 'Скопировать ссылку').onclick(); await flush();
  assert.equal(app.card('mtg_one').querySelector('.share-link').textContent, app.copies[0]);
  await app.sync();
  await app.state('mtg_one', 'ended');
  assert.deepEqual(buttons(app.card('mtg_one')), []);
});

test('scheduled guest becomes live without join, duplicate/regressive and unknown pushes preserve other cards and focus', async () => {
  const app = await setup({ host: false, items: [meeting(), meeting('other')] });
  assert.equal(app.card('meeting').children[0].textContent, 'Ждём начала встречи');
  await app.sync();
  const other = app.card('other');
  app.get('#more').focus();
  await app.state('meeting', 'live');
  const live = app.card('meeting');
  assert.equal(live.children[0].textContent, 'В эфире');
  assert.deepEqual(buttons(live), ['Войти во встречу']);
  await app.state('meeting', 'live');
  await app.state('meeting', 'scheduled');
  await app.state('unknown', 'live');
  assert.equal(app.card('meeting'), live);
  assert.equal(app.card('other'), other);
  assert.equal(app.card('unknown'), undefined);
  assert.equal(document.activeElement, app.get('#more'));
  assert.equal(app.joins.length, 0);
  await app.state('meeting', 'ended');
  await app.state('meeting', 'live');
  assert.equal(app.card('meeting').children[0].textContent, 'Завершена');
  assert.deepEqual(buttons(app.card('meeting')), []);
});

test('start and enter keeps authoritative live card when subsequent join fails', async () => {
  const app = await setup({ items: [meeting()] });
  app.controls.join = async () => error(503);
  button(app.card('meeting'), 'Начать и войти').onclick(); await flush();
  assert.equal(app.card('meeting').children[0].textContent, 'В эфире');
  assert.ok(button(app.card('meeting'), 'Войти во встречу'));
  assert.equal(app.rooms.length, 0);
  assert.equal(app.sockets[0].closed, false);
  app.controls.join = async () => ({ node_id: 'edge' });
  button(app.card('meeting'), 'Войти во встречу').onclick(); await flush();
  assert.deepEqual(app.joins, ['meeting', 'meeting']);
  assert.equal(app.rooms.length, 1);
});

test('creation sends three explicit defaults and keeps local creates during a stale paginated sync', async () => {
  const app = await setup({ items: [meeting('old')] });
  const scan = deferred();
  app.controls.list = () => scan.promise;
  app.sockets[0].open(); app.sockets[0].message({ type: 'sync' }); await flush();
  app.get('#title').value = 'Обсуждение';
  app.get('#default-camera').checked = true;
  submit(app.get('#create')); await flush();
  assert.deepEqual(app.creates, [['Обсуждение', { microphone: false, camera: true, screen: false }]]);
  assert.ok(app.card('created_1'));
  scan.resolve({ items: [meeting('old')], next_cursor: null }); await flush();
  assert.deepEqual(app.get('#list').children.map(card => card.children[2].textContent), ['created_1', 'old']);
  assert.equal(app.sockets.length, 1);
});

test('pagination sync follows previous last ID, deduplicates, preserves cursor and merges concurrent pushes', async () => {
  const app = await setup({ login: false });
  const calls = [];
  const pages = new Map([
    [undefined, { items: [meeting('a')], next_cursor: 'first' }],
    ['first', { items: [meeting('b')], next_cursor: 'second' }],
    ['second', { items: [meeting('c')], next_cursor: null }],
  ]);
  app.controls.list = async cursor => { calls.push(cursor); return pages.get(cursor); };
  app.get('#token').value = app.token; submit(app.get('#login')); await flush();
  app.get('#more').onclick(); await flush();
  assert.deepEqual(calls, [undefined, 'first']);
  const scan = deferred();
  app.controls.list = async cursor => { calls.push(cursor); return cursor === undefined ? scan.promise : pages.get(cursor); };
  app.sockets[0].open(); app.sockets[0].message({ type: 'sync' }); await flush();
  await app.state('b', 'live');
  scan.resolve({ items: [meeting('new'), meeting('a')], next_cursor: 'new-page' });
  pages.set('new-page', { items: [meeting('a'), meeting('b')], next_cursor: 'second' });
  await flush();
  assert.deepEqual(app.get('#list').children.map(card => card.children[2].textContent), ['new', 'a', 'b']);
  assert.equal(app.card('b').children[0].textContent, 'В эфире');
  app.get('#more').onclick(); await flush();
  assert.equal(calls.at(-1), 'second');
  assert.ok(app.card('c'));
  assert.equal(app.sockets.length, 1);
});

test('simultaneous sync coalesces one additional scan and does not lose pushes or other-tab create', async () => {
  const app = await setup({ items: [meeting()] });
  const scan = deferred();
  let calls = 0;
  app.controls.list = async () => ++calls === 1 ? scan.promise : { items: [meeting('new'), meeting()], next_cursor: null };
  app.sockets[0].open();
  app.sockets[0].message({ type: 'sync' }); await flush();
  app.sockets[0].message({ type: 'sync' }); app.sockets[0].message({ type: 'sync' });
  await app.state('meeting', 'live');
  scan.resolve({ items: [meeting()], next_cursor: null }); await flush();
  assert.equal(calls, 2);
  assert.ok(app.card('new'));
  assert.equal(app.card('meeting').children[0].textContent, 'В эфире');
  assert.equal(app.sockets.length, 1);
  assert.equal(app.joins.length, 0);
});

test('push and start both outrank a delayed scheduled GET and stale action 409 syncs without retrying join', async () => {
  const app = await setup({ items: [meeting()] });
  const scan = deferred();
  app.controls.list = () => scan.promise;
  app.sockets[0].open(); app.sockets[0].message({ type: 'sync' }); await flush();
  app.controls.join = async () => error(409);
  button(app.card('meeting'), 'Начать и войти').onclick(); await flush();
  scan.resolve({ items: [meeting()], next_cursor: null }); await flush();
  assert.equal(app.card('meeting').children[0].textContent, 'В эфире');
  assert.deepEqual(app.joins, ['meeting']);
  assert.equal(app.rooms.length, 0);
});

test('disconnect on start restores live entry by sync, without polling or autojoin', async () => {
  const app = await setup({ host: false, items: [meeting()] });
  await app.sync();
  app.sockets[0].end(); await flush();
  assert.equal(app.get('#refresh').hidden, false);
  assert.match(app.get('#lobby-status').textContent, /Восстанавливаем/);
  app.controls.list = async () => ({ items: [meeting('meeting', 'live')], next_cursor: null });
  await app.retry(); await app.sync();
  assert.ok(button(app.card('meeting'), 'Войти во встречу'));
  assert.equal(app.get('#refresh').hidden, true);
  assert.equal(app.joins.length, 0);
});

test('sync failure preserves cards then reconnects; expired REST/WS logs out with no retry', async () => {
  for (const failure of ['network', 401, 4401]) {
    const app = await setup({ items: [meeting()] });
    const original = app.card('meeting');
    app.controls.list = async () => { if (failure === 'network') throw new Error('offline'); return error(401); };
    if (failure === 4401) app.sockets[0].end(4401);
    else await app.sync();
    await flush();
    if (failure === 'network') {
      assert.equal(app.card('meeting'), original);
      assert.equal(app.get('#refresh').hidden, false);
      await app.retry();
      assert.equal(app.sockets.length, 2);
      app.get('#logout').onclick();
    } else {
      assert.equal(app.get('#welcome').hidden, false);
      assert.match(app.get('#notice').querySelector('span').textContent, /Срок входа истёк/);
    }
    assert.equal(app.timers.size, 0);
  }
});

test('manual REST refresh failure replaces a pending socket retry without duplicating timers', async () => {
  const app = await setup({ items: [meeting()] });
  await app.sync();
  const old = app.card('meeting');
  app.sockets[0].end(); await flush();
  app.controls.list = async () => { throw new Error('offline'); };
  app.get('#refresh').onclick(); await flush();
  assert.equal(app.card('meeting'), old);
  assert.equal(app.sockets[0].closed, true);
  assert.equal(app.timers.size, 1);
  app.controls.list = async () => ({ items: [meeting('meeting', 'live')], next_cursor: null });
  await app.retry(); await app.sync();
  assert.ok(button(app.card('meeting'), 'Войти во встречу'));
  assert.equal(app.get('#refresh').hidden, true);
  app.get('#logout').onclick();
  assert.equal(app.timers.size, 0);
});

test('logout clears both forms, fragment and retry; old GET/WS cannot change a new session', async () => {
  const app = await setup({ items: [meeting()], hash: '#meeting=meeting' });
  const scan = deferred();
  app.controls.list = () => scan.promise;
  app.sockets[0].open(); app.sockets[0].message({ type: 'sync' }); await flush();
  const late = app.sockets[0].onmessage;
  app.get('#logout').onclick();
  assert.equal(location.hash, '');
  for (const id of ['#meeting-id', '#display-name', '#token', '#passfile']) assert.equal(app.get(id).value, '');
  assert.equal(app.get('#access').hidden, false);
  assert.equal(app.get('#guest').hidden, true);
  app.controls.list = async () => ({ items: [meeting('new')], next_cursor: null });
  app.get('#token').value = app.token; submit(app.get('#login')); await flush();
  scan.resolve(error(401));
  late({ data: JSON.stringify({ type: 'state', meeting_id: 'new', meeting_state: 'ended' }) });
  await flush();
  assert.ok(app.card('new'));
  assert.equal(app.card('new').children[0].textContent, 'Запланирована');
  assert.equal(app.get('#welcome').hidden, true);
  assert.equal(app.timers.size, 0);
});

test('logout cancels pending retry and late socket events cannot restart a guest session', async () => {
  const app = await setup({ host: false, items: [meeting()] });
  await app.sync();
  const close = app.sockets[0].onclose;
  app.sockets[0].end(); await flush();
  assert.equal(app.timers.size, 1);
  app.get('#logout').onclick();
  close({ code: 1006 }); await flush();
  assert.equal(app.timers.size, 0);
  assert.equal(app.sockets.length, 1);
  assert.equal(app.get('#welcome').hidden, false);
  assert.equal(app.get('#list').childElementCount, 0);
});

test('pagehide and bfcache restoration discard the old read and resynchronize the resumed lobby', async () => {
  const app = await setup({ items: [meeting()] });
  const pending = deferred();
  app.controls.list = () => pending.promise;
  app.sockets[0].open(); app.sockets[0].message({ type: 'sync' }); await flush();
  await app.dispatch('pagehide', { persisted: true });
  await app.dispatch('pageshow', { persisted: true });
  app.controls.list = async () => ({ items: [meeting('meeting', 'ended')], next_cursor: null });
  app.sockets[1].open(); app.sockets[1].message({ type: 'sync' }); await flush();
  pending.resolve({ items: [meeting('meeting', 'live')], next_cursor: null }); await flush();
  assert.equal(app.card('meeting').children[0].textContent, 'Завершена');
  assert.equal(app.sockets.length, 2);
  assert.equal(app.joins.length, 0);
});

test('successful join detaches lobby before media and late expiry cannot interrupt call', async () => {
  const app = await setup({ items: [meeting('meeting', 'live')] });
  const scan = deferred();
  app.controls.list = () => scan.promise;
  app.sockets[0].open(); app.sockets[0].message({ type: 'sync' }); await flush();
  button(app.card('meeting'), 'Войти во встречу').onclick(); await flush();
  assert.equal(app.sockets[0].closed, true);
  scan.resolve(error(401)); await flush();
  assert.equal(app.get('#lobby').hidden, true);
  assert.equal(app.get('header').hidden, true);
  assert.equal(app.rooms.length, 1);
  app.rooms[0][2](); await flush();
  assert.equal(app.sockets.length, 1, 'a protected 401 already expired this client; no new socket is needed');
  assert.equal(app.get('#welcome').hidden, false);
  assert.match(app.get('#notice').querySelector('span').textContent, /Срок входа истёк/);
});

test('return from call synchronizes missed end without another join', async () => {
  const app = await setup({ items: [meeting('meeting', 'live')] });
  await app.sync();
  button(app.card('meeting'), 'Войти во встречу').onclick(); await flush();
  app.controls.list = async () => ({ items: [meeting('meeting', 'ended')], next_cursor: null });
  app.rooms[0][2](); await flush();
  await app.sync();
  assert.equal(app.get('#lobby').hidden, false);
  assert.equal(app.card('meeting').children[0].textContent, 'Завершена');
  assert.deepEqual(buttons(app.card('meeting')), []);
  assert.deepEqual(app.joins, ['meeting']);
});

test('bfcache pagehide stops all activity and pageshow reopens only active lobby', async () => {
  const app = await setup({ items: [meeting('meeting', 'live')] });
  await app.sync();
  await app.dispatch('pagehide', { persisted: true });
  assert.equal(app.sockets[0].closed, true);
  assert.equal(app.timers.size, 0);
  await app.dispatch('pageshow', { persisted: true });
  assert.equal(app.sockets.length, 2);
  await app.sync();
  button(app.card('meeting'), 'Войти во встречу').onclick(); await flush();
  await app.dispatch('pageshow', { persisted: true });
  assert.equal(app.sockets.length, 2);
  app.rooms[0][2]('Не удалось подключиться'); await flush();
  assert.equal(app.sockets.length, 3);
});

test('access menu discovers creation only from bootstrap and offers both saved identities without choosing one', async () => {
  for (const allow of [false, true]) {
    const app = await setup({ login: false, bootstrap: { ...emptyBootstrap(), allow_anonymous_meetings: allow } });
    assert.equal(app.get('#access').hidden, false);
    assert.equal(app.get('#guest').hidden, true);
    assert.equal(app.get('#login').hidden, true);
    assert.equal(app.get('#account').hidden, true);
    assert.equal(app.get('#anonymous-create').hidden, !allow);
    assert.deepEqual(app.requests.map(request => request.url), ['/v1/auth/session']);
    assert.equal(app.joins.length, 0);
  }
  const account = browserSession();
  const anonymous = browserSession('anonymous');
  const app = await setup({ login: false, bootstrap: { allow_anonymous_meetings: true, account, anonymous } });
  assert.equal(app.get('#return-account').hidden, false);
  assert.equal(app.get('#return-anonymous').hidden, false);
  assert.equal(app.get('#anonymous-create').hidden, true);
  assert.equal(app.get('#access').hidden, false);
  assert.equal(app.requests.filter(request => request.method === 'GET').length, 0);
  app.get('#return-account').onclick(); await flush();
  assert.equal(app.get('#create').hidden, false);
  assert.equal(app.requests.at(-1).headers['X-VKS-Session'], account.session_id);
  app.get('#home').onclick(); await flush();
  assert.equal(app.get('#access').hidden, false);
  assert.equal(app.sockets[0].closed, true);
  app.get('#return-anonymous').onclick(); await flush();
  assert.equal(app.get('#create').hidden, true);
  assert.equal(app.get('#logout').textContent, 'На главную');
  assert.equal(app.requests.at(-1).headers['X-VKS-Session'], anonymous.session_id);
  assert.equal(app.requests.filter(request => request.url === '/v1/auth/logout').length, 0);
  assert.equal(app.joins.length, 0);
});

test('one saved browser session restores only after checking its list and never joins or requests media', async () => {
  for (const kind of ['account', 'anonymous']) {
    const saved = browserSession(kind);
    const app = await setup({ login: false, items: [meeting('mtg_ABCDEF')],
      bootstrap: { ...emptyBootstrap(), [kind]: saved } });
    assert.equal(app.get('#welcome').hidden, true);
    assert.equal(app.get('#create').hidden, kind !== 'account');
    assert.equal(app.get('#owner-name').disabled, true);
    assert.equal(app.get('#user').textContent, 'Анна · ABCDEF');
    assert.deepEqual(app.requests.map(request => request.url), ['/v1/auth/session', '/v1/meetings']);
    assert.equal(app.requests[1].headers.Authorization, undefined);
    assert.equal(app.requests[1].headers['X-VKS-Session'], saved.session_id);
    assert.equal(app.requests[1].credentials, 'same-origin');
    app.sockets[0].open();
    assert.deepEqual(app.sockets[0].sent, [{ type: 'session', session_id: saved.session_id }]);
    assert.match(app.get('#lobby-hint').textContent, /через 3 минуты/);
    if (kind === 'anonymous') assert.match(app.get('#lobby-hint').textContent, /24 часа.*3 часов.*этом браузере/);
    assert.equal(app.joins.length, 0);
    assert.equal(app.rooms.length, 0);
  }
});

test('bootstrap failure leaves all entrances available and explicit retry restores capabilities without auto-opening a profile', async () => {
  const app = await setup({ login: false, bootstrap: () => { throw new Error('offline'); } });
  assert.equal(app.get('#anonymous-create').hidden, true);
  assert.equal(app.get('#bootstrap-retry').hidden, false);
  assert.match(app.get('#notice').querySelector('span').textContent, /Повторить/);
  app.get('#account-login').onclick();
  assert.equal(app.get('#account').hidden, false);
  assert.equal(document.activeElement, app.get('#email'));
  app.get('#account-back').onclick(); await flush();
  app.controls.session = async () => ({ ...emptyBootstrap(), account: browserSession(), allow_anonymous_meetings: true });
  app.get('#bootstrap-retry').onclick(); await flush();
  assert.equal(app.get('#anonymous-create').hidden, false);
  assert.equal(app.get('#return-account').hidden, false);
  assert.equal(app.get('#access').hidden, false);
  assert.equal(app.requests.filter(request => request.method === 'GET').length, 0);
});

test('late bootstrap cannot replace an opened form, even after leaving and returning to access', async () => {
  for (const back of [false, true]) {
    const pending = deferred();
    const app = await setup({ login: false, bootstrap: () => pending.promise });
    app.get('#account-register').onclick();
    app.get('#email').value = 'anna@example.test';
    if (back) {
      app.controls.session = async () => ({ ...emptyBootstrap(), allow_anonymous_meetings: true });
      app.get('#account-back').onclick(); await flush();
    }
    pending.resolve({ ...emptyBootstrap(), account: browserSession() }); await flush();
    assert.equal(app.get('#welcome').hidden, false);
    assert.equal(app.get('#account').hidden, back);
    assert.equal(app.get('#access').hidden, !back);
    assert.equal(app.get('#email').value, 'anna@example.test');
    assert.equal(app.get('#return-account').hidden, true);
    assert.equal(app.requests.filter(request => request.method === 'GET').length, 0);
  }
});

test('saved account and owner do not alter explicit invitations or make any request before guest submits', async () => {
  for (const hash of ['#meeting=mtg_target', '#meeting=bad.id']) {
    const app = await setup({ login: false, host: false, hash,
      bootstrap: { allow_anonymous_meetings: true, account: browserSession(), anonymous: browserSession('anonymous') } });
    assert.equal(app.get('#guest').hidden, false);
    assert.equal(app.requests.length, 0);
    if (hash.includes('bad.id')) {
      assert.equal(document.activeElement, app.get('#meeting-id'));
      assert.match(app.get('#notice').querySelector('span').textContent, /Проверьте ID/);
    } else {
      app.get('#display-name').value = 'Анна';
      submit(app.get('#guest')); await flush();
      assert.equal(app.requests[0].url, '/v1/meetings/mtg_target/guest');
      assert.equal(app.requests[0].credentials, 'omit');
      assert.equal(app.requests[1].headers.Authorization, `Bearer ${app.token}`);
      assert.equal(app.requests[1].headers['X-VKS-Session'], undefined);
      assert.equal(app.get('#create').hidden, true);
    }
    assert.equal(app.joins.length, 0);
  }
});

test('account modes clear only the password and registration normalizes a name without deriving it from email', async () => {
  const app = await setup({ login: false, items: [meeting()] });
  app.get('#account-login').onclick();
  assert.equal(app.get('#password').autocomplete, 'current-password');
  assert.equal(app.get('#account-name').disabled, true);
  app.get('#email').value = 'Anna+1@Example.test';
  app.get('#password').value = 'do-not-keep-this';
  app.get('#account-back').onclick();
  assert.equal(app.get('#password').value, '');
  assert.equal(app.get('#email').value, 'Anna+1@Example.test');
  app.get('#account-register').onclick();
  assert.equal(app.get('#password').autocomplete, 'new-password');
  assert.equal(app.get('#account-name').disabled, false);
  assert.equal(app.get('#account-name').value ?? '', '');
  app.get('#account-name').value = '\u0085 Анна \u0085';
  app.get('#password').value = '😃'.repeat(12);
  submit(app.get('#account')); await flush();
  const request = app.requests.find(request => request.url === '/v1/auth/register');
  assert.deepEqual(JSON.parse(request.body), { email: 'Anna+1@Example.test', password: '😃'.repeat(12), display_name: 'Анна' });
  assert.equal(app.get('#password').value, '');
  assert.equal(app.get('#create').hidden, false);
  assert.equal(app.get('#owner-name').disabled, true);
  assert.equal(app.joins.length, 0);
});

test('password validation counts Unicode scalars, preserves spaces, and clears secrets for every error', async () => {
  const app = await setup({ login: false });
  app.get('#account-register').onclick();
  app.get('#email').value = 'anna@example.test';
  app.get('#account-name').value = 'Анна';
  for (const length of [11, 129]) {
    app.get('#password').value = '😃'.repeat(length);
    submit(app.get('#account')); await flush();
    assert.match(app.get('#notice').querySelector('span').textContent, /12.*128/);
    assert.equal(app.get('#password').value, '');
    assert.equal(app.get('#email').value, 'anna@example.test');
    assert.equal(app.requests.filter(request => request.url === '/v1/auth/register').length, 0);
  }
  app.controls.register = async () => error(409, 'email_unavailable', 'Этот адрес недоступен для регистрации.');
  for (const secret of [' '.repeat(12), '😃'.repeat(128)]) {
    app.get('#password').value = secret;
    submit(app.get('#account')); await flush();
    assert.equal(JSON.parse(app.requests.at(-1).body).password, secret);
    assert.match(app.get('#notice').querySelector('span').textContent, /адрес недоступен/);
    assert.equal(app.get('#account-name').value, 'Анна');
    assert.equal(app.get('#password').value, '');
    assert.equal(app.get('#account').hidden, false);
  }
  app.get('#account-name').value = 'a\u202eb';
  app.get('#password').value = 'x'.repeat(12);
  const count = app.requests.length;
  submit(app.get('#account')); await flush();
  assert.equal(app.requests.length, count);
  assert.equal(document.activeElement, app.get('#account-name'));
  assert.equal(app.get('#password').value, '');
});

test('bad credentials and rate limits remain in the account form, without retrying POST or logging out', async () => {
  const app = await setup({ login: false });
  app.get('#account-login').onclick();
  app.get('#email').value = 'anna@example.test';
  for (const [status, code, message] of [
    [401, 'invalid_credentials', 'Неверная почта или пароль.'],
    [429, 'rate_limited', 'Лимит'],
  ]) {
    app.controls.login = async () => error(status, code, message);
    app.get('#password').value = 'x'.repeat(12);
    const before = app.requests.length;
    submit(app.get('#account')); await flush();
    assert.equal(app.requests.length, before + 1);
    assert.equal(app.get('#account').hidden, false);
    assert.equal(app.get('#password').value, '');
    assert.equal(app.get('#email').value, 'anna@example.test');
    assert.match(app.get('#notice').querySelector('span').textContent, status === 401 ? /Неверная почта или пароль/ : /Повторите позже/);
    assert.equal(app.timers.size, 0);
  }
  app.controls.login = async () => browserSession();
  app.get('#password').value = 'x'.repeat(12);
  submit(app.get('#account')); await flush();
  assert.equal(app.get('#welcome').hidden, true);
  assert.equal(app.get('#create').hidden, false);
  assert.equal(app.joins.length, 0);
});

test('cookie forms never send a password over remote HTTP, while loopback HTTP remains supported', async () => {
  const remote = await setup({ login: false, origin: 'http://remote.example' });
  assert.equal(remote.requests.length, 0);
  remote.get('#account-login').onclick();
  remote.get('#email').value = 'anna@example.test';
  remote.get('#password').value = 'x'.repeat(12);
  submit(remote.get('#account')); await flush();
  assert.equal(remote.requests.length, 0);
  assert.equal(remote.get('#password').value, '');
  assert.match(remote.get('#notice').querySelector('span').textContent, /HTTPS/);
  remote.get('#account-back').onclick();
  remote.get('#use-pass').onclick();
  remote.get('#token').value = remote.token;
  submit(remote.get('#login')); await flush();
  assert.equal(remote.get('#welcome').hidden, true);
  for (const origin of ['http://localhost:8080', 'http://127.0.0.2:8080', 'http://[::1]:8080']) {
    const app = await setup({ login: false, origin });
    app.get('#account-login').onclick();
    app.get('#email').value = 'anna@example.test';
    app.get('#password').value = 'x'.repeat(12);
    submit(app.get('#account')); await flush();
    assert.equal(app.get('#welcome').hidden, true);
    assert.equal(app.requests.find(request => request.url === '/v1/auth/login').credentials, 'same-origin');
  }
});

test('pagehide clears a typed password and a late login cannot resurrect the page after bfcache', async () => {
  const app = await setup({ login: false });
  app.get('#account-login').onclick();
  app.get('#email').value = 'anna@example.test';
  app.get('#password').value = 'x'.repeat(12);
  await app.dispatch('pagehide', { persisted: true });
  assert.equal(app.get('#password').value, '');
  await app.dispatch('pageshow', { persisted: true });
  const pending = deferred();
  app.controls.login = () => pending.promise;
  app.get('#password').value = 'x'.repeat(12);
  submit(app.get('#account')); await flush();
  assert.equal(app.get('#account-submit').disabled, true);
  await app.dispatch('pagehide', { persisted: true });
  await app.dispatch('pageshow', { persisted: true });
  pending.resolve(browserSession()); await flush();
  assert.equal(app.get('#welcome').hidden, false);
  assert.equal(app.get('#account').hidden, false);
  assert.equal(app.get('#account-submit').disabled, false);
  assert.equal(app.requests.filter(request => request.method === 'GET').length, 0);
  assert.equal(app.sockets.length, 0);
});

test('anonymous creation reuses the creation form, prepares under Web Locks and loads the owner without joining', async () => {
  const app = await setup({ login: false, items: [meeting('mtg_ABCDEF')],
    bootstrap: { ...emptyBootstrap(), allow_anonymous_meetings: true } });
  app.get('#anonymous-create').onclick();
  assert.equal(app.get('#welcome').hidden, true);
  assert.equal(app.get('#lobby').hidden, false);
  assert.equal(app.get('.meetings').hidden, true);
  assert.equal(app.get('#create').hidden, false);
  assert.equal(app.get('#owner-name').required, true);
  assert.equal(app.get('#owner-name').disabled, false);
  assert.equal(document.activeElement, app.get('#owner-name'));
  app.get('#owner-name').value = '\u0085 Анна \u0085';
  app.get('#title').value = ' Разговор ';
  app.get('#default-microphone').checked = true;
  app.get('#default-screen').checked = true;
  submit(app.get('#create')); await flush();
  assert.deepEqual(app.lockNames, ['vks-anonymous-create']);
  const prepare = app.requests.find(request => request.url === '/v1/auth/prepare-anonymous');
  const creation = app.requests.find(request => request.url === '/v1/anonymous-meetings');
  assert.deepEqual(JSON.parse(prepare.body), {});
  assert.equal(prepare.headers['X-VKS-Session'], undefined);
  assert.equal(creation.headers['X-VKS-Session'], 'ses_prepared');
  assert.deepEqual(JSON.parse(creation.body), {
    title: 'Разговор', display_name: 'Анна', default_permissions: { microphone: true, camera: false, screen: true },
  });
  assert.equal(app.get('#create').hidden, true);
  assert.equal(app.get('.meetings').hidden, false);
  assert.equal(app.get('#owner-name').disabled, true);
  assert.equal(app.get('#logout').textContent, 'На главную');
  assert.deepEqual(buttons(app.card('mtg_ABCDEF')), ['Начать и войти', 'Отменить', 'Скопировать ссылку']);
  assert.equal(app.joins.length, 0);
  assert.equal(app.creates.length, 0);
});

test('anonymous names are validated and missing Web Locks is explicit, without preparing or inserting', async () => {
  for (const locks of [true, false]) {
    const app = await setup({ login: false, locks, bootstrap: { ...emptyBootstrap(), allow_anonymous_meetings: true } });
    app.get('#anonymous-create').onclick();
    app.get('#title').value = 'Разговор';
    app.get('#owner-name').value = locks ? 'a\u202eb' : 'Анна';
    submit(app.get('#create')); await flush();
    assert.equal(app.requests.length, 1);
    assert.match(app.get('#notice').querySelector('span').textContent, locks ? /Укажите имя/ : /Web Locks/);
    assert.equal(app.get('#create').hidden, false);
    app.get('#anonymous-back').onclick();
    assert.equal(app.get('#access').hidden, false);
    assert.equal(app.get('#owner-name').disabled, true);
  }
});

test('anonymous creation handles disabled, missing cookie and rate-limit errors without another insert', async () => {
  for (const [status, code] of [[403, 'anonymous_disabled'], [401, 'unauthenticated'], [429, 'rate_limited']]) {
    const app = await setup({ login: false, bootstrap: { ...emptyBootstrap(), allow_anonymous_meetings: true } });
    app.get('#anonymous-create').onclick();
    app.get('#owner-name').value = 'Анна';
    app.get('#title').value = 'Разговор';
    app.controls.anonymous = async () => error(status, code);
    app.controls.session = async () => emptyBootstrap();
    submit(app.get('#create')); await flush();
    assert.equal(app.requests.filter(request => request.url === '/v1/anonymous-meetings').length, 1);
    assert.equal(app.joins.length, 0);
    assert.match(app.get('#notice').querySelector('span').textContent,
      status === 403 ? /отключено/ : status === 401 ? /разрешите cookie/ : /Повторите позже/);
    if (status === 403) {
      assert.equal(app.get('#access').hidden, false);
      assert.equal(app.get('#anonymous-create').hidden, true);
    } else {
      assert.equal(app.get('#create').hidden, false);
      assert.equal(app.get('#owner-name').value, 'Анна');
      assert.equal(app.get('#title').value, 'Разговор');
    }
    assert.equal(app.timers.size, 0);
  }
});

test('an existing anonymous owner is recovered even when new anonymous creation has been disabled', async () => {
  const saved = browserSession('anonymous');
  const app = await setup({ login: false, items: [meeting(saved.meeting_id)],
    bootstrap: { ...emptyBootstrap(), allow_anonymous_meetings: true } });
  app.get('#anonymous-create').onclick();
  app.get('#owner-name').value = 'Анна';
  app.get('#title').value = 'Разговор';
  app.controls.prepare = async () => error(409, 'anonymous_exists');
  app.controls.session = async () => ({ ...emptyBootstrap(), anonymous: saved });
  submit(app.get('#create')); await flush();
  assert.equal(app.requests.filter(request => request.url === '/v1/anonymous-meetings').length, 0);
  assert.equal(app.requests.at(-1).headers['X-VKS-Session'], saved.session_id);
  assert.equal(app.get('#welcome').hidden, true);
  assert.ok(button(app.card(saved.meeting_id), 'Отменить'));
  assert.equal(app.joins.length, 0);
});

test('a lost creation response is checked once and offers the saved meeting instead of retrying the insert', async () => {
  for (const recoveryFails of [false, true]) {
    const saved = browserSession('anonymous');
    const app = await setup({ login: false, items: [meeting(saved.meeting_id)],
      bootstrap: { ...emptyBootstrap(), allow_anonymous_meetings: true } });
    app.get('#anonymous-create').onclick();
    app.get('#owner-name').value = 'Анна';
    app.get('#title').value = 'Разговор';
    app.controls.anonymous = async () => { throw new Error('response lost'); };
    app.controls.session = async () => {
      if (recoveryFails) throw new Error('offline');
      return { ...emptyBootstrap(), account: browserSession(), anonymous: saved };
    };
    submit(app.get('#create')); await flush();
    assert.equal(app.requests.filter(request => request.url === '/v1/anonymous-meetings').length, 1);
    assert.equal(app.requests.filter(request => request.url === '/v1/auth/session').length, 2);
    assert.equal(app.get('#access').hidden, false);
    assert.equal(app.get('#anonymous-create').hidden, true);
    if (recoveryFails) {
      assert.equal(app.get('#bootstrap-retry').hidden, false);
      assert.match(app.get('#notice').querySelector('span').textContent, /прежде чем создавать/);
    } else {
      assert.equal(app.get('#return-anonymous').hidden, false);
      assert.match(app.get('#notice').querySelector('span').textContent, /Вернуться к своей встрече/);
      assert.equal(app.requests.filter(request => request.method === 'GET').length, 0);
      app.get('#return-anonymous').onclick(); await flush();
      assert.equal(app.requests.at(-1).headers['X-VKS-Session'], saved.session_id);
      assert.ok(app.card(saved.meeting_id));
    }
    assert.equal(app.joins.length, 0);
  }
});

test('anonymous owner manages only its ID, confirms cancellation, and terminal cards have no entry or management', async () => {
  const saved = browserSession('anonymous');
  const app = await setup({ login: false, items: [meeting(saved.meeting_id), meeting('foreign')],
    bootstrap: { ...emptyBootstrap(), anonymous: saved } });
  assert.deepEqual(buttons(app.card('foreign')), []);
  assert.equal(app.card('foreign').children[0].textContent, 'Ждём начала встречи');
  const confirmations = [];
  globalThis.confirm = message => { confirmations.push(message); return false; };
  button(app.card(saved.meeting_id), 'Отменить').onclick(); await flush();
  assert.deepEqual(confirmations, ['Отменить встречу?']);
  assert.equal(app.requests.filter(request => request.url.endsWith('/cancel')).length, 0);
  globalThis.confirm = () => true;
  button(app.card(saved.meeting_id), 'Скопировать ссылку').onclick(); await flush();
  assert.deepEqual(app.copies, [`https://meet.example/#meeting=${saved.meeting_id}`]);
  button(app.card(saved.meeting_id), 'Отменить').onclick(); await flush();
  assert.equal(app.card(saved.meeting_id).children[0].textContent, 'Отменена');
  assert.deepEqual(buttons(app.card(saved.meeting_id)), []);
  assert.equal(app.requests.at(-1).headers['X-VKS-Session'], saved.session_id);
  app.controls.session = async () => ({ ...emptyBootstrap(), allow_anonymous_meetings: true });
  app.get('#logout').onclick(); await flush();
  assert.equal(app.get('#access').hidden, false);
  assert.equal(app.get('#anonymous-create').hidden, false);
  assert.equal(app.requests.filter(request => request.url === '/v1/auth/logout').length, 0);
  assert.equal(app.get('#list').childElementCount, 0);
  const next = browserSession('anonymous', 'NEW123');
  app.controls.prepare = async () => ({ session_id: 'ses_fresh' });
  app.controls.anonymous = async () => next;
  app.controls.list = async () => ({ items: [meeting(next.meeting_id)], next_cursor: null });
  app.get('#anonymous-create').onclick();
  app.get('#owner-name').value = 'Анна';
  app.get('#title').value = 'Новая встреча';
  submit(app.get('#create')); await flush();
  assert.ok(app.card(next.meeting_id));
  assert.equal(app.card(saved.meeting_id), undefined);
  assert.equal(app.requests.find(request => request.url === '/v1/anonymous-meetings').headers['X-VKS-Session'], 'ses_fresh');
  assert.equal(app.requests.at(-1).headers['X-VKS-Session'], next.session_id);
});

test('anonymous live owner can end but never receives another creation form', async () => {
  const saved = browserSession('anonymous');
  const app = await setup({ login: false, items: [meeting(saved.meeting_id, 'live')],
    bootstrap: { ...emptyBootstrap(), anonymous: saved } });
  assert.deepEqual(buttons(app.card(saved.meeting_id)), ['Войти во встречу', 'Завершить', 'Скопировать ссылку']);
  assert.equal(app.get('#create').hidden, true);
  globalThis.confirm = () => true;
  button(app.card(saved.meeting_id), 'Завершить').onclick(); await flush();
  assert.equal(app.card(saved.meeting_id).children[0].textContent, 'Завершена');
  assert.deepEqual(buttons(app.card(saved.meeting_id)), []);
  assert.equal(app.joins.length, 0);
});

test('account logout failure retains the selected session; success returns to menu without revoking a neighboring owner', async () => {
  const saved = browserSession();
  const anonymous = browserSession('anonymous');
  const app = await setup({ login: false, items: [meeting()],
    bootstrap: { allow_anonymous_meetings: false, account: saved, anonymous } });
  app.get('#return-account').onclick(); await flush();
  const socket = app.sockets[0];
  app.controls.logout = async () => { throw new Error('offline'); };
  app.get('#logout').onclick(); await flush();
  assert.equal(app.get('#welcome').hidden, true);
  assert.equal(socket.closed, false);
  assert.ok(app.card('meeting'));
  assert.match(app.get('#notice').querySelector('span').textContent, /Не удалось выполнить запрос/);
  app.controls.logout = async () => new Response(null, { status: 204 });
  app.controls.session = async () => ({ ...emptyBootstrap(), anonymous });
  app.get('#logout').onclick(); await flush();
  const logout = app.requests.filter(request => request.url === '/v1/auth/logout');
  assert.equal(logout.length, 2);
  assert.equal(logout[1].headers['X-VKS-Session'], saved.session_id);
  assert.equal(app.get('#access').hidden, false);
  assert.equal(app.get('#return-account').hidden, true);
  assert.equal(app.get('#return-anonymous').hidden, false);
  assert.equal(app.get('#list').childElementCount, 0);
  assert.equal(socket.closed, true);
  assert.equal(app.sockets.length, 1);
});

test('revoked cookie REST and socket sessions never fall back to another saved identity or retry', async () => {
  for (const failure of [401, 4401]) {
    const saved = browserSession();
    const app = await setup({ login: false, items: [meeting()],
      bootstrap: { ...emptyBootstrap(), account: saved, anonymous: browserSession('anonymous') } });
    app.get('#return-account').onclick(); await flush();
    const previousBootstrap = app.requests.filter(request => request.url === '/v1/auth/session').length;
    if (failure === 401) {
      app.controls.list = async () => error(401, 'unauthenticated');
      await app.sync();
    } else app.sockets[0].end(4401);
    await flush();
    assert.equal(app.get('#access').hidden, false);
    assert.equal(app.get('#return-account').hidden, true);
    assert.equal(app.get('#return-anonymous').hidden, true);
    assert.match(app.get('#notice').querySelector('span').textContent, /Срок входа истёк/);
    assert.equal(app.requests.filter(request => request.url === '/v1/auth/session').length, previousBootstrap);
    await app.dispatch('pagehide', { persisted: true });
    await app.dispatch('pageshow', { persisted: true });
    assert.equal(app.sockets.length, 1);
    assert.equal(app.timers.size, 0);
    assert.equal(app.get('#list').childElementCount, 0);
  }
});

test('bfcache validates the same cookie identity by REST before reopening its lobby and rejects revocation', async () => {
  for (const revoked of [false, true]) {
    const saved = browserSession();
    const app = await setup({ login: false, items: [meeting()],
      bootstrap: { ...emptyBootstrap(), account: saved } });
    await app.sync();
    await app.dispatch('pagehide', { persisted: true });
    const check = deferred();
    app.controls.list = () => check.promise;
    await app.dispatch('pageshow', { persisted: true });
    assert.equal(app.sockets.length, 1);
    assert.equal(app.requests.at(-1).headers['X-VKS-Session'], saved.session_id);
    check.resolve(revoked ? error(401, 'unauthenticated') : { items: [meeting('meeting', 'ended')], next_cursor: null });
    await flush();
    assert.equal(app.sockets.length, revoked ? 1 : 2);
    if (revoked) {
      assert.equal(app.get('#access').hidden, false);
      assert.match(app.get('#notice').querySelector('span').textContent, /Срок входа истёк/);
    } else {
      assert.equal(app.card('meeting').children[0].textContent, 'Завершена');
      app.sockets[1].open();
      assert.deepEqual(app.sockets[1].sent, [{ type: 'session', session_id: saved.session_id }]);
    }
    assert.equal(app.requests.filter(request => request.url === '/v1/auth/session').length, 1);
    assert.equal(app.joins.length, 0);
  }
});

test('cookie return from a call checks the list without switching identity or automatically rejoining', async () => {
  const saved = browserSession('anonymous');
  const app = await setup({ login: false, items: [meeting(saved.meeting_id, 'live')],
    bootstrap: { ...emptyBootstrap(), anonymous: saved } });
  button(app.card(saved.meeting_id), 'Войти во встречу').onclick(); await flush();
  assert.equal(app.rooms.length, 1);
  assert.equal(app.sockets[0].closed, true);
  app.controls.list = async () => ({ items: [meeting(saved.meeting_id, 'ended')], next_cursor: null });
  app.rooms[0][2](); await flush();
  assert.equal(app.card(saved.meeting_id).children[0].textContent, 'Завершена');
  assert.deepEqual(buttons(app.card(saved.meeting_id)), []);
  assert.deepEqual(app.joins, [saved.meeting_id]);
  assert.equal(app.requests.at(-1).headers['X-VKS-Session'], saved.session_id);
  assert.equal(app.sockets.length, 2);
});

test('account credentials cannot enable the lobby before their protected list succeeds', async () => {
  const app = await setup({ login: false });
  app.get('#account-register').onclick();
  app.get('#email').value = 'anna@example.test';
  app.get('#account-name').value = 'Анна';
  app.get('#password').value = 'x'.repeat(12);
  app.controls.list = async () => error(503, 'dependency_unavailable');
  submit(app.get('#account')); await flush();
  assert.equal(app.get('#welcome').hidden, false);
  assert.equal(app.get('#account').hidden, false);
  assert.equal(app.get('#profile').hidden, true);
  assert.equal(app.get('#create').hidden, true);
  assert.equal(app.get('#password').value, '');
  assert.equal(app.get('#email').value, 'anna@example.test');
  assert.equal(app.sockets.length, 0);
  assert.equal(app.joins.length, 0);
});

test('logout in one browser tab expires the same cookie session in the other tab without restoring a neighbor', async () => {
  const saved = browserSession();
  const anonymous = browserSession('anonymous');
  const globalNames = ['document', 'window', 'location', 'history', 'navigator', 'fetch', 'WebSocket'];
  const capture = () => Object.fromEntries(globalNames.map(name => [name, globalThis[name]]));
  const activate = values => {
    for (const [name, value] of Object.entries(values)) {
      Object.defineProperty(globalThis, name, { configurable: true, writable: true, value });
    }
  };
  let revoked = false;
  const discover = () => ({ ...emptyBootstrap(), account: revoked ? null : saved, anonymous });
  const first = await setup({ login: false, items: [meeting()], bootstrap: discover });
  first.get('#return-account').onclick(); await flush();
  const firstContext = capture();
  const second = await setup({ login: false, items: [meeting()], bootstrap: discover });
  second.get('#return-account').onclick(); await flush();
  await second.sync();
  const secondContext = capture();
  activate(firstContext);
  first.controls.logout = async () => { revoked = true; return new Response(null, { status: 204 }); };
  first.get('#logout').onclick(); await flush();
  assert.equal(first.get('#access').hidden, false);
  assert.equal(first.get('#return-anonymous').hidden, false);
  activate(secondContext);
  second.sockets[0].end(4401); await flush();
  assert.equal(second.get('#access').hidden, false);
  assert.equal(second.get('#return-account').hidden, true);
  assert.equal(second.get('#return-anonymous').hidden, true);
  assert.match(second.get('#notice').querySelector('span').textContent, /Срок входа истёк/);
  await second.dispatch('pagehide', { persisted: true });
  await second.dispatch('pageshow', { persisted: true });
  assert.equal(second.sockets.length, 1);
  assert.equal(second.get('#list').childElementCount, 0);
  assert.equal(second.requests.filter(request => request.url === '/v1/auth/session').length, 1);
});

test('a late anonymous result after bfcache and back navigation cannot replace the menu or duplicate creation', async () => {
  const saved = browserSession('anonymous');
  const app = await setup({ login: false, bootstrap: { ...emptyBootstrap(), allow_anonymous_meetings: true } });
  app.get('#anonymous-create').onclick();
  app.get('#owner-name').value = 'Анна';
  app.get('#title').value = 'Разговор';
  const pending = deferred();
  app.controls.anonymous = () => pending.promise;
  submit(app.get('#create')); await flush();
  assert.equal(app.get('#anonymous-back').disabled, true);
  await app.dispatch('pagehide', { persisted: true });
  await app.dispatch('pageshow', { persisted: true });
  app.controls.session = async () => ({ ...emptyBootstrap(), anonymous: saved });
  app.get('#anonymous-back').onclick(); await flush();
  pending.resolve(saved); await flush();
  assert.equal(app.get('#access').hidden, false);
  assert.equal(app.get('#return-anonymous').hidden, false);
  assert.equal(app.get('#anonymous-create').hidden, true);
  assert.equal(app.requests.filter(request => request.url === '/v1/anonymous-meetings').length, 1);
  assert.equal(app.requests.filter(request => request.method === 'GET').length, 0);
  assert.equal(app.sockets.length, 0);
  assert.equal(app.joins.length, 0);
});
