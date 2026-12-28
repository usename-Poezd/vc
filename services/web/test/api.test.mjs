import assert from 'node:assert/strict';
import { test } from 'node:test';
import { browser, flush, load, webSockets } from './helpers.mjs';

const { Api, RequestError } = await load('api', { './identity': await load('identity') });
const meeting = { meeting_id: 'lecture' };
const pass = profile => `header.${Buffer.from(JSON.stringify(profile)).toString('base64url')}.signature`;
const account = { kind: 'account', session_id: 'ses_account', sub: 'acct_ABCDEF', display_name: 'Анна',
  expires_at: '2027-01-04T12:00:00Z' };
const anonymous = { kind: 'anonymous', session_id: 'ses_owner', sub: 'anon_UVWXYZ', display_name: 'Анна',
  expires_at: '2026-12-29T15:00:00Z', meeting_id: 'lecture' };
const defaults = { microphone: false, camera: true, screen: false };

function locks(implementation) {
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, 'navigator');
  Object.defineProperty(globalThis, 'navigator', { configurable: true, value: implementation ? { locks: { request: implementation } } : {} });
  return () => {
    if (descriptor) Object.defineProperty(globalThis, 'navigator', descriptor);
    else delete globalThis.navigator;
  };
}

test('guest issuance is public, UTF-8 profile survives, and later calls use only its Bearer', async () => {
  const previous = globalThis.fetch;
  const requests = [];
  const token = pass({ sub: 'guest_ABCDEF', display_name: 'Анна 😃' });
  globalThis.fetch = async (url, options) => {
    requests.push({ url, ...options });
    return Response.json(url.endsWith('/guest') ? { token } : { items: [], next_cursor: null });
  };
  try {
    const api = await Api.guest('mtg_one', 'Анна 😃');
    await api.list();
    assert.deepEqual(api.profile(), { sub: 'guest_ABCDEF', display_name: 'Анна 😃' });
    assert.equal(requests[0].url, '/v1/meetings/mtg_one/guest');
    assert.deepEqual(JSON.parse(requests[0].body), { display_name: 'Анна 😃' });
    assert.equal(Object.hasOwn(requests[0].headers, 'Authorization'), false);
    assert.equal(requests[1].headers.Authorization, `Bearer ${token}`);
    for (const request of requests) {
      assert.equal(request.credentials, 'omit');
      assert.equal(request.redirect, 'error');
      assert.equal(request.cache, 'no-store');
      assert.ok(request.signal instanceof AbortSignal);
    }
  } finally { globalThis.fetch = previous; }
});

test('lobby sends auth only on open and receives state during an unfinished sync', async () => {
  const dom = browser();
  const sockets = webSockets();
  const events = [], disconnected = [];
  let finish;
  const api = new Api('private');
  const stop = api.watchLobby(event => {
    events.push(event);
    if (event.type === 'sync') return new Promise(resolve => { finish = resolve; });
  }, expired => disconnected.push(expired));
  const socket = sockets[0];
  assert.equal(socket.url, 'wss://meet.example/v1/lobby');
  assert.deepEqual(socket.sent, []);
  socket.open();
  assert.deepEqual(socket.sent, [{ type: 'auth', token: 'private' }]);
  socket.message({ type: 'sync' });
  socket.message({ type: 'state', meeting_id: 'mtg_one', meeting_state: 'live' });
  await flush();
  assert.deepEqual(events, [{ type: 'sync' }, { type: 'state', meeting_id: 'mtg_one', meeting_state: 'live' }]);
  assert.equal(dom.timers.size, 0);
  finish(); await flush();
  stop();
  assert.equal(socket.closed, true);
  assert.deepEqual(disconnected, []);
});

test('lobby rejects malformed frames, pre-sync state and missing sync and recovers with bounded jitter', async () => {
  const invalid = [
    { type: 'state', meeting_id: 'mtg_one', meeting_state: 'live' },
    { type: 'sync', extra: true },
    { type: 'other' },
    null,
    ['sync'],
    'timeout',
    { type: 'state', meeting_id: 'bad.id', meeting_state: 'live' },
    { type: 'state', meeting_id: 'mtg_one', meeting_state: 'other' },
    { type: 'state', meeting_id: 'mtg_one', meeting_state: 'live', role: 'host' },
  ];
  for (const frame of invalid) {
    const dom = browser();
    location.protocol = 'http:';
    const sockets = webSockets();
    const disconnected = [];
    const stop = new Api('secret').watchLobby(() => {}, value => disconnected.push(value));
    const socket = sockets[0];
    assert.equal(socket.url, 'ws://meet.example/v1/lobby');
    socket.open();
    if (frame === 'timeout') await dom.tick(10_000);
    else {
      if (frame?.type === 'state' && frame.meeting_id !== undefined
        && (frame.meeting_id !== 'mtg_one' || frame.meeting_state !== 'live' || frame.role)) socket.message({ type: 'sync' });
      socket.message(frame);
      await flush();
    }
    assert.equal(socket.closed, true);
    assert.deepEqual(disconnected, [false]);
    const [retry] = dom.timers.values();
    assert.ok(retry.delay >= 1000 && retry.delay <= 1200);
    await dom.tick(retry.delay);
    assert.equal(sockets.length, 2);
    stop();
    assert.equal(dom.timers.size, 0);
  }
});

test('failed synchronization reconnects, exponential backoff resets only after successful sync', async () => {
  const dom = browser();
  const sockets = webSockets();
  let rejectSync = true;
  const stop = new Api('secret').watchLobby(async () => { if (rejectSync) throw new Error('offline'); }, () => {});
  sockets[0].open(); sockets[0].message({ type: 'sync' }); await flush();
  let timer = [...dom.timers.values()][0];
  assert.ok(timer.delay >= 1000 && timer.delay <= 1200);
  await dom.tick(timer.delay);
  sockets[1].end();
  timer = [...dom.timers.values()][0];
  assert.ok(timer.delay >= 2000 && timer.delay <= 2400);
  await dom.tick(timer.delay);
  rejectSync = false;
  sockets[2].open(); sockets[2].message({ type: 'sync' }); await flush();
  sockets[2].end();
  timer = [...dom.timers.values()][0];
  assert.ok(timer.delay >= 1000 && timer.delay <= 1200);
  stop();
});

test('4401 and expired sync invalidate clients without new requests; unsubscribe blocks late continuations', async () => {
  for (const mode of ['close', 'expired', 'unsubscribe']) {
    const dom = browser();
    const sockets = webSockets();
    const disconnected = [];
    let reject;
    const api = new Api('secret');
    const stop = api.watchLobby(() => new Promise((_resolve, fail) => { reject = fail; }), value => disconnected.push(value));
    const socket = sockets[0];
    const lateMessage = socket.onmessage;
    socket.open();
    socket.message({ type: 'sync' }); await flush();
    if (mode === 'close') socket.end(4401);
    else if (mode === 'unsubscribe') stop();
    reject(new RequestError('expired', true, 401)); await flush();
    lateMessage({ data: JSON.stringify({ type: 'state', meeting_id: 'mtg_one', meeting_state: 'live' }) });
    await flush();
    assert.deepEqual(disconnected, mode === 'unsubscribe' ? [] : [true]);
    assert.equal(dom.timers.size, 0);
    assert.equal(sockets.length, 1);
    if (mode !== 'unsubscribe') {
      const previous = globalThis.fetch;
      let requests = 0;
      globalThis.fetch = async () => { requests++; return Response.json({ items: [] }); };
      try {
        await assert.rejects(api.list(), error => error instanceof RequestError && error.expired);
        assert.equal(requests, 0);
      } finally { globalThis.fetch = previous; }
    }
    stop();
  }
});

test('bootstrap, register and login use cookie transport without selecting either saved identity', async () => {
  browser();
  const previous = globalThis.fetch;
  const requests = [];
  const bootstrap = { allow_anonymous_meetings: false, account, anonymous };
  globalThis.fetch = async (url, options) => {
    requests.push({ url, ...options });
    if (url === '/v1/auth/session') return Response.json(bootstrap);
    if (url === '/v1/auth/register' || url === '/v1/auth/login') return Response.json(account, { status: url.endsWith('register') ? 201 : 200 });
    return Response.json({ items: [], next_cursor: null });
  };
  try {
    assert.deepEqual(await Api.session(), bootstrap);
    const registered = await Api.register('Anna+1@Example.test', 'длинный пароль 😃', 'Анна');
    assert.deepEqual(registered.profile(), account);
    const loggedIn = await Api.login('anna+1@example.test', 'длинный пароль 😃');
    assert.deepEqual(loggedIn.profile(), account);
    assert.deepEqual(requests.map(request => [request.url, JSON.parse(request.body)]), [
      ['/v1/auth/session', {}],
      ['/v1/auth/register', { email: 'Anna+1@Example.test', password: 'длинный пароль 😃', display_name: 'Анна' }],
      ['/v1/auth/login', { email: 'anna+1@example.test', password: 'длинный пароль 😃' }],
    ]);
    for (const request of requests) {
      assert.equal(request.method, 'POST');
      assert.deepEqual(request.headers, { 'Content-Type': 'application/json' });
      assert.equal(request.credentials, 'same-origin');
      assert.equal(request.referrerPolicy, 'same-origin');
      assert.equal(request.referrer, 'https://meet.example/');
      assert.equal(request.cache, 'no-store');
      assert.equal(request.redirect, 'error');
      assert.ok(request.signal instanceof AbortSignal);
    }
    await registered.list('page/+');
    assert.equal(requests.at(-1).url, '/v1/meetings?cursor=page%2F%2B');
    assert.deepEqual(requests.at(-1).headers, { 'X-VKS-Session': account.session_id });
  } finally { globalThis.fetch = previous; }
});

test('each saved identity selects its own REST and WebSocket session, never Bearer', async () => {
  for (const profile of [account, anonymous]) {
    const dom = browser();
    const sockets = webSockets();
    const previous = globalThis.fetch;
    const requests = [], disconnected = [];
    globalThis.fetch = async (url, options) => {
      requests.push({ url, ...options });
      return Response.json({ items: [], next_cursor: null });
    };
    let stop;
    try {
      const api = new Api(profile);
      assert.deepEqual(api.profile(), profile);
      await api.list();
      await api.create('Обсуждение', defaults);
      await api.join(meeting);
      await api.transition(meeting, 'cancel');
      assert.deepEqual(requests.map(request => request.url), [
        '/v1/meetings', '/v1/meetings', '/v1/meetings/lecture/join', '/v1/meetings/lecture/cancel',
      ]);
      assert.deepEqual(JSON.parse(requests[1].body), { title: 'Обсуждение', default_permissions: defaults });
      assert.deepEqual(JSON.parse(requests[2].body), {});
      for (const request of requests) {
        assert.equal(request.headers['X-VKS-Session'], profile.session_id);
        assert.equal(Object.hasOwn(request.headers, 'Authorization'), false);
        assert.equal(request.credentials, 'same-origin');
        assert.equal(request.referrerPolicy, 'same-origin');
        assert.equal(request.referrer, location.origin + '/');
      }
      stop = api.watchLobby(() => {}, value => disconnected.push(value));
      sockets[0].open();
      assert.deepEqual(sockets[0].sent, [{ type: 'session', session_id: profile.session_id }]);
      sockets[0].message({ type: 'sync' }); await flush();
      sockets[0].end(1013);
      await dom.tick([...dom.timers.values()][0].delay);
      sockets[1].open();
      assert.deepEqual(sockets[1].sent, [{ type: 'session', session_id: profile.session_id }]);
      sockets[1].end(4401);
      const count = requests.length;
      await assert.rejects(api.list(), error => error.expired === true);
      assert.equal(requests.length, count);
      assert.deepEqual(disconnected, [false, true]);
      assert.equal(dom.timers.size, 0);
      let expired;
      const stopExpired = api.watchLobby(() => {}, value => { expired = value; });
      assert.equal(expired, true);
      assert.equal(sockets.length, 2, 'revoked clients do not open new sockets');
      stopExpired();
    } finally { stop?.(); globalThis.fetch = previous; }
  }
});

test('anonymous prepare and create stay inside one origin Web Lock and use only its selector', async () => {
  browser();
  const previous = globalThis.fetch;
  const requests = [], lockNames = [];
  let inside = false;
  const restore = locks(async (name, action) => {
    lockNames.push(name);
    inside = true;
    try { return await action(); } finally { inside = false; }
  });
  globalThis.fetch = async (url, options) => {
    assert.equal(inside, true);
    requests.push({ url, ...options });
    if (url === '/v1/auth/prepare-anonymous') return Response.json({ session_id: anonymous.session_id });
    if (url === '/v1/anonymous-meetings') return Response.json(anonymous, { status: 201 });
    assert.fail(`Unexpected route: ${url}`);
  };
  try {
    const api = await Api.anonymous('Разговор', 'Анна', defaults);
    assert.deepEqual(api.profile(), anonymous);
    assert.deepEqual(lockNames, ['vks-anonymous-create']);
    assert.deepEqual(requests.map(request => [request.url, JSON.parse(request.body), request.headers]), [
      ['/v1/auth/prepare-anonymous', {}, { 'Content-Type': 'application/json' }],
      ['/v1/anonymous-meetings', { display_name: 'Анна', title: 'Разговор', default_permissions: defaults },
        { 'Content-Type': 'application/json', 'X-VKS-Session': anonymous.session_id }],
    ]);
    for (const request of requests) {
      assert.equal(request.credentials, 'same-origin');
      assert.equal(request.referrerPolicy, 'same-origin');
      assert.equal(request.referrer, location.origin + '/');
    }
  } finally { restore(); globalThis.fetch = previous; }
});

test('two new tabs serialize preparation and creation, and an existing owner is not replaced', async () => {
  browser();
  const previous = globalThis.fetch;
  const requests = [];
  let tail = Promise.resolve(), created = false;
  const restore = locks((_name, action) => {
    const result = tail.then(action);
    tail = result.catch(() => {});
    return result;
  });
  globalThis.fetch = async url => {
    requests.push(url);
    await flush();
    if (url === '/v1/auth/prepare-anonymous') return created
      ? Response.json({ error: { code: 'anonymous_exists', message: 'Уже есть встреча.' } }, { status: 409 })
      : Response.json({ session_id: anonymous.session_id });
    assert.equal(url, '/v1/anonymous-meetings');
    created = true;
    return Response.json(anonymous, { status: 201 });
  };
  try {
    const results = await Promise.allSettled([
      Api.anonymous('Первая', 'Анна', defaults), Api.anonymous('Вторая', 'Анна', defaults),
    ]);
    assert.equal(results[0].status, 'fulfilled');
    assert.deepEqual(results[0].value.profile(), anonymous);
    assert.equal(results[1].status, 'rejected');
    assert.equal(results[1].reason.code, 'anonymous_exists');
    assert.deepEqual(requests, ['/v1/auth/prepare-anonymous', '/v1/anonymous-meetings', '/v1/auth/prepare-anonymous']);
  } finally { restore(); globalThis.fetch = previous; }
});

test('unsupported Web Locks and remote HTTP never send credentials or create a meeting', async () => {
  browser();
  const previous = globalThis.fetch;
  const restore = locks();
  let requests = 0;
  globalThis.fetch = async () => { requests++; return Response.json(account); };
  try {
    await assert.rejects(Api.anonymous('Разговор', 'Анна', defaults), /Web Locks/);
    location.protocol = 'http:'; location.origin = 'http://meet.example';
    await assert.rejects(Api.register('anna@example.test', 'secret password', 'Анна'), /HTTPS/);
    await assert.rejects(Api.login('anna@example.test', 'secret password'), /HTTPS/);
    await assert.rejects(Api.session(), /HTTPS/);
    await assert.rejects(new Api(account).list(), /HTTPS/);
    assert.equal(requests, 0);
    for (const origin of ['http://localhost:8080', 'http://127.0.0.1:8080', 'http://127.0.0.2', 'http://[::1]:8080']) {
      location.origin = origin;
      const api = await Api.login('anna@example.test', 'secret password');
      assert.deepEqual(api.profile(), account);
    }
    assert.equal(requests, 4);
  } finally { restore(); globalThis.fetch = previous; }
});

test('public 401 errors preserve their code without expiring an identity; protected 401 does expire', async () => {
  browser();
  const previous = globalThis.fetch;
  const restore = locks((_name, action) => action());
  let requests = 0;
  globalThis.fetch = async url => {
    requests++;
    if (url === '/v1/auth/prepare-anonymous') return Response.json({ session_id: 'ses_prepare' });
    return Response.json({ error: { code: url === '/v1/auth/login' ? 'invalid_credentials' : 'unauthenticated', message: 'Отказ' } }, { status: 401 });
  };
  try {
    for (const operation of [
      () => Api.login('anna@example.test', 'wrong password'),
      () => Api.guest('lecture', 'Анна'),
      () => Api.anonymous('Разговор', 'Анна', defaults),
    ]) {
      await assert.rejects(operation(), error => error instanceof RequestError && error.status === 401
        && !error.expired && ['invalid_credentials', 'unauthenticated'].includes(error.code));
    }
    const api = new Api(account);
    await assert.rejects(api.list(), error => error.expired && error.code === 'unauthenticated');
    const before = requests;
    await assert.rejects(api.list(), error => error.expired);
    assert.equal(requests, before, 'an expired cookie client cannot fall back to another identity');
    assert.deepEqual(api.profile(), account);
  } finally { restore(); globalThis.fetch = previous; }
});

test('rate limiting, disabled creation and a lost response never retry anonymous POSTs', async () => {
  browser();
  const previous = globalThis.fetch;
  const restore = locks((_name, action) => action());
  try {
    for (const failure of ['disabled', 'rate', 'lost']) {
      const requests = [];
      globalThis.fetch = async url => {
        requests.push(url);
        if (url === '/v1/auth/prepare-anonymous' && failure !== 'disabled') return Response.json({ session_id: 'ses_prepare' });
        if (failure === 'lost') throw new TypeError('network failure');
        return Response.json({ error: {
          code: failure === 'disabled' ? 'anonymous_disabled' : 'rate_limited', message: 'Отказ',
        } }, { status: failure === 'disabled' ? 403 : 429 });
      };
      await assert.rejects(Api.anonymous('Разговор', 'Анна', defaults), error => failure === 'lost'
        ? error instanceof TypeError
        : error instanceof RequestError && error.code === (failure === 'disabled' ? 'anonymous_disabled' : 'rate_limited')
          && !error.expired && (failure !== 'rate' || /Повторите позже/.test(error.message)));
      assert.deepEqual(requests, failure === 'disabled' ? ['/v1/auth/prepare-anonymous']
        : ['/v1/auth/prepare-anonymous', '/v1/anonymous-meetings']);
    }
  } finally { restore(); globalThis.fetch = previous; }
});

test('logout selects only the account, retains it on network failure, and invalidates after success', async () => {
  browser();
  const previous = globalThis.fetch;
  const requests = [];
  let fail = true;
  globalThis.fetch = async (url, options) => {
    requests.push({ url, ...options });
    if (url === '/v1/auth/logout') {
      if (fail) throw new TypeError('offline');
      return new Response(null, { status: 204 });
    }
    return Response.json({ items: [], next_cursor: null });
  };
  try {
    const api = new Api(account);
    await assert.rejects(api.logout(), /offline/);
    await api.list();
    assert.equal(requests.at(-1).headers['X-VKS-Session'], account.session_id);
    fail = false;
    await api.logout();
    const logout = requests.at(-1);
    assert.equal(logout.url, '/v1/auth/logout');
    assert.deepEqual(logout.headers, { 'X-VKS-Session': account.session_id, 'Content-Type': 'application/json' });
    assert.deepEqual(JSON.parse(logout.body), {});
    assert.equal(logout.credentials, 'same-origin');
    const count = requests.length;
    await assert.rejects(api.list(), error => error.expired);
    await new Api(anonymous).logout();
    await new Api('pass').logout();
    assert.equal(requests.length, count, 'local exits never revoke the anonymous owner cookie');
    await new Api(anonymous).list();
    assert.equal(requests.at(-1).headers['X-VKS-Session'], anonymous.session_id);
  } finally { globalThis.fetch = previous; }
});

test('logout in one tab revokes the same account in another without switching to its anonymous owner', async () => {
  const dom = browser();
  const sockets = webSockets();
  const previous = globalThis.fetch;
  const requests = [], disconnected = [];
  let revoked = false;
  globalThis.fetch = async (url, options) => {
    requests.push({ url, ...options });
    if (url === '/v1/auth/logout') {
      revoked = true;
      sockets[0].end(4401);
      return new Response(null, { status: 204 });
    }
    if (revoked && options.headers['X-VKS-Session'] === account.session_id) {
      return Response.json({ error: { code: 'unauthenticated', message: 'Отказ' } }, { status: 401 });
    }
    return Response.json({ items: [], next_cursor: null });
  };
  const tab = new Api(account);
  const stop = tab.watchLobby(() => {}, value => disconnected.push(value));
  try {
    sockets[0].open(); sockets[0].message({ type: 'sync' }); await flush();
    await new Api(account).logout();
    assert.deepEqual(disconnected, [true]);
    assert.equal(dom.timers.size, 0);
    const count = requests.length;
    await assert.rejects(tab.list(), error => error.expired);
    assert.equal(requests.length, count);
    await assert.rejects(new Api(account).list(), error => error.expired && error.code === 'unauthenticated');
    await new Api(anonymous).list();
    assert.equal(requests.at(-1).headers['X-VKS-Session'], anonymous.session_id);
    assert.equal(sockets.length, 1);
  } finally { stop(); globalThis.fetch = previous; }
});

test('a protected logout rejection invalidates the account just like any other protected 401', async () => {
  browser();
  const previous = globalThis.fetch;
  let requests = 0;
  globalThis.fetch = async () => {
    requests++;
    return Response.json({ error: { code: 'unauthenticated', message: 'Отказ' } }, { status: 401 });
  };
  try {
    const api = new Api(account);
    await assert.rejects(api.logout(), error => error.expired && error.code === 'unauthenticated');
    await assert.rejects(api.list(), error => error.expired);
    assert.equal(requests, 1);
  } finally { globalThis.fetch = previous; }
});

test('API errors retain HTTP status so an expired pass and denied entry stay distinct', async () => {
  const previous = globalThis.fetch;
  try {
    for (const status of [401, 403, 503]) {
      globalThis.fetch = async () => new Response(JSON.stringify({ error: { message: 'Отказ' } }), { status });
      await assert.rejects(new Api('test-pass').join(meeting), error => {
        assert.equal(error instanceof RequestError, true);
        assert.equal(error.status, status);
        assert.equal(error.expired, status === 401);
        return true;
      });
    }
  } finally { globalThis.fetch = previous; }
});

test('create sends complete defaults and join sends only an empty object', async () => {
  const previous = globalThis.fetch;
  const requests = [];
  globalThis.fetch = async (url, options) => {
    requests.push({ url, method: options.method, body: JSON.parse(options.body), auth: options.headers.Authorization });
    return Response.json({ node_id: 'edge-2', audio_mode: 'native', token: 'joined', ws_url: 'wss://edge' });
  };
  try {
    const api = new Api('api-pass');
    await api.create('Обсуждение', { microphone: false, camera: true, screen: false });
    assert.equal((await api.join(meeting)).token, 'joined');
    assert.deepEqual(requests, [
      { url: '/v1/meetings', method: 'POST', body: { title: 'Обсуждение', default_permissions: { microphone: false, camera: true, screen: false } }, auth: 'Bearer api-pass' },
      { url: '/v1/meetings/lecture/join', method: 'POST', body: {}, auth: 'Bearer api-pass' },
    ]);
  } finally { globalThis.fetch = previous; }
});
