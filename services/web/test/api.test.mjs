import assert from 'node:assert/strict';
import { test } from 'node:test';
import { load } from './helpers.mjs';

const { Api, RequestError } = await load('api');
const meeting = { meeting_id: 'lecture' };

test('hand withdrawal and per-source permissions accept empty 204 responses', async () => {
  const previous = globalThis.fetch;
  const requests = [];
  globalThis.fetch = async (url, options) => {
    requests.push([url, options.method]);
    return new Response(null, { status: 204 });
  };
  try {
    const api = new Api('test-pass');
    await api.hand(meeting, false);
    assert.equal(await api.setPermission(meeting, 'student', 'PA_student', 'microphone', false), undefined);
    assert.deepEqual(requests, [
      ['/v1/meetings/lecture/hand', 'DELETE'],
      ['/v1/meetings/lecture/participants/student/permissions', 'PATCH'],
    ]);
  } finally {
    globalThis.fetch = previous;
  }
});

test('participation read aborts with the call lifetime', async () => {
  const previous = globalThis.fetch;
  const lifetime = new AbortController();
  globalThis.fetch = (_url, options) => new Promise((_resolve, reject) => {
    options.signal.addEventListener('abort', () => reject(options.signal.reason), { once: true });
  });
  try {
    const result = new Api('test-pass').participation(meeting, lifetime.signal);
    lifetime.abort();
    await assert.rejects(result, { name: 'AbortError' });
  } finally {
    globalThis.fetch = previous;
  }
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
  } finally {
    globalThis.fetch = previous;
  }
});

test('create sends complete defaults, join sends only an empty object, and audio uses the joined node', async () => {
  const previous = globalThis.fetch;
  const requests = [];
  globalThis.fetch = async (url, options) => {
    requests.push({ url, method: options.method, body: JSON.parse(options.body), auth: options.headers.Authorization });
    return Response.json({ audio_mode: 'native', expires_at: '2026-12-26T14:00:15Z' });
  };
  try {
    const api = new Api('api-pass');
    await api.create('Обсуждение', { microphone: false, camera: true, screen: false });
    await api.join(meeting);
    assert.deepEqual(await api.audio(meeting, 'edge-2', 'PA_edge'), {
      audio_mode: 'native', expires_at: '2026-12-26T14:00:15Z',
    });
    assert.deepEqual(requests, [
      { url: '/v1/meetings', method: 'POST', body: { title: 'Обсуждение', default_permissions: { microphone: false, camera: true, screen: false } }, auth: 'Bearer api-pass' },
      { url: '/v1/meetings/lecture/join', method: 'POST', body: {}, auth: 'Bearer api-pass' },
      { url: '/v1/meetings/lecture/audio', method: 'POST', body: { node_id: 'edge-2', participant_sid: 'PA_edge' }, auth: 'Bearer api-pass' },
    ]);
  } finally { globalThis.fetch = previous; }
});

test('permission PATCH sends one explicit boolean and returns pending without manufacturing success', async () => {
  const previous = globalThis.fetch;
  const lifetime = new AbortController();
  let request;
  globalThis.fetch = async (url, options) => {
    request = { url, ...options };
    return Response.json({ pending: true }, { status: 202 });
  };
  try {
    const result = await new Api('pass').setPermission(meeting, 'student/a', 'PA_current', 'screen', false, lifetime.signal);
    assert.deepEqual(result, { pending: true });
    assert.equal(request.url, '/v1/meetings/lecture/participants/student%2Fa/permissions');
    assert.equal(request.method, 'PATCH');
    assert.deepEqual(JSON.parse(request.body), { participant_sid: 'PA_current', source: 'screen', allowed: false });
    lifetime.abort();
    assert.equal(request.signal.aborted, true);
  } finally { globalThis.fetch = previous; }
});

test('native audio sends the current participant session and accepts a grant without a JWT', async () => {
  const previous = globalThis.fetch;
  const requests = [];
  const permission = { audio_mode: 'native', expires_at: '2026-12-26T14:00:15Z' };
  const lifetime = new AbortController();
  globalThis.fetch = async (url, options) => {
    requests.push({ url, body: JSON.parse(options.body), signal: options.signal });
    return Response.json(permission);
  };
  try {
    assert.deepEqual(await new Api('pass').audio(meeting, 'origin-1', 'PA_current', lifetime.signal), permission);
    assert.equal(requests.length, 1);
    const [{ url, body, signal }] = requests;
    assert.equal(url, '/v1/meetings/lecture/audio');
    assert.deepEqual(body, { node_id: 'origin-1', participant_sid: 'PA_current' });
    assert.equal(signal.aborted, false);
    lifetime.abort();
    assert.equal(signal.aborted, true);
  } finally { globalThis.fetch = previous; }
});
