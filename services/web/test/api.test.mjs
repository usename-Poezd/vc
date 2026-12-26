import assert from 'node:assert/strict';
import { test } from 'node:test';
import { load } from './helpers.mjs';

const { Api, RequestError } = await load('api');
const meeting = { meeting_id: 'lecture' };

test('hand withdrawal and approval accept empty 204 responses', async () => {
  const previous = globalThis.fetch;
  const requests = [];
  globalThis.fetch = async (url, options) => {
    requests.push([url, options.method]);
    return new Response(null, { status: 204 });
  };
  try {
    const api = new Api('test-pass');
    await api.hand(meeting, false);
    await api.approve(meeting, 'student');
    assert.deepEqual(requests, [
      ['/v1/meetings/lecture/hand', 'DELETE'],
      ['/v1/meetings/lecture/participants/student/approve', 'POST'],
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

test('API errors retain HTTP status so an expired pass and denied speaker grant stay distinct', async () => {
  const previous = globalThis.fetch;
  try {
    for (const status of [401, 403, 503]) {
      globalThis.fetch = async () => new Response(JSON.stringify({ error: { message: 'Отказ' } }), { status });
      await assert.rejects(new Api('test-pass').join(meeting, 'speaker'), error => {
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

test('create keeps mode separate from scenario and audio uses the API pass and joined node', async () => {
  const previous = globalThis.fetch;
  const requests = [];
  globalThis.fetch = async (url, options) => {
    requests.push({ url, method: options.method, body: JSON.parse(options.body), auth: options.headers.Authorization });
    return Response.json({ token: 'subscriber-token' });
  };
  try {
    const api = new Api('api-pass');
    await api.create('Обсуждение', 'lecture', 'conference');
    await api.create('Лекция', 'lecture', 'webinar');
    assert.deepEqual(await api.audio(meeting, 'edge-2'), { token: 'subscriber-token' });
    assert.deepEqual(requests, [
      { url: '/v1/meetings', method: 'POST', body: { title: 'Обсуждение', scenario: 'lecture', mode: 'conference' }, auth: 'Bearer api-pass' },
      { url: '/v1/meetings', method: 'POST', body: { title: 'Лекция', scenario: 'lecture', mode: 'webinar' }, auth: 'Bearer api-pass' },
      { url: '/v1/meetings/lecture/audio', method: 'POST', body: { node_id: 'edge-2' }, auth: 'Bearer api-pass' },
    ]);
  } finally { globalThis.fetch = previous; }
});
