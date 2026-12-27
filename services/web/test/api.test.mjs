import assert from 'node:assert/strict';
import { test } from 'node:test';
import { load } from './helpers.mjs';

const { Api, RequestError } = await load('api');
const meeting = { meeting_id: 'lecture' };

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
