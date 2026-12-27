#!/usr/bin/env node
import { createServer } from 'node:http';
import { connect } from 'node:net';
import { createHmac, randomUUID } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawn } from 'node:child_process';

// No server/container/network configuration is changed by this runner.
const wsURL = process.env.LIVEKIT_URL || 'ws://127.0.0.1:17880';
const natsURL = new URL(process.env.NATS_URL || 'nats://127.0.0.1:14222');
if (natsURL.protocol !== 'nats:' || natsURL.username || natsURL.password) {
  throw new Error('This smoke requires plain, unauthenticated NATS Core');
}
const nodeID = process.env.LIVEKIT_NODE_ID || 'origin-1';
const meetingID = `top5-smoke-${randomUUID()}`;
const edgeNodeID = process.env.LIVEKIT_EDGE_NODE_ID || 'edge-1';
const edgeURL = process.env.LIVEKIT_EDGE_URL || 'ws://127.0.0.1:18880';
const mode = process.env.SMOKE_MODE || 'all';
if (!['all', 'audio', 'control'].includes(mode)) throw new Error('SMOKE_MODE must be all, audio or control');
const identities = new Set(['alice', 'bob', 'listener', 'intruder', 'host', 'guest', 'remote']);
const admissions = new Map();
const generations = new Map();
const capability = randomUUID();
const sdk = await readFile(new URL('../../web/node_modules/livekit-client/dist/livekit-client.umd.js', import.meta.url));
const browserScript = await readFile(new URL(mode === 'audio' ? './scenario.js' : './room-control.js', import.meta.url));
const audioScript = await readFile(new URL('./scenario.js', import.meta.url));
const controlScript = await readFile(new URL('./control-client.js', import.meta.url));
const sdkPackage = JSON.parse(await readFile(new URL('../../web/node_modules/livekit-client/package.json', import.meta.url)));
if (sdkPackage.version !== '2.26.3') throw new Error(`Expected livekit-client 2.26.3, got ${sdkPackage.version}`);
const temporary = await mkdtemp(join(tmpdir(), 'livekit-top5-smoke-'));
const config = join(temporary, 'agent-browser.json');
await writeFile(config, '{}');

function token(identity, joinID, video = { roomJoin: true, room: meetingID, canPublish: false, canSubscribe: true, canPublishData: true }) {
  const now = Math.floor(Date.now() / 1000);
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');
  const input = `${encode({ alg: 'HS256', typ: 'JWT' })}.${encode({
    iss: process.env.LIVEKIT_API_KEY || 'devkey', sub: identity, nbf: now - 5, exp: now + 600,
    attributes: { vks_join_id: joinID },
    video,
  })}`;
  return `${input}.${createHmac('sha256', process.env.LIVEKIT_API_SECRET || 'secret').update(input).digest('base64url')}`;
}

// Only admission is a fixture. All commands, permissions, hands and snapshots
// are implemented by the real SFU controller over real browser DataChannels.
const nats = connect({ host: natsURL.hostname, port: Number(natsURL.port || 4222) });
let natsBuffer = Buffer.alloc(0);
let incoming;
let natsFailure;
let readyResolve;
let readyReject;
const natsReady = new Promise((resolve, reject) => { readyResolve = resolve; readyReject = reject; });
nats.setTimeout(5000, () => readyReject(new Error('NATS admission fixture startup timed out')));
nats.on('connect', () => nats.write('CONNECT {"verbose":false,"pedantic":true}\r\nSUB roomctl.api.admit.* 1\r\nPING\r\n'));
nats.on('error', (error) => { natsFailure = error; readyReject(error); });
nats.on('end', () => { natsFailure = new Error('NATS admission fixture disconnected'); readyReject(natsFailure); });
nats.on('data', (data) => {
  natsBuffer = Buffer.concat([natsBuffer, data]);
  while (natsBuffer.length) {
    if (incoming) {
      if (natsBuffer.length < incoming.length + 2) return;
      const payload = natsBuffer.subarray(0, incoming.length);
      natsBuffer = natsBuffer.subarray(incoming.length + 2);
      let reply = 'denied';
      try {
        const request = JSON.parse(payload.toString());
        const admission = admissions.get(request.user_id);
        if (admission && request.version === 1 && request.meeting_id === admission.meeting_id &&
          request.join_id === admission.join_id && request.node_id === admission.node_id &&
          [nodeID, edgeNodeID].some((node) => incoming.subject === `roomctl.api.admit.${node}`)) reply = JSON.stringify(admission);
      } catch { /* Invalid admissions are denied, never granted by default. */ }
      if (incoming.reply) nats.write(`PUB ${incoming.reply} ${Buffer.byteLength(reply)}\r\n${reply}\r\n`);
      incoming = undefined;
      continue;
    }
    const end = natsBuffer.indexOf('\r\n');
    if (end < 0) return;
    const line = natsBuffer.subarray(0, end).toString();
    natsBuffer = natsBuffer.subarray(end + 2);
    if (line === 'PING') nats.write('PONG\r\n');
    else if (line === 'PONG') { nats.setTimeout(0); readyResolve(); }
    else if (line.startsWith('MSG ')) {
      const fields = line.split(' ');
      incoming = { subject: fields[1], reply: fields.length === 5 ? fields[3] : undefined, length: Number(fields.at(-1)) };
    } else if (line.startsWith('-ERR')) { natsFailure = new Error(line); readyReject(natsFailure); }
  }
});
try {
  await natsReady;
} catch (error) {
  nats.destroy();
  await rm(temporary, { recursive: true, force: true });
  throw error;
}

let resolveResult;
const result = new Promise((resolve) => { resolveResult = resolve; });
const server = createServer(async (req, res) => {
  try {
    const path = new URL(req.url, 'http://localhost').pathname;
    if (!path.startsWith(`/${capability}/`)) { res.writeHead(404).end(); return; }
    const route = path.slice(capability.length + 2);
    if (req.method === 'GET') {
      if (route === 'sdk.js') { res.setHeader('content-type', 'application/javascript'); res.end(sdk); return; }
      if (route === 'scenario.js') { res.setHeader('content-type', 'application/javascript'); res.end(browserScript); return; }
      if (route === 'audio.js') { res.setHeader('content-type', 'application/javascript'); res.end(audioScript); return; }
      if (route === 'control-client.js') { res.setHeader('content-type', 'application/javascript'); res.end(controlScript); return; }
      if (route === '') {
        res.setHeader('content-type', 'text/html');
        res.end(`<!doctype html><meta charset="utf-8"><title>Native SFU smoke</title><pre id="status">running</pre><script>window.smokeMode=${JSON.stringify(mode)}</script><script src="sdk.js"></script><script src="control-client.js"></script><script src="scenario.js"></script>`);
        return;
      }
    }
    if (req.method !== 'POST') { res.writeHead(404).end(); return; }
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString());
    res.setHeader('content-type', 'application/json');
    if (route === 'token') {
      if (!identities.has(body.identity)) throw new Error('Unexpected smoke identity');
      if (natsFailure) throw natsFailure;
      const assignedNode = body.edge ? edgeNodeID : nodeID;
      const generation = (generations.get(body.identity) || 0) + 1;
      generations.set(body.identity, generation);
      const joinID = randomUUID();
      const canPublish = ['alice', 'bob', 'host'].includes(body.identity);
      admissions.set(body.identity, { version: 1, meeting_id: meetingID, user_id: body.identity,
        join_id: joinID, node_id: assignedNode, origin_id: nodeID, generation,
        is_host: ['alice', 'host'].includes(body.identity),
        default_permissions: { microphone: canPublish || body.identity === 'guest', camera: canPublish, screen: canPublish } });
      res.end(JSON.stringify({ token: token(body.identity, joinID), wsURL: body.edge ? edgeURL : wsURL,
        meetingID, nodeID: assignedNode }));
    } else if (route === 'room-exists') {
      const endpoint = new URL('/twirp/livekit.RoomService/ListRooms', wsURL.replace(/^ws/, 'http'));
      const response = await fetch(endpoint, { method: 'POST', headers: {
        authorization: `Bearer ${token('smoke-admin', undefined, { roomList: true })}`,
        'content-type': 'application/json',
      }, body: JSON.stringify({ names: [meetingID] }) });
      if (!response.ok) throw new Error(`ListRooms failed: ${response.status} ${await response.text()}`);
      const value = await response.json();
      res.end(JSON.stringify({ exists: (value.rooms || []).some((room) => room.name === meetingID) }));
    } else if (route === 'event') {
      console.log(JSON.stringify(body));
      res.end('{}');
    } else if (route === 'done') {
      resolveResult(body);
      res.end('{}');
    } else res.writeHead(404).end();
  } catch (error) {
    res.writeHead(500, { 'content-type': 'application/json' }).end(JSON.stringify({ error: error.message }));
  }
});
await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) =>
  !key.startsWith('AGENT_BROWSER_') && !['http_proxy', 'https_proxy', 'all_proxy'].includes(key.toLowerCase())));
// Ignore inherited CDP/provider/profile/state/proxy settings. Never borrow a real user's browser.
env.AGENT_BROWSER_IDLE_TIMEOUT_MS = '240000';
const args = ['--config', config, '--session', `top5-${randomUUID()}`, '--profile', join(temporary, 'profile'),
  '--headed', 'false', '--args', '--autoplay-policy=no-user-gesture-required,--disable-background-timer-throttling,--disable-renderer-backgrounding'];
if (process.env.CHROMIUM) args.push('--executable-path', process.env.CHROMIUM);
const cli = process.env.AGENT_BROWSER_BIN || 'agent-browser';
function browser(...command) {
  return new Promise((resolve, reject) => {
    const child = spawn(cli, [...args, ...command], { env, stdio: ['ignore', 'pipe', 'pipe'], cwd: temporary });
    let output = '';
    child.stdout.on('data', (chunk) => { output += chunk; });
    child.stderr.on('data', (chunk) => { output += chunk; });
    child.on('error', reject);
    child.on('exit', (code) => code === 0 ? resolve(output) : reject(new Error(`agent-browser ${command[0]} (${code}): ${output}`)));
  });
}
let timeout;
let stopping = false;
async function cleanup() {
  if (stopping) return;
  stopping = true;
  clearTimeout(timeout);
  try { await browser('close'); } catch (error) { console.error(error.message); }
  nats.destroy();
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
  await rm(temporary, { recursive: true, force: true });
}
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => {
  void cleanup().finally(() => process.exit(128 + (signal === 'SIGINT' ? 2 : 15)));
});
try {
  console.log(JSON.stringify({ smoke: mode, sdk: sdkPackage.version, meetingID, wsURL, edgeURL, nats: natsURL.href, nodeID, edgeNodeID }));
  await browser('open', `http://127.0.0.1:${server.address().port}/${capability}/`);
  const outcome = await Promise.race([result, new Promise((_, reject) => {
    timeout = setTimeout(() => reject(new Error('Browser smoke exceeded 240 seconds')), 240000);
  })]);
  if (!outcome.ok) throw new Error(JSON.stringify(outcome, null, 2));
  console.log(`PASS native SFU ${mode} browser smoke`);
} catch (error) {
  console.error(error.stack || error);
  process.exitCode = 1;
} finally {
  await cleanup();
}
