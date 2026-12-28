#!/usr/bin/env node
import { createServer } from 'node:http';
import { connect } from 'node:net';
import { createHmac, randomUUID } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { isAbsolute, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createRequire } from 'node:module';
import { spawn } from 'node:child_process';

// Only dedicated, operator-started services are used; no server configuration changes.
const wsURL = process.env.LIVEKIT_URL || 'ws://127.0.0.1:17880';
const edgeURL = process.env.LIVEKIT_EDGE_URL || 'ws://127.0.0.1:18880';
const natsURL = new URL(process.env.NATS_URL || 'nats://127.0.0.1:14222');
if (natsURL.protocol !== 'nats:' || natsURL.username || natsURL.password) throw new Error('Нужен отдельный NATS Core без аутентификации');
const nodeID = process.env.LIVEKIT_NODE_ID || 'origin-1';
const edgeNodeID = process.env.LIVEKIT_EDGE_NODE_ID || 'edge-1';
const meetingID = `top5-smoke-${randomUUID()}`;
const mode = process.env.SMOKE_MODE || 'all';
if (!['all', 'audio', 'control'].includes(mode)) throw new Error('SMOKE_MODE: all, audio или control');
const screenshot = process.env.SMOKE_SCREENSHOT || join(tmpdir(), `${meetingID}.png`);
if (!isAbsolute(screenshot)) throw new Error('SMOKE_SCREENSHOT должен быть абсолютным путём');
const identities = new Set(['alice', 'bob', 'listener', 'intruder', 'host', 'guest', 'remote']);
const admissions = new Map();
const generations = new Map();
const capability = randomUUID();
const web = new URL('../../web/', import.meta.url);
const require = createRequire(new URL('package.json', web));
const { build } = require('esbuild');
const sdkPackage = JSON.parse(await readFile(new URL('node_modules/livekit-client/package.json', web)));
if (sdkPackage.version !== '2.26.3') throw new Error(`Ожидался livekit-client 2.26.3, получен ${sdkPackage.version}`);
const sdk = await readFile(new URL('node_modules/livekit-client/dist/livekit-client.umd.js', web));
const browserScript = await readFile(new URL(mode === 'audio' ? './scenario.js' : './room-control.js', import.meta.url));
const audioScript = await readFile(new URL('./scenario.js', import.meta.url));
const bundleOptions = { bundle: true, write: false, format: 'iife', target: 'es2022', logLevel: 'silent' };
const controlScript = (await build({ ...bundleOptions, entryPoints: [fileURLToPath(new URL('./control-client.js', import.meta.url))] })).outputFiles[0].contents;
const uiScript = mode === 'audio' ? undefined : (await build({ ...bundleOptions, stdin: {
  resolveDir: fileURLToPath(web), sourcefile: 'smoke-ui.ts', loader: 'ts', contents: `
    import { enterRoom } from './src/room.ts';
    window.smokeUI = { connected: false, exit: undefined, error: undefined };
    (async () => {
      const response = await fetch('token', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ identity: 'listener', edge: true }) });
      if (!response.ok) throw new Error('Не удалось получить пропуск');
      const credentials = await response.json();
      const meeting = { meeting_id: credentials.meetingID, title: 'Проверка управления комнатой', default_permissions: { microphone: false, camera: false, screen: false }, states: { meeting_state: 'live' } };
      await enterRoom(meeting, { ws_url: credentials.wsURL, token: credentials.token, node_id: credentials.nodeID, audio_mode: 'native' },
        message => { window.smokeUI.exit = message || ''; document.querySelector('#smoke-exit').textContent = message || 'Вы вышли из встречи'; },
        message => { const notice = document.querySelector('#notice'); notice.hidden = !message; notice.querySelector('span').textContent = message || ''; });
      window.smokeUI.connected = true;
    })().catch(() => { window.smokeUI.error = 'Не удалось открыть интерфейс встречи'; });
  `,
} })).outputFiles[0].contents;
const template = await readFile(new URL('public/index.html', web), 'utf8');
const roomFragment = template.match(/<section id="room"[\s\S]*?(?=\s*<\/main>)/)?.[0];
if (!roomFragment) throw new Error('В шаблоне отсутствует интерфейс комнаты');
const style = await readFile(new URL('public/style.css', web));
const mark = await readFile(new URL('public/mark.svg', web));
const temporary = await mkdtemp(join(tmpdir(), 'livekit-top5-smoke-'));
const config = join(temporary, 'agent-browser.json');
await writeFile(config, '{}');

function token(identity, joinID, video = { roomJoin: true, room: meetingID, canPublish: false, canSubscribe: true, canPublishData: false, canUpdateOwnMetadata: false }, attributes = {}, edge = false) {
  const now = Math.floor(Date.now() / 1000);
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');
  const input = `${encode({ alg: 'HS256', typ: 'JWT' })}.${encode({
    iss: (edge && process.env.LIVEKIT_EDGE_API_KEY) || process.env.LIVEKIT_API_KEY || 'devkey',
    sub: identity, nbf: now - 5, exp: now + 600,
    attributes: { ...(joinID ? { vks_join_id: joinID } : {}), ...attributes }, video,
  })}`;
  const secret = (edge && process.env.LIVEKIT_EDGE_API_SECRET) || process.env.LIVEKIT_API_SECRET || 'secret';
  return `${input}.${createHmac('sha256', secret).update(input).digest('base64url')}`;
}

// API admission is the only fixture. Bridge and both SFUs are real processes.
const nats = connect({ host: natsURL.hostname, port: Number(natsURL.port || 4222) });
let natsBuffer = Buffer.alloc(0);
let incoming;
let natsFailure;
let readyResolve;
let readyReject;
const statusListeners = new Set();
let bridgeGeneration = 0;
let bridgeCommand;
let bridgeStatus;
const natsReady = new Promise((resolve, reject) => { readyResolve = resolve; readyReject = reject; });
nats.setTimeout(5000, () => readyReject(new Error('NATS: превышено время подключения')));
nats.on('connect', () => nats.write(`CONNECT {"verbose":false,"pedantic":true}\r\nSUB roomctl.api.admit.* 1\r\nSUB bridge.${edgeNodeID}.status 2\r\nPING\r\n`));
function natsFailed(error) {
  natsFailure = error;
  readyReject(error);
  for (const listener of [...statusListeners]) listener(undefined, error);
}
nats.on('error', natsFailed);
nats.on('end', () => natsFailed(new Error('Соединение с NATS закрыто')));
nats.on('data', (data) => {
  natsBuffer = Buffer.concat([natsBuffer, data]);
  while (natsBuffer.length) {
    if (incoming) {
      if (natsBuffer.length < incoming.length + 2) return;
      const payload = natsBuffer.subarray(0, incoming.length);
      natsBuffer = natsBuffer.subarray(incoming.length + 2);
      // Bridge statuses must never be treated as admission requests.
      if (incoming.subject === `bridge.${edgeNodeID}.status`) {
        try {
          const status = JSON.parse(payload.toString());
          if (status.version === 1 && status.meeting_id === meetingID && status.node_id === edgeNodeID &&
            status.command_id === bridgeCommand?.command_id && status.generation === bridgeCommand.generation &&
            /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(status.bridge_instance_id)) {
            bridgeStatus = status;
            for (const listener of [...statusListeners]) listener(status);
          }
        } catch { /* Invalid foreign status cannot establish readiness. */ }
        incoming = undefined;
        continue;
      }
      let reply = 'denied';
      try {
        const request = JSON.parse(payload.toString());
        const admission = admissions.get(request.user_id);
        if (admission && request.version === 1 && request.meeting_id === admission.meeting_id &&
          request.join_id === admission.join_id && request.node_id === admission.node_id &&
          incoming.subject === `roomctl.api.admit.${admission.node_id}`) reply = JSON.stringify(admission);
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
    } else if (line.startsWith('-ERR')) natsFailed(new Error('NATS отклонил запрос smoke'));
  }
});
function publishBridge(command) {
  if (natsFailure) throw natsFailure;
  const body = JSON.stringify(command);
  nats.write(`PUB bridge.${edgeNodeID}.cmd ${Buffer.byteLength(body)}\r\n${body}\r\n`);
}
function changeBridge(operation) {
  if (operation === 'stop' && bridgeCommand?.operation === 'stop' && bridgeStatus?.state === 'stopped') return bridgeStatus;
  const now = new Date(Math.floor(Date.now() / 1000) * 1000);
  const command = { version: 1, command_id: randomUUID(), meeting_id: meetingID, node_id: edgeNodeID,
    generation: ++bridgeGeneration, operation, issued_at: now.toISOString(), expires_at: new Date(+now + 60000).toISOString() };
  if (operation === 'start') {
    const video = { roomJoin: true, room: meetingID, canPublish: true, canSubscribe: true, canPublishData: false, canUpdateOwnMetadata: false, hidden: false };
    const attributes = { vks_origin_id: nodeID, vks_bridge_command: command.command_id };
    command.upstream_node_id = nodeID;
    command.upstream = { ws_url: wsURL, room_name: meetingID, token: token(`bridge:${edgeNodeID}`, undefined, video, attributes) };
    command.edge = { ws_url: edgeURL, room_name: meetingID, token: token(`bridge:${edgeNodeID}`, undefined, video, attributes, true) };
  }
  bridgeCommand = command;
  bridgeStatus = undefined;
  return new Promise((resolve, reject) => {
    let repeat;
    let timer;
    const finish = (error, status) => {
      clearInterval(repeat); clearTimeout(timer); statusListeners.delete(listener);
      if (error) reject(error); else resolve(status);
    };
    const listener = (status, error) => {
      if (error) return finish(error);
      if (status.state === 'failed') return finish(new Error('Bridge: соединение отклонено'));
      if (status.state === (operation === 'start' ? 'ready' : 'stopped') &&
        (operation !== 'start' || Date.parse(status.ready_until) > Date.now())) finish(undefined, status);
    };
    statusListeners.add(listener);
    repeat = setInterval(() => { try { publishBridge(command); } catch (error) { finish(error); } }, 500);
    timer = setTimeout(() => finish(new Error(`Bridge ${operation}: превышено время ожидания`)), 25000);
    try { publishBridge(command); } catch (error) { finish(error); }
  });
}
try { await natsReady; } catch (error) {
  nats.destroy(); await rm(temporary, { recursive: true, force: true }); throw error;
}

let resolveResult;
const result = new Promise((resolve) => { resolveResult = resolve; });
const server = createServer(async (req, res) => {
  try {
    const path = new URL(req.url, 'http://localhost').pathname;
    if (!path.startsWith(`/${capability}/`)) { res.writeHead(404).end(); return; }
    const route = path.slice(capability.length + 2);
    if (req.method === 'GET') {
      const assets = { 'sdk.js': sdk, 'scenario.js': browserScript, 'audio.js': audioScript, 'control-client.js': controlScript, 'ui.js': uiScript };
      if (assets[route]) { res.setHeader('content-type', 'application/javascript'); res.end(assets[route]); return; }
      if (route === 'style.css') { res.setHeader('content-type', 'text/css'); res.end(style); return; }
      if (route === 'mark.svg') { res.setHeader('content-type', 'image/svg+xml'); res.end(mark); return; }
      if (route === 'ui' && mode !== 'audio') {
        res.setHeader('content-type', 'text/html');
        res.end(`<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Проверка интерфейса встречи</title><link rel="stylesheet" href="style.css"><body><main>${roomFragment.replaceAll('/mark.svg', 'mark.svg')}</main><p id="smoke-exit" role="status"></p><div id="notice" role="alert" hidden><span></span><button aria-label="Закрыть сообщение">×</button></div><script src="ui.js"></script></body></html>`);
        return;
      }
      if (route === '') {
        res.setHeader('content-type', 'text/html');
        res.end(`<!doctype html><html lang="ru"><meta charset="utf-8"><title>Проверка SFU</title><pre id="status">Проверка…</pre><script>window.smokeMode=${JSON.stringify(mode)}</script><script src="sdk.js"></script><script src="control-client.js"></script><script src="scenario.js"></script></html>`);
        return;
      }
    }
    if (req.method !== 'POST') { res.writeHead(404).end(); return; }
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString());
    res.setHeader('content-type', 'application/json');
    if (route === 'bridge-start' || route === 'bridge-stop') {
      if (mode === 'audio') throw new Error('Мост не используется в audio');
      const status = await changeBridge(route === 'bridge-start' ? 'start' : 'stop');
      res.end(JSON.stringify({ session: `${status.command_id}:${status.bridge_instance_id}` }));
    } else if (route === 'screenshot') {
      await browser('screenshot', '--full', screenshot);
      console.log(JSON.stringify({ stage: 'интерфейс-комнаты', screenshot }));
      res.end('{}');
    } else if (route === 'token') {
      if (!identities.has(body.identity)) throw new Error('Неизвестный участник smoke');
      if (natsFailure) throw natsFailure;
      if (body.edge && (bridgeCommand?.operation !== 'start' || bridgeStatus?.state !== 'ready' || !(Date.parse(bridgeStatus.ready_until) > Date.now()))) throw new Error('Bridge не готов: вход на Edge запрещён');
      const assignedNode = body.edge ? edgeNodeID : nodeID;
      const generation = (generations.get(body.identity) || 0) + 1;
      generations.set(body.identity, generation);
      const joinID = randomUUID();
      const canPublish = ['alice', 'bob', 'host'].includes(body.identity);
      admissions.set(body.identity, { version: 1, meeting_id: meetingID, user_id: body.identity,
        join_id: joinID, node_id: assignedNode, origin_id: nodeID, generation,
        is_host: ['alice', 'host'].includes(body.identity), display_name: body.identity,
        default_permissions: { microphone: canPublish || body.identity === 'guest', camera: canPublish, screen: canPublish } });
      const attributes = body.edge ? { vks_bridge_session: `${bridgeStatus.command_id}:${bridgeStatus.bridge_instance_id}` } : {};
      res.end(JSON.stringify({ token: token(body.identity, joinID, undefined, attributes, body.edge),
        wsURL: body.edge ? edgeURL : wsURL, meetingID, nodeID: assignedNode }));
    } else if (route === 'room-exists') {
      const endpoint = new URL('/twirp/livekit.RoomService/ListRooms', wsURL.replace(/^ws/, 'http'));
      const response = await fetch(endpoint, { method: 'POST', headers: {
        authorization: `Bearer ${token('smoke-admin', undefined, { roomList: true })}`, 'content-type': 'application/json',
      }, body: JSON.stringify({ names: [meetingID] }) });
      if (!response.ok) throw new Error(`ListRooms: HTTP ${response.status}`);
      const value = await response.json();
      res.end(JSON.stringify({ exists: (value.rooms || []).some((room) => room.name === meetingID) }));
    } else if (route === 'event') { console.log(JSON.stringify(body)); res.end('{}'); }
    else if (route === 'done') { resolveResult(body); res.end('{}'); }
    else res.writeHead(404).end();
  } catch (error) {
    res.writeHead(500, { 'content-type': 'application/json' }).end(JSON.stringify({ error: error.message }));
  }
});
await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) =>
  !key.startsWith('AGENT_BROWSER_') && !['http_proxy', 'https_proxy', 'all_proxy'].includes(key.toLowerCase())));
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
  if (bridgeCommand?.operation === 'start' && !natsFailure) {
    try { await changeBridge('stop'); } catch (error) { console.error(error.message); process.exitCode = 1; }
  }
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
    timeout = setTimeout(() => reject(new Error('Проверка браузера превысила 240 секунд')), 240000);
  })]);
  if (!outcome.ok) throw new Error(JSON.stringify(outcome, null, 2));
  console.log(`PASS native SFU ${mode} browser smoke`);
} catch (error) { console.error(error.stack || error); process.exitCode = 1; }
finally { await cleanup(); }
