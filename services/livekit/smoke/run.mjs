#!/usr/bin/env node
import { createServer, request as requestHTTP } from 'node:http';
import { request as requestHTTPS } from 'node:https';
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
if (!['audio', 'api', 'metrics'].includes(process.env.SMOKE_MODE) && (natsURL.protocol !== 'nats:' || natsURL.username || natsURL.password)) throw new Error('Нужен отдельный NATS Core без аутентификации');
const nodeID = process.env.LIVEKIT_NODE_ID || 'origin-1';
const edgeNodeID = process.env.LIVEKIT_EDGE_NODE_ID || 'edge-1';
let meetingID = `top5-smoke-${randomUUID()}`;
const requestedMode = process.env.SMOKE_MODE || 'all';
const mode = requestedMode === 'metrics' ? 'api' : requestedMode;
if (!['all', 'audio', 'control', 'api', 'mesh'].includes(mode)) throw new Error('SMOKE_MODE: all, audio, control, api или mesh');
const apiURL = process.env.API_URL;
const smokePort = Number(process.env.SMOKE_PORT || 0);
if (!Number.isInteger(smokePort) || smokePort < 0 || smokePort > 65535) throw new Error('Invalid SMOKE_PORT');
const organizerToken = process.env.API_ORGANIZER_TOKEN;
if (mode === 'api' && (!apiURL || !organizerToken)) throw new Error('API_URL и API_ORGANIZER_TOKEN обязательны');
const apiTokens = new Map();
const metrics = new Map();
let apiMeetingCreated = false;
const resources = JSON.parse(process.env.SMOKE_RESOURCES_JSON || '{}');
async function api(path, body, bearer = organizerToken) {
  const response = await fetch(new URL(path, `${apiURL.replace(/\/$/, '')}/`), {
    method: 'POST', headers: { ...(bearer ? { authorization: `Bearer ${bearer}` } : {}), 'content-type': 'application/json' },
    body: JSON.stringify(body || {}), signal: AbortSignal.timeout(15000),
  });
  const result = await response.json();
  if (!response.ok) throw new Error(`API ${path.split('/').at(-1)}: HTTP ${response.status}`);
  return result;
}
function metric(name, duration) {
  if (!Number.isFinite(duration) || duration < 0) throw new Error('Invalid metric');
  const values = metrics.get(name) || [];
  values.push(duration); metrics.set(name, values);
  console.log(JSON.stringify({ metric: name, duration_ms: duration }));
}
const screenshot = process.env.SMOKE_SCREENSHOT || join(tmpdir(), `${meetingID}.png`);
if (!isAbsolute(screenshot)) throw new Error('SMOKE_SCREENSHOT должен быть абсолютным путём');
const identities = new Set(['alice', 'bob', 'listener', 'intruder', 'host', 'guest', 'remote']);
const sessions = new Map();
let rootStartedAt;
if (mode !== 'api') {
  const metricsURL = process.env.LIVEKIT_METRICS_URL || 'http://127.0.0.1:17890/metrics';
  const response = await fetch(metricsURL, { signal: AbortSignal.timeout(5000) });
  if (!response.ok) throw new Error(`Root metrics: HTTP ${response.status}`);
  const text = await response.text();
  rootStartedAt = text.match(/^process_start_time_seconds\s+(\S+)$/m)?.[1];
  if (!rootStartedAt || !Number.isFinite(Number(rootStartedAt)) || Number(rootStartedAt) <= 0) throw new Error('Root process epoch is unavailable');
  // Prometheus may emit scientific notation. Bridge checks the shortest
  // decimal spelling used by the API (Go FormatFloat 'f', -1, 64).
  rootStartedAt = String(Number(rootStartedAt));
}
const controlToken = process.env.RESOURCE_CONTROL_TOKEN;
const edgeControlToken = process.env.EDGE_RESOURCE_CONTROL_TOKEN || controlToken;
if (!['api', 'mesh'].includes(mode) && (!controlToken || controlToken.length < 32 || !edgeControlToken || edgeControlToken.length < 32)) throw new Error('Нужны отдельные RESOURCE_CONTROL_TOKEN / EDGE_RESOURCE_CONTROL_TOKEN (32+ байт)');
const controlURL = process.env.LIVEKIT_CONTROL_URL || wsURL.replace(/^ws/, 'http');
const edgeControlURL = process.env.LIVEKIT_EDGE_CONTROL_URL || edgeURL.replace(/^ws/, 'http');
async function management(operation, body, edge = false) {
  const response = await fetch(new URL(`/vks/rtc/${operation}`, edge ? edgeControlURL : controlURL), {
    method: 'POST', headers: { authorization: `Bearer ${edge ? edgeControlToken : controlToken}`, 'content-type': 'application/json' },
    body: JSON.stringify({ meeting_id: meetingID, ...body }), signal: AbortSignal.timeout(12000),
  });
  if (!response.ok) throw new Error(`RTC ${operation}: HTTP ${response.status}`);
  return response.json();
}
async function closeIdentity(identity) {
  const assignment = sessions.get(identity);
  if (!assignment) return;
  const snapshot = await management('inspect', {}, assignment.edge);
  for (const transport of snapshot.participants) {
    if (transport.user_id !== identity || transport.session_id !== assignment.session) continue;
    if (!transport.sid) throw new Error('RTC операция ещё не завершена');
    await management('close', { user_id: identity, session_id: assignment.session, sid: transport.sid }, assignment.edge);
  }
}
const capability = randomUUID();
const web = new URL('../../web/', import.meta.url);
const require = createRequire(new URL('package.json', web));
const { build } = require('esbuild');
const sdkPackage = JSON.parse(await readFile(new URL('node_modules/livekit-client/package.json', web)));
if (sdkPackage.version !== '2.26.3') throw new Error(`Ожидался livekit-client 2.26.3, получен ${sdkPackage.version}`);
const sdk = await readFile(new URL('node_modules/livekit-client/dist/livekit-client.umd.js', web));
const browserScript = await readFile(new URL(mode === 'mesh' ? './mesh-scenario.js' : mode === 'api' ? './api-scenario.js' : mode === 'audio' ? './scenario.js' : './room-control.js', import.meta.url));
const audioScript = await readFile(new URL('./scenario.js', import.meta.url));
const bundleOptions = { bundle: true, write: false, format: 'iife', target: 'es2022', logLevel: 'silent' };
const controlScript = (await build({ ...bundleOptions, entryPoints: [fileURLToPath(new URL('./control-client.js', import.meta.url))] })).outputFiles[0].contents;
const uiScript = ['audio', 'api', 'mesh'].includes(mode) ? undefined : (await build({ ...bundleOptions, stdin: {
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

function token(identity, sessionID, video = { roomJoin: true, room: meetingID, canPublish: false, canSubscribe: true, canPublishData: false, canUpdateOwnMetadata: false }, attributes = {}, edge = false) {
  const now = Math.floor(Date.now() / 1000);
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');
  const input = `${encode({ alg: 'HS256', typ: 'JWT' })}.${encode({
    iss: (edge && process.env.LIVEKIT_EDGE_API_KEY) || process.env.LIVEKIT_API_KEY || 'devkey',
    sub: identity, nbf: now - 5, exp: now + 600,
    name: identity, attributes: { ...(sessionID ? { vks_session_id: sessionID } : {}), ...attributes }, video,
  })}`;
  const secret = (edge && process.env.LIVEKIT_EDGE_API_SECRET) || process.env.LIVEKIT_API_SECRET || 'secret';
  return `${input}.${createHmac('sha256', secret).update(input).digest('base64url')}`;
}

const mesh = mode === 'mesh' ? await (await import('./mesh.mjs')).makeMesh({
  first: { id: nodeID, url: wsURL, epoch: rootStartedAt },
  second: { id: edgeNodeID, url: edgeURL },
  publish: (command) => publishBridge(command),
}) : undefined;
// This is an isolated media regression, not API/proxy acceptance. NATS is used
// exclusively by the real Bridge controller; neither SFU talks to a broker.
const nats = ['audio', 'api'].includes(mode) ? undefined : connect({ host: natsURL.hostname, port: Number(natsURL.port || 4222) });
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
if (nats) nats.setTimeout(5000, () => readyReject(new Error('NATS: превышено время подключения')));
if (nats) nats.on('connect', () => nats.write(`CONNECT {"verbose":false,"pedantic":true}\r\nSUB bridge.${mesh ? '*' : edgeNodeID}.status 2\r\nPING\r\n`));
else readyResolve();
function natsFailed(error) {
  natsFailure = error;
  mesh?.fail(error);
  readyReject(error);
  for (const listener of [...statusListeners]) listener(undefined, error);
}
if (nats) nats.on('error', natsFailed);
if (nats) nats.on('end', () => natsFailed(new Error('Соединение с NATS закрыто')));
if (nats) nats.on('data', (data) => {
  natsBuffer = Buffer.concat([natsBuffer, data]);
  while (natsBuffer.length) {
    if (incoming) {
      if (natsBuffer.length < incoming.length + 2) return;
      const payload = natsBuffer.subarray(0, incoming.length);
      natsBuffer = natsBuffer.subarray(incoming.length + 2);
      if (mesh) {
        mesh.status(incoming.subject, payload);
        incoming = undefined;
        continue;
      }
      // Only matching Bridge statuses establish readiness.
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
  nats.write(`PUB bridge.${command.node_id}.cmd ${Buffer.byteLength(body)}\r\n${body}\r\n`);
}
function changeBridge(operation) {
  if (operation === 'stop' && bridgeCommand?.operation === 'stop' && bridgeStatus?.state === 'stopped') return bridgeStatus;
  const now = new Date(Math.floor(Date.now() / 1000) * 1000);
  const command = { version: 1, command_id: randomUUID(), meeting_id: meetingID, node_id: edgeNodeID,
    generation: ++bridgeGeneration, operation, issued_at: now.toISOString(), expires_at: new Date(+now + 60000).toISOString() };
  if (operation === 'start') {
    const video = { roomJoin: true, room: meetingID, canPublish: true, canSubscribe: true, canPublishData: false, canUpdateOwnMetadata: false, hidden: false };
    const attributes = { vks_root_id: nodeID, vks_root_started_at: rootStartedAt, vks_bridge_command: command.command_id };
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
  nats?.destroy(); await rm(temporary, { recursive: true, force: true }); throw error;
}

if (mode === 'api') {
  const created = await api('meetings', { title: `Isolated RTC smoke ${randomUUID()}`, default_permissions: { microphone: true, camera: false, screen: false } });
  meetingID = created.meeting_id;
  if (!meetingID) throw new Error('Create API did not return meeting_id');
  apiMeetingCreated = true;
  try { await api(`meetings/${meetingID}/start`); }
  catch (error) { await rm(temporary, { recursive: true, force: true }); throw error; }
}

let resolveResult;
const result = new Promise((resolve) => { resolveResult = resolve; });
// Serve the browser on the configured public origin without relaxing API
// Origin policy. Never derive the upstream host from a browser URL/header.
const signalTarget = mode === 'api' && smokePort ? new URL(apiURL) : undefined;
function signalDiagnostic(req, event, status) {
  const requestPath = req.url.split('?', 1)[0];
  console.log(JSON.stringify({ stage: 'signal', event, status,
    protocol: requestPath.endsWith('/v1') || requestPath.endsWith('/v1/validate') ? 'v1' : 'legacy',
    sameOrigin: req.headers.origin === `http://127.0.0.1:${smokePort}`,
  }));
}
function signalRequest(req) {
  const request = signalTarget.protocol === 'https:' ? requestHTTPS : requestHTTP;
  return request({
    protocol: signalTarget.protocol, hostname: signalTarget.hostname, port: signalTarget.port,
    method: req.method, path: req.url, headers: { ...req.headers, host: signalTarget.host },
    agent: false,
  });
}
const server = createServer(async (req, res) => {
  if (signalTarget && req.url.startsWith('/signal/')) {
    const upstream = signalRequest(req);
    upstream.on('response', (response) => {
      signalDiagnostic(req, 'validate', response.statusCode);
      res.writeHead(response.statusCode, response.headers);
      response.pipe(res);
    });
    upstream.on('error', () => {
      if (!res.headersSent) res.writeHead(502);
      res.end();
    });
    res.on('close', () => upstream.destroy());
    req.pipe(upstream);
    return;
  }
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
        res.end(`<!doctype html><html lang="ru"><meta charset="utf-8"><title>Проверка SFU</title><pre id="status">Проверка…</pre><script>window.smokeMode=${JSON.stringify(requestedMode)}</script><script src="sdk.js"></script><script src="control-client.js"></script><script src="scenario.js"></script></html>`);
        return;
      }
    }
    if (req.method !== 'POST') { res.writeHead(404).end(); return; }
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString());
    res.setHeader('content-type', 'application/json');
    if (mesh && route === 'mesh-join') {
      res.end(JSON.stringify(await mesh.join(body)));
    } else if (mode === 'api' && route === 'token') {
      if (!['host', 'guest', 'guest2', 'guest3', 'guest4'].includes(body.identity)) throw new Error('Unknown API smoke identity');
      let bearer = organizerToken;
      if (body.identity !== 'host') {
        if (!apiTokens.has(body.identity)) {
          const guest = await api(`meetings/${meetingID}/guest`, { display_name: body.identity }, '');
          apiTokens.set(body.identity, guest.token);
        }
        bearer = apiTokens.get(body.identity);
      }
      const started = performance.now();
      const joinStartedAt = performance.timeOrigin + started;
      const connection = await api(`meetings/${meetingID}/join`, {}, bearer);
      const joinHTTP = performance.now() - started;
      metric('api_join_http_ms', joinHTTP);
      res.end(JSON.stringify({ token: connection.token, wsURL: connection.ws_url, nodeID: connection.node_id, meetingID, joinHTTP, joinStartedAt }));
    } else if (mode === 'api' && route === 'end') {
      const started = performance.now();
      await api(`meetings/${meetingID}/end`);
      metric('api_end_http_ms', performance.now() - started);
      res.end('{}');
    } else if (mode === 'api' && route === 'inspect') {
      const resource = resources[body.nodeID];
      if (!resource) { res.end(JSON.stringify({ available: false })); return; }
      const response = await fetch(new URL('/vks/rtc/inspect', resource.url), {
        method: 'POST', headers: { authorization: `Bearer ${resource.token}`, 'content-type': 'application/json' },
        body: JSON.stringify({ meeting_id: meetingID }), signal: AbortSignal.timeout(12000),
      });
      if (!response.ok) throw new Error(`Inspect: HTTP ${response.status}`);
      res.end(JSON.stringify({ available: true, ...(await response.json()) }));
    } else if (route === 'bridge-start' || route === 'bridge-stop') {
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
      await closeIdentity(body.identity);
      const sessionID = randomUUID();
      const canPublish = ['alice', 'bob', 'host'].includes(body.identity);
      const attributes = {
        vks_root_id: nodeID, vks_root_started_at: rootStartedAt, vks_is_host: String(['alice', 'host'].includes(body.identity)),
        vks_default_microphone: String(canPublish || body.identity === 'guest'), vks_default_camera: String(canPublish), vks_default_screen: String(canPublish),
        ...(body.edge ? { vks_bridge_session: `${bridgeStatus.command_id}:${bridgeStatus.bridge_instance_id}` } : {}),
      };
      sessions.set(body.identity, { session: sessionID, edge: !!body.edge });
      res.end(JSON.stringify({ token: token(body.identity, sessionID, undefined, attributes, body.edge),
        wsURL: body.edge ? edgeURL : wsURL, meetingID, nodeID: assignedNode }));
    } else if (route === 'close') {
      if (!identities.has(body.identity)) throw new Error('Неизвестный участник smoke');
      const started = performance.now();
      await closeIdentity(body.identity);
      console.log(JSON.stringify({ metric: 'exact_close_barrier_ms', duration_ms: performance.now() - started }));
      res.end('{}');
    } else if (route === 'end') {
      const started = performance.now();
      await management('end', {});
      if (mode !== 'audio') await management('end', {}, true);
      console.log(JSON.stringify({ metric: 'end_local_revoke_barriers_ms', duration_ms: performance.now() - started }));
      res.end('{}');
    } else if (route === 'next-audio' && mode === 'all') {
      meetingID = `top5-smoke-${randomUUID()}`;
      sessions.clear();
      res.end('{}');
    } else if (route === 'room-exists') {
      const endpoint = new URL('/twirp/livekit.RoomService/ListRooms', wsURL.replace(/^ws/, 'http'));
      const response = await fetch(endpoint, { method: 'POST', headers: {
        authorization: `Bearer ${token('smoke-admin', undefined, { roomList: true })}`, 'content-type': 'application/json',
      }, body: JSON.stringify({ names: [meetingID] }) });
      if (!response.ok) throw new Error(`ListRooms: HTTP ${response.status}`);
      const value = await response.json();
      res.end(JSON.stringify({ exists: (value.rooms || []).some((room) => room.name === meetingID) }));
    } else if (route === 'event') {
      if (body.metric) metric(body.metric, body.duration_ms);
      else console.log(JSON.stringify(body));
      res.end('{}');
    }
    else if (route === 'done') { resolveResult(body); res.end('{}'); }
    else res.writeHead(404).end();
  } catch (error) {
    res.writeHead(500, { 'content-type': 'application/json' }).end(JSON.stringify({ error: error.message }));
  }
});
const signalSockets = new Set();
if (signalTarget) server.on('upgrade', (req, socket, head) => {
  if (!req.url.startsWith('/signal/')) { socket.destroy(); return; }
  const upstream = signalRequest(req);
  signalSockets.add(socket);
  socket.on('error', () => socket.destroy());
  socket.on('close', () => { signalSockets.delete(socket); upstream.destroy(); });
  upstream.on('error', (error) => { signalDiagnostic(req, 'error', error.code); socket.destroy(); });
  const writeHeaders = (response) => {
    let line = `HTTP/1.1 ${response.statusCode} ${response.statusMessage}\r\n`;
    for (let i = 0; i < response.rawHeaders.length; i += 2) line += `${response.rawHeaders[i]}: ${response.rawHeaders[i + 1]}\r\n`;
    socket.write(`${line}\r\n`);
  };
  upstream.on('response', (response) => {
    signalDiagnostic(req, 'upgrade-rejected', response.statusCode);
    // IncomingMessage decodes chunked HTTP; don't replay the old wire headers.
    response.resume();
    socket.end(`HTTP/1.1 ${response.statusCode} ${response.statusMessage}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
  });
  upstream.on('upgrade', (response, peer, upstreamHead) => {
    signalDiagnostic(req, 'upgrade', response.statusCode);
    if (socket.destroyed) { peer.destroy(); return; }
    peer.on('error', () => socket.destroy());
    peer.on('close', () => {
      signalDiagnostic(req, 'close', { readBytes: peer.bytesRead, writtenBytes: peer.bytesWritten });
      socket.destroy();
    });
    socket.on('close', () => peer.destroy());
    writeHeaders(response);
    if (head.length) peer.write(head);
    if (upstreamHead.length) socket.write(upstreamHead);
    socket.pipe(peer).pipe(socket);
  });
  upstream.end();
});
await new Promise((resolve, reject) => {
  server.once('error', reject);
  server.listen(smokePort, '127.0.0.1', resolve);
});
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
  if (apiMeetingCreated) {
    try { await api(`meetings/${meetingID}/end`); }
    catch (error) { console.error(error.message); process.exitCode = 1; }
  }
  try { await browser('close'); } catch (error) { console.error(error.message); }
  if (mesh && !natsFailure) {
    try { await mesh.close(); } catch (error) { console.error(error.message); process.exitCode = 1; }
  }
  if (bridgeCommand?.operation === 'start' && !natsFailure) {
    try { await changeBridge('stop'); } catch (error) { console.error(error.message); process.exitCode = 1; }
  }
  nats?.destroy();
  for (const socket of signalSockets) socket.destroy();
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
  await rm(temporary, { recursive: true, force: true });
}
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => {
  void cleanup().finally(() => process.exit(128 + (signal === 'SIGINT' ? 2 : 15)));
});
try {
  console.log(JSON.stringify({ smoke: mode, sdk: sdkPackage.version, meetingID, ...(mode === 'api' ? {} : { wsURL, edgeURL, nats: nats ? natsURL.origin : undefined, nodeID, edgeNodeID }) }));
  await browser('open', `http://127.0.0.1:${server.address().port}/${capability}/`);
  const outcome = await Promise.race([result, new Promise((_, reject) => {
    timeout = setTimeout(() => reject(new Error('Проверка браузера превысила 240 секунд')), 240000);
  })]);
  if (!outcome.ok) throw new Error(JSON.stringify(outcome, null, 2));
  for (const [name, values] of metrics) {
    const ordered = [...values].sort((a, b) => a - b);
    const quantile = (p) => ordered[Math.max(0, Math.ceil(p * ordered.length) - 1)];
    console.log(JSON.stringify({ summary: name, samples: ordered.length, p50_ms: quantile(.5), p95_ms: quantile(.95), p99_ms: quantile(.99) }));
  }
  console.log(`PASS ${mode === 'api' ? 'API signaling' : 'native SFU'} ${mode} browser smoke`);
} catch (error) { console.error(error.stack || error); process.exitCode = 1; }
finally { await cleanup(); }
