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
const identities = new Set(['alice', 'bob', 'listener', 'intruder']);
const capability = randomUUID();
const sdk = await readFile(new URL('../../web/node_modules/livekit-client/dist/livekit-client.umd.js', import.meta.url));
const browserScript = await readFile(new URL('./scenario.js', import.meta.url));
const sdkPackage = JSON.parse(await readFile(new URL('../../web/node_modules/livekit-client/package.json', import.meta.url)));
if (sdkPackage.version !== '2.26.3') throw new Error(`Expected livekit-client 2.26.3, got ${sdkPackage.version}`);
const temporary = await mkdtemp(join(tmpdir(), 'livekit-top5-smoke-'));
const config = join(temporary, 'agent-browser.json');
await writeFile(config, '{}');

function token(identity) {
  const now = Math.floor(Date.now() / 1000);
  const encode = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');
  const input = `${encode({ alg: 'HS256', typ: 'JWT' })}.${encode({
    iss: process.env.LIVEKIT_API_KEY || 'devkey', sub: identity, nbf: now - 5, exp: now + 600,
    video: { roomJoin: true, room: meetingID, canPublish: true, canSubscribe: true, canPublishData: true },
  })}`;
  return `${input}.${createHmac('sha256', process.env.LIVEKIT_API_SECRET || 'secret').update(input).digest('base64url')}`;
}

// A fresh TCP connection and private inbox per request: Core NATS, not JetStream.
function requestGrant(grant) {
  return new Promise((resolve, reject) => {
    const socket = connect({ host: natsURL.hostname, port: Number(natsURL.port || 4222) });
    let buffer = Buffer.alloc(0);
    let messageLength;
    let complete = false;
    const finish = (error, value) => {
      if (complete) return;
      complete = true;
      socket.destroy();
      error ? reject(error) : resolve(value);
    };
    socket.setTimeout(3000, () => finish(new Error('NATS grant request timed out (SFU grant handler missing?)')));
    socket.on('error', (error) => finish(error));
    socket.on('end', () => finish(new Error('NATS closed before grant acknowledgement')));
    socket.on('connect', () => {
      const inbox = `_INBOX.top5smoke.${randomUUID().replaceAll('-', '')}`;
      const payload = JSON.stringify(grant);
      socket.write(`CONNECT {"verbose":false,"pedantic":true}\r\nSUB ${inbox} 1\r\nUNSUB 1 1\r\nPUB audio.${nodeID}.grant ${inbox} ${Buffer.byteLength(payload)}\r\n${payload}\r\nPING\r\n`);
    });
    socket.on('data', (data) => {
      buffer = Buffer.concat([buffer, data]);
      while (buffer.length) {
        if (messageLength !== undefined) {
          if (buffer.length < messageLength + 2) return;
          if (buffer.subarray(messageLength, messageLength + 2).toString() !== '\r\n') {
            return finish(new Error('Malformed NATS MSG payload'));
          }
          // Do not trim: only these exact bytes constitute acknowledgement.
          const bytes = buffer.subarray(0, messageLength);
          if (!bytes.equals(Buffer.from('ok')) && !bytes.equals(Buffer.from('denied'))) {
            return finish(new Error(`Unexpected NATS acknowledgement: ${JSON.stringify(bytes.toString())}`));
          }
          return finish(null, bytes.toString());
        }
        const end = buffer.indexOf('\r\n');
        if (end < 0) return;
        const line = buffer.subarray(0, end).toString();
        buffer = buffer.subarray(end + 2);
        if (line === 'PING') socket.write('PONG\r\n');
        else if (line.startsWith('MSG ')) messageLength = Number(line.split(' ').at(-1));
        else if (line.startsWith('-ERR')) return finish(new Error(line));
      }
    });
  });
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
      if (route === '') {
        res.setHeader('content-type', 'text/html');
        res.end('<!doctype html><meta charset="utf-8"><title>Native Top-5 smoke</title><pre id="status">running</pre><script src="sdk.js"></script><script src="scenario.js"></script>');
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
      res.end(JSON.stringify({ token: token(body.identity), wsURL, meetingID, nodeID }));
    } else if (route === 'grant') {
      if (!identities.has(body.user_id)) throw new Error('Unexpected grant identity');
      const issued = Math.floor(Date.now() / 1000);
      const utc = (seconds) => new Date(seconds * 1000).toISOString().replace('.000Z', 'Z');
      const grant = { version: 1, node_id: nodeID, meeting_id: meetingID,
        user_id: body.user_id, participant_sid: body.participant_sid,
        issued_at: utc(issued), expires_at: utc(issued + 15), ...body.overrides };
      const acknowledgement = await requestGrant(grant);
      res.end(JSON.stringify({ acknowledgement, grant }));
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
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
  await rm(temporary, { recursive: true, force: true });
}
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => {
  void cleanup().finally(() => process.exit(128 + (signal === 'SIGINT' ? 2 : 15)));
});
try {
  console.log(JSON.stringify({ smoke: 'native-top5', sdk: sdkPackage.version, meetingID, wsURL, nats: natsURL.href, nodeID }));
  await browser('open', `http://127.0.0.1:${server.address().port}/${capability}/`);
  const outcome = await Promise.race([result, new Promise((_, reject) => {
    timeout = setTimeout(() => reject(new Error('Browser smoke exceeded 180 seconds')), 180000);
  })]);
  if (!outcome.ok) throw new Error(JSON.stringify(outcome, null, 2));
  console.log('PASS native Top-5 browser smoke');
} catch (error) {
  console.error(error.stack || error);
  process.exitCode = 1;
} finally {
  await cleanup();
}
