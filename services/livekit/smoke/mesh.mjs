import { createHmac, randomUUID } from 'node:crypto';

// Deterministic isolated topology regression only. API placement is exercised
// independently by SMOKE_MODE=api; no browser can choose a production route.
export async function makeMesh({ first, second, publish }) {
  const metrics = await fetch(process.env.LIVEKIT_EDGE_METRICS_URL || 'http://127.0.0.1:18890/metrics', { signal: AbortSignal.timeout(5000) });
  if (!metrics.ok) throw new Error(`Second Root metrics: HTTP ${metrics.status}`);
  second.epoch = (await metrics.text()).match(/^process_start_time_seconds\s+(\S+)$/m)?.[1];
  if (!Number.isFinite(Number(second.epoch)) || Number(second.epoch) <= 0) throw new Error('Second Root process epoch is unavailable');
  second.epoch = String(Number(second.epoch));
  const third = { id: process.env.LIVEKIT_THIRD_NODE_ID || 'mr-3', url: process.env.LIVEKIT_THIRD_URL || 'ws://127.0.0.1:19880' };
  const nodes = [first, second, third];
  if (new Set(nodes.map((node) => node.id)).size !== 3) throw new Error('Mesh requires three distinct resources');
  const meetings = [first, second].map((root) => ({ id: `mesh-${randomUUID()}`, root }));
  const links = new Map();
  const listeners = new Map();
  function token(node, meeting, identity, attributes, bridge = false) {
    const prefix = node === third ? 'LIVEKIT_THIRD_' : node === second ? 'LIVEKIT_EDGE_' : 'LIVEKIT_';
    const secret = process.env[`${prefix}API_SECRET`] || process.env.LIVEKIT_API_SECRET || 'secret';
    const now = Math.floor(Date.now() / 1000);
    const body = {
      iss: process.env[`${prefix}API_KEY`] || process.env.LIVEKIT_API_KEY || 'devkey', sub: identity, name: identity, nbf: now - 5, exp: now + 600,
      attributes: { vks_root_id: meeting.root.id, vks_root_started_at: meeting.root.epoch, ...attributes },
      video: { roomJoin: true, room: meeting.id, canSubscribe: true, canPublish: bridge, canPublishData: false, canUpdateOwnMetadata: false },
    };
    const encode = (value) => Buffer.from(JSON.stringify(value)).toString('base64url');
    const payload = `${encode({ alg: 'HS256', typ: 'JWT' })}.${encode(body)}`;
    return `${payload}.${createHmac('sha256', secret).update(payload).digest('base64url')}`;
  }
  function change(link, operation) {
    const { meeting, node } = link;
    const now = new Date(Math.floor(Date.now() / 1000) * 1000);
    const command = {
      version: 1, command_id: randomUUID(), meeting_id: meeting.id, node_id: node.id, operation,
      generation: ++link.generation, issued_at: now.toISOString(), expires_at: new Date(+now + 60000).toISOString(),
    };
    if (operation === 'start') {
      const arm = (resource) => ({ ws_url: resource.url, room_name: meeting.id,
        token: token(resource, meeting, `bridge:${node.id}`, { vks_bridge_command: command.command_id }, true) });
      command.upstream_node_id = meeting.root.id;
      command.upstream = arm(meeting.root); command.edge = arm(node);
    }
    return new Promise((resolve, reject) => {
      let timer, retry;
      const finish = (error, result) => {
        clearInterval(retry); clearTimeout(timer); listeners.delete(command.command_id);
        if (error) reject(error); else resolve(result);
      };
      listeners.set(command.command_id, (status, error) => {
        if (error) return finish(error);
        if (status.node_id !== node.id || status.meeting_id !== meeting.id || status.generation !== command.generation) return;
        if (status.state === 'failed') return finish(new Error(`Bridge ${node.id} ${operation} failed`));
        if (operation === 'stop' && status.state === 'stopped') finish();
        if (operation === 'start' && status.state === 'ready' && Date.parse(status.ready_until) > Date.now() &&
            /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(status.bridge_instance_id)) {
          finish(null, `${command.command_id}:${status.bridge_instance_id}`);
        }
      });
      const send = () => { try { publish(command); } catch (error) { finish(error); } };
      timer = setTimeout(() => finish(new Error(`Bridge ${node.id} ${operation} timed out`)), 20000);
      retry = setInterval(send, 500); send();
    });
  }
  return {
    status(subject, payload) {
      let status;
      try { status = JSON.parse(payload.toString()); } catch { return; }
      if (status.version === 1 && subject === `bridge.${status.node_id}.status`) listeners.get(status.command_id)?.(status);
    },
    fail(error) { for (const listener of listeners.values()) listener(undefined, error); },
    async join({ room, resource }) {
      const meeting = meetings[room], node = nodes[resource];
      if (!meeting || !node) throw new Error('Unknown mesh coordinate');
      const identity = `mesh-${room}-${resource}`;
      const attributes = { vks_session_id: randomUUID(), vks_is_host: String(node === meeting.root),
        vks_default_microphone: 'false', vks_default_camera: 'false', vks_default_screen: 'false' };
      if (node !== meeting.root) {
        const key = `${room}:${resource}`;
        if (links.has(key)) throw new Error('Duplicate mesh link');
        const link = { meeting, node, generation: 0 };
        links.set(key, link);
        attributes.vks_bridge_session = await change(link, 'start');
      }
      return { wsURL: node.url, token: token(node, meeting, identity, attributes), identity };
    },
    async close() {
      const outcomes = await Promise.allSettled([...links.values()].map((link) => change(link, 'stop')));
      const failed = outcomes.find((outcome) => outcome.status === 'rejected');
      if (failed) throw failed.reason;
    },
  };
}
