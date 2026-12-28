import type { Source } from './media';
import { validDisplayName } from './identity';

export const requestTopic = 'vks.control.request.v1';
export const stateTopic = 'vks.control.state.v1';
export const serverIdentity = 'vks:control';
export interface Participation {
  is_host: boolean;
  self: { user_id: string; hand_raised: boolean };
  raised_hands: { user_id: string }[];
  count: number;
  roster: string[];
  display_names?: Record<string, string>;
  participants?: {
    user_id: string; participant_sid: string;
    permissions: Record<Source, boolean>; pending: boolean;
  }[];
}
export type Command = { action: 'sync' } | { action: 'set_hand'; raised: boolean }
  | { action: 'set_permission'; user_id: string; participant_sid: string; source: Source; allowed: boolean };
const errors = ['forbidden', 'stale_session', 'stale_revision', 'meeting_ended', 'authority_unavailable', 'invalid_request'] as const;
export class ControlError extends Error {
  constructor(readonly code: string) { super(code); }
}
interface Snapshot {
  version: 1; epoch: string; revision: number; request_id?: string; error?: string; participation?: Participation;
}
const record = (value: unknown): value is Record<string, unknown> => !!value && typeof value === 'object' && !Array.isArray(value);
const text = (value: unknown): value is string => typeof value === 'string' && value.length > 0 && value.length <= 256;
const keys = (value: Record<string, unknown>, allowed: string[]) => Object.keys(value).every(key => allowed.includes(key));
function parse(payload: Uint8Array): Snapshot | undefined {
  if (payload.byteLength > 65_536) return;
  try {
    const value: unknown = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(payload));
    if (!record(value) || !keys(value, ['version', 'epoch', 'revision', 'request_id', 'error', 'participation'])
      || value.version !== 1 || !text(value.epoch) || !Number.isSafeInteger(value.revision) || (value.revision as number) < 0
      || (value.request_id !== undefined && !text(value.request_id))
      || (value.error !== undefined && !errors.includes(value.error as typeof errors[number]))) return;
    const p = value.participation;
    if (p === undefined) return value.error ? value as unknown as Snapshot : undefined;
    if (!record(p) || !keys(p, ['is_host', 'self', 'raised_hands', 'count', 'roster', 'participants', 'display_names'])
      || typeof p.is_host !== 'boolean' || !Number.isSafeInteger(p.count) || (p.count as number) < 0
      || !record(p.self) || !keys(p.self, ['user_id', 'hand_raised']) || !text(p.self.user_id) || typeof p.self.hand_raised !== 'boolean'
      || !Array.isArray(p.raised_hands) || p.raised_hands.length > 512
      || !p.raised_hands.every(h => record(h) && keys(h, ['user_id']) && text(h.user_id))) return;
    if (!Array.isArray(p.roster) || p.roster.length > 512 || p.count !== p.roster.length
      || !p.roster.every(id => typeof id === 'string' && /^[A-Za-z0-9_-]{1,128}$/.test(id))) return;
    const roster = new Set(p.roster);
    if (roster.size !== p.roster.length) return;
    if (p.display_names !== undefined && (!record(p.display_names)
      || !Object.keys(p.display_names).every(id => roster.has(id) && validDisplayName((p.display_names as Record<string, unknown>)[id])))) return;
    if (new Set(p.raised_hands.map(h => h.user_id)).size !== p.raised_hands.length) return;
    if (p.participants !== undefined) {
      if (!p.is_host || !Array.isArray(p.participants) || p.participants.length > 512
        || !p.participants.every(person => record(person) && keys(person, ['user_id', 'participant_sid', 'permissions', 'pending'])
          && text(person.user_id) && text(person.participant_sid) && typeof person.pending === 'boolean'
          && record(person.permissions) && keys(person.permissions, ['microphone', 'camera', 'screen'])
          && typeof person.permissions.microphone === 'boolean' && typeof person.permissions.camera === 'boolean'
          && typeof person.permissions.screen === 'boolean')
        || new Set(p.participants.map(person => person.user_id)).size !== p.participants.length) return;
    }
    return value as unknown as Snapshot;
  } catch { return; }
}

// Only Call feeds authenticated, reliable server packets into this session.
export class RoomControl {
  private epoch?: string;
  private revision = -1;
  private sequence = 0;
  private closed = false;
  private ended = false;
  private syncing = false;
  private retryTimer?: number;
  private syncGeneration = 0;
  private readonly pending = new Map<string, {
    action: Command['action']; timer: number; resolve: () => void; reject: (error: Error) => void; cancel: () => void;
  }>();
  participation?: Participation;
  ready = false;
  constructor(private readonly publish: (payload: Uint8Array<ArrayBuffer>) => Promise<void>,
    private readonly changed: () => void, private readonly failed: (error: ControlError) => void) {}

  request(command: Command, signal?: AbortSignal): Promise<void> {
    if (this.closed || signal?.aborted) return Promise.reject(new ControlError('cancelled'));
    if (this.ended) return Promise.reject(new ControlError('meeting_ended'));
    if (command.action !== 'sync' && !this.ready) return Promise.reject(new ControlError('authority_unavailable'));
    if (this.pending.size >= 32) return Promise.reject(new ControlError('authority_unavailable'));
    const request_id = `${++this.sequence}`;
    return new Promise<void>((resolve, reject) => {
      const finish = (error?: Error) => {
        const entry = this.pending.get(request_id);
        if (!entry) return;
        window.clearTimeout(entry.timer);
        entry.cancel();
        this.pending.delete(request_id);
        if (error) {
          reject(error);
          if (!this.closed && !this.ended && command.action !== 'sync' && error instanceof ControlError
            && (error.code === 'timeout' || error.code === 'authority_unavailable')) {
            this.ready = false;
            this.changed();
            window.clearTimeout(this.retryTimer);
            this.retryTimer = window.setTimeout(() => this.sync(), 2_000);
          }
        } else resolve();
      };
      const abort = () => finish(new ControlError('cancelled'));
      const timer = window.setTimeout(() => finish(new ControlError('timeout')), 10_000);
      this.pending.set(request_id, { action: command.action, timer, resolve: () => finish(), reject: finish,
        cancel: () => signal?.removeEventListener('abort', abort) });
      signal?.addEventListener('abort', abort, { once: true });
      void Promise.resolve().then(() => {
        if (this.pending.has(request_id)) {
          return this.publish(new TextEncoder().encode(JSON.stringify({ version: 1, request_id, ...command })));
        }
      }).catch(() => finish(new ControlError('authority_unavailable')));
    });
  }

  sync() {
    if (this.closed || this.ended || this.syncing) return;
    window.clearTimeout(this.retryTimer);
    this.ready = false;
    this.syncing = true;
    const generation = ++this.syncGeneration;
    this.changed();
    void this.request({ action: 'sync' }).catch(error => {
      if (!this.closed && generation === this.syncGeneration && error.code !== 'cancelled') this.failed(error);
    }).finally(() => {
      if (this.closed || this.ended || generation !== this.syncGeneration) return;
      this.syncing = false;
      if (!this.ready) this.retryTimer = window.setTimeout(() => this.sync(), 2_000);
    });
  }

  receive(payload: Uint8Array) {
    if (this.closed || this.ended) return;
    const snapshot = parse(payload);
    if (!snapshot) return;
    const pending = snapshot.request_id ? this.pending.get(snapshot.request_id) : undefined;
    if (snapshot.request_id && !pending) return;
    if (snapshot.error === 'meeting_ended') {
      this.ended = true;
      this.ready = false;
      window.clearTimeout(this.retryTimer);
      const error = new ControlError('meeting_ended');
      const hadPending = this.pending.size > 0;
      for (const entry of [...this.pending.values()]) entry.reject(error);
      if (!hadPending) this.failed(error);
      this.changed();
      return;
    }
    if (snapshot.epoch !== this.epoch && pending?.action !== 'sync') {
      if (this.ready) this.interrupted();
      this.sync();
      return;
    }
    // A replayed push is not proof of reconciliation after interruption.
    // Only the current sync response can restore command availability.
    const synchronized = pending?.action === 'sync';
    const newer = snapshot.epoch !== this.epoch || snapshot.revision >= this.revision;
    if (snapshot.participation && (this.ready || synchronized)) {
      if (newer) {
        this.epoch = snapshot.epoch;
        this.revision = snapshot.revision;
        this.participation = snapshot.participation;
      }
      if (synchronized) this.ready = true;
      this.changed();
    }
    if (snapshot.error) {
      if (snapshot.error === 'authority_unavailable') {
        this.ready = false;
        this.changed();
        if (snapshot.error === 'authority_unavailable' && !this.syncing) {
          window.clearTimeout(this.retryTimer);
          this.retryTimer = window.setTimeout(() => this.sync(), 2_000);
        }
      }
      const error = new ControlError(snapshot.error);
      if (pending) pending.reject(error); else this.failed(error);
    } else pending?.resolve();
  }

  interrupted() {
    this.ready = false;
    window.clearTimeout(this.retryTimer);
    this.syncGeneration++;
    for (const entry of [...this.pending.values()]) entry.reject(new ControlError('cancelled'));
    this.syncing = false;
    this.changed();
  }
  close() {
    this.closed = true;
    this.interrupted();
    this.participation = undefined;
  }
}
