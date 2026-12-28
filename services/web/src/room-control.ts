import type { Source } from './media';
import { validDisplayName, validID } from './identity';

export const requestTopic = 'vks.control.request.v2';
export const stateTopic = 'vks.control.state.v2';
export const serverIdentity = 'vks:control';
export interface ControlParticipant {
  user_id: string;
  participant_sid: string;
  permissions: Record<Source, boolean>;
}
export interface Participation {
  is_host: boolean;
  self: { user_id: string; hand_raised: boolean };
  raised_hands: { user_id: string }[];
  count: number;
  roster: string[];
  display_names?: Record<string, string>;
  participants?: ControlParticipant[];
}
export type Command = { action: 'sync' } | { action: 'set_hand'; raised: boolean }
  | { action: 'set_permission'; user_id: string; participant_sid: string; source: Source; allowed: boolean };
export class ControlError extends Error {
  constructor(readonly code: string) { super(code); }
}
type Event = { event: 'snapshot'; participation: Participation; more?: true }
  | { event: 'participant_joined'; user_id: string; hand_raised: boolean; display_name?: string; participant?: ControlParticipant }
  | { event: 'participant_left'; user_id: string }
  | { event: 'hand_changed'; user_id: string; raised: boolean }
  | { event: 'permissions_changed'; participant: ControlParticipant }
  | { event: 'error'; error: string } | { event: 'room_ended' };
const record = (value: unknown): value is Record<string, unknown> => !!value && typeof value === 'object' && !Array.isArray(value);
const keys = (value: Record<string, unknown>, allowed: string[]) => Object.keys(value).every(key => allowed.includes(key));
const id = (value: unknown): value is string => typeof value === 'string' && validID(value);
const sid = (value: unknown): value is string => typeof value === 'string' && /^PA_[A-Za-z0-9]{1,125}$/.test(value);
const compare = (a: string, b: string) => a < b ? -1 : a > b ? 1 : 0;
const errors = ['forbidden', 'invalid_request', 'stale_session', 'authority_unavailable'];

// JSON.parse alone accepts duplicate keys, including escaped aliases.
function decode(payload: Uint8Array): unknown {
  const text = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(payload);
  let at = 0;
  const space = () => { while (/\s/.test(text[at] ?? '') && at < text.length) at++; };
  const string = () => {
    const start = at++;
    while (at < text.length) {
      const c = text[at++];
      if (c === '\\') at++;
      else if (c === '"') return JSON.parse(text.slice(start, at)) as string;
    }
    throw new Error('string');
  };
  const value = (depth: number): void => {
    if (depth > 16) throw new Error('depth');
    space();
    const c = text[at];
    if (c === '"') { string(); return; }
    if (c === '{' || c === '[') {
      at++; space();
      const end = c === '{' ? '}' : ']';
      const names = new Set<string>();
      if (text[at] === end) { at++; return; }
      for (;;) {
        if (c === '{') {
          if (text[at] !== '"') throw new Error('key');
          const name = string();
          if (names.has(name)) throw new Error('duplicate');
          names.add(name); space();
          if (text[at++] !== ':') throw new Error('colon');
        }
        value(depth + 1); space();
        const separator = text[at++];
        if (separator === end) return;
        if (separator !== ',') throw new Error('separator');
        space();
      }
    }
    const start = at;
    while (at < text.length && !/[\s,}\]]/.test(text[at])) at++;
    if (at === start) throw new Error('value');
  };
  value(0); space();
  if (at !== text.length) throw new Error('trailing');
  return JSON.parse(text);
}
function participant(value: unknown): value is ControlParticipant {
  return record(value) && keys(value, ['user_id', 'participant_sid', 'permissions'])
    && id(value.user_id) && sid(value.participant_sid) && record(value.permissions)
    && keys(value.permissions, ['microphone', 'camera', 'screen'])
    && typeof value.permissions.microphone === 'boolean' && typeof value.permissions.camera === 'boolean'
    && typeof value.permissions.screen === 'boolean';
}
function participation(value: unknown, complete: boolean): value is Participation {
  if (!record(value) || !keys(value, ['is_host', 'self', 'raised_hands', 'count', 'roster', 'participants', 'display_names'])
    || typeof value.is_host !== 'boolean' || !record(value.self) || !keys(value.self, ['user_id', 'hand_raised'])
    || !id(value.self.user_id) || typeof value.self.hand_raised !== 'boolean'
    || !Array.isArray(value.roster) || value.roster.length > 512 || value.count !== value.roster.length
    || !value.roster.every(id) || !Array.isArray(value.raised_hands)) return false;
  const roster = new Set(value.roster);
  if (roster.size !== value.roster.length || (complete && !roster.has(value.self.user_id))) return false;
  const hands = new Set<string>();
  for (const hand of value.raised_hands) {
    if (!record(hand) || !keys(hand, ['user_id']) || !id(hand.user_id) || !roster.has(hand.user_id) || hands.has(hand.user_id)) return false;
    hands.add(hand.user_id);
  }
  if (roster.has(value.self.user_id) && hands.has(value.self.user_id) !== value.self.hand_raised) return false;
  if (value.display_names !== undefined && (!record(value.display_names)
    || !Object.keys(value.display_names).every(name => roster.has(name) && validDisplayName((value.display_names as Record<string, unknown>)[name])))) return false;
  if (value.participants !== undefined && (!value.is_host || !Array.isArray(value.participants))) return false;
  const people = (value.participants ?? []) as unknown[];
  const seen = new Set<string>();
  const sids = new Set<string>();
  for (const person of people) {
    if (!participant(person) || person.user_id === value.self.user_id || !roster.has(person.user_id)
      || seen.has(person.user_id) || sids.has(person.participant_sid)) return false;
    seen.add(person.user_id); sids.add(person.participant_sid);
  }
  return !value.is_host || seen.size === roster.size - Number(roster.has(value.self.user_id));
}
function parse(payload: Uint8Array): Event | undefined {
  if (!payload.byteLength || payload.byteLength > 65_536) return;
  try {
    const v = decode(payload);
    if (!record(v)) return;
    switch (v.event) {
      case 'snapshot':
        if (!keys(v, ['event', 'participation', 'more']) || (v.more !== undefined && v.more !== true)
          || !participation(v.participation, false)) return;
        break;
      case 'participant_joined':
        if (!keys(v, ['event', 'user_id', 'hand_raised', 'display_name', 'participant']) || !id(v.user_id)
          || typeof v.hand_raised !== 'boolean' || (v.display_name !== undefined && !validDisplayName(v.display_name))
          || (v.participant !== undefined && (!participant(v.participant) || v.participant.user_id !== v.user_id))) return;
        break;
      case 'participant_left':
        if (!keys(v, ['event', 'user_id']) || !id(v.user_id)) return;
        break;
      case 'hand_changed':
        if (!keys(v, ['event', 'user_id', 'raised']) || !id(v.user_id) || typeof v.raised !== 'boolean') return;
        break;
      case 'permissions_changed':
        if (!keys(v, ['event', 'participant']) || !participant(v.participant)) return;
        break;
      case 'error':
        if (!keys(v, ['event', 'error']) || typeof v.error !== 'string' || !errors.includes(v.error)) return;
        break;
      case 'room_ended': if (!keys(v, ['event'])) return; break;
      default: return;
    }
    return v as unknown as Event;
  } catch { return; }
}
function sorted(p: Participation): Participation {
  p.roster.sort(compare);
  p.raised_hands.sort((a, b) => compare(a.user_id, b.user_id));
  p.participants?.sort((a, b) => compare(a.user_id, b.user_id));
  return p;
}

// Only Call feeds authenticated, reliable server packets into this session.
export class RoomControl {
  private closed = false;
  private ended = false;
  private syncing = false;
  private recovering = false;
  private generation = 0;
  private partial?: Participation;
  participation?: Participation;
  ready = false;
  constructor(private readonly publish: (payload: Uint8Array<ArrayBuffer>) => Promise<void>,
    private readonly changed: () => void, private readonly failed: (error: ControlError) => void) {}

  async request(command: Command, signal?: AbortSignal): Promise<void> {
    if (this.closed || signal?.aborted) throw new ControlError('cancelled');
    if (this.ended) throw new ControlError('meeting_ended');
    if (!record(command) || (command.action === 'sync' ? !keys(command, ['action'])
      : command.action === 'set_hand' ? !keys(command, ['action', 'raised']) || typeof command.raised !== 'boolean'
      : command.action === 'set_permission' ? !keys(command, ['action', 'user_id', 'participant_sid', 'source', 'allowed'])
        || !id(command.user_id) || !sid(command.participant_sid)
        || !['microphone', 'camera', 'screen'].includes(command.source) || typeof command.allowed !== 'boolean'
      : true)) throw new ControlError('invalid_request');
    if (command.action !== 'sync' && !this.ready) throw new ControlError('authority_unavailable');
    if (command.action === 'sync') {
      this.ready = false; this.syncing = true; this.partial = undefined; this.changed();
    }
    const generation = this.generation;
    // Give abort/close/reconnect in the initiating turn precedence over publication.
    await Promise.resolve();
    if (this.closed || signal?.aborted || generation !== this.generation) throw new ControlError('cancelled');
    try {
      await this.publish(new TextEncoder().encode(JSON.stringify(command)));
    } catch {
      if (this.closed || generation !== this.generation || signal?.aborted) throw new ControlError('cancelled');
      this.ready = false; this.syncing = false; this.partial = undefined; this.changed();
      throw new ControlError('authority_unavailable');
    }
    if (this.closed || generation !== this.generation || signal?.aborted) throw new ControlError('cancelled');
  }

  sync() {
    if (this.closed || this.ended || this.syncing) return;
    const generation = this.generation;
    void this.request({ action: 'sync' }).catch(error => {
      if (!this.closed && !this.ended && generation === this.generation && error.code !== 'cancelled') this.failed(error);
    });
  }

  private invalid() {
    this.ready = false; this.syncing = false; this.partial = undefined; this.generation++;
    if (this.recovering) {
      this.closed = true;
      this.changed();
      this.failed(new ControlError('invalid_stream'));
    } else {
      this.recovering = true;
      this.sync();
    }
  }

  receive(payload: Uint8Array) {
    if (this.closed || this.ended || (!this.ready && !this.syncing)) return;
    const event = parse(payload);
    if (!event) { this.invalid(); return; }
    if (event.event === 'room_ended') {
      this.ended = true; this.ready = false; this.syncing = false; this.partial = undefined; this.generation++;
      this.changed(); this.failed(new ControlError('meeting_ended')); return;
    }
    if (event.event === 'error') {
      if (this.partial) { this.invalid(); return; }
      this.failed(new ControlError(event.error)); return;
    }
    if (event.event === 'snapshot') {
      if (!this.syncing) { this.invalid(); return; }
      let p = event.participation;
      if (event.more && (p.count === 0 || p.count > 32)) { this.invalid(); return; }
      if (this.partial) {
        const old = this.partial;
        if (p.count > 32 || p.is_host !== old.is_host || p.self.user_id !== old.self.user_id
          || p.self.hand_raised !== old.self.hand_raised) { this.invalid(); return; }
        p = { ...old, roster: [...old.roster, ...p.roster], raised_hands: [...old.raised_hands, ...p.raised_hands],
          count: old.count + p.count, display_names: { ...old.display_names, ...p.display_names },
          ...(old.is_host ? { participants: [...old.participants ?? [], ...p.participants ?? []] } : {}) };
      }
      if (!participation(p, !event.more)) { this.invalid(); return; }
      if (event.more) { this.partial = p; return; }
      this.partial = undefined; this.participation = sorted(p); this.syncing = false; this.ready = true; this.recovering = false;
      this.changed(); return;
    }
    // Reliable replay can precede the fresh snapshot after SDK reconnection.
    // Once a multipart snapshot starts, however, its parts must be contiguous.
    if (this.syncing && !this.partial) return;
    if (!this.ready || this.partial || !this.participation) { this.invalid(); return; }
    const old = this.participation;
    const p: Participation = { ...old };
    if (event.event === 'participant_joined') {
      if (p.roster.includes(event.user_id) || p.roster.length === 512
        || (p.is_host && event.user_id !== p.self.user_id ? !event.participant : !!event.participant)) { this.invalid(); return; }
      p.roster = [...p.roster, event.user_id].sort(compare);
      if (event.hand_raised) p.raised_hands = [...p.raised_hands, { user_id: event.user_id }]
        .sort((a, b) => compare(a.user_id, b.user_id));
      if (event.display_name !== undefined) p.display_names = { ...p.display_names, [event.user_id]: event.display_name };
      if (event.participant) p.participants = [...p.participants ?? [], event.participant]
        .sort((a, b) => compare(a.user_id, b.user_id));
    } else if (event.event === 'participant_left') {
      if (!p.roster.includes(event.user_id) || event.user_id === p.self.user_id) { this.invalid(); return; }
      p.roster = p.roster.filter(user => user !== event.user_id);
      p.raised_hands = p.raised_hands.filter(hand => hand.user_id !== event.user_id);
      if (p.display_names && Object.hasOwn(p.display_names, event.user_id)) {
        p.display_names = { ...p.display_names };
        delete p.display_names[event.user_id];
      }
      if (p.participants) p.participants = p.participants.filter(person => person.user_id !== event.user_id);
    } else if (event.event === 'hand_changed') {
      if (!p.roster.includes(event.user_id)) { this.invalid(); return; }
      p.raised_hands = p.raised_hands.filter(hand => hand.user_id !== event.user_id);
      if (event.raised) {
        p.raised_hands.push({ user_id: event.user_id });
        p.raised_hands.sort((a, b) => compare(a.user_id, b.user_id));
      }
      if (event.user_id === p.self.user_id) p.self = { ...p.self, hand_raised: event.raised };
    } else {
      const person = p.participants?.find(person => person.user_id === event.participant.user_id);
      if (!p.is_host || !person || person.participant_sid !== event.participant.participant_sid) { this.invalid(); return; }
      p.participants = p.participants!.map(person => person.user_id === event.participant.user_id ? event.participant : person);
    }
    p.count = p.roster.length;
    if (!participation(p, true)) { this.invalid(); return; }
    this.participation = p; this.changed();
  }

  interrupted() {
    if (this.closed) return;
    this.ready = false; this.syncing = false; this.partial = undefined; this.generation++; this.changed();
  }
  close() {
    this.participation = undefined;
    if (this.closed) return;
    this.closed = true; this.ready = false; this.syncing = false; this.partial = undefined; this.generation++;
  }
}
