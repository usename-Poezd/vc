import { DataPacket_Kind, type Room, RoomEvent, Track, type RemoteParticipant, type RoomEventCallbacks } from 'livekit-client';
import { isUser } from './stage';

const emptySources = () => ['', '', '', '', ''];
const mapLifetime = 5_000;

// Owns audio subscriptions and playback, never the main room's connection.
export class PersonalAudio {
  private closed = false;
  private sources = emptySources();
  private mapTimer?: number;
  private grantTimer?: number;
  private authorizedUntil = 0;
  private readonly elements = new Map<Track, HTMLAudioElement>();
  private readonly requested = new Set<object>();
  private readonly listeners: (() => void)[] = [];

  constructor(
    private readonly root: HTMLElement,
    private readonly self: () => string,
    private readonly onSources: (sources: string[]) => void,
    private readonly onChange: () => void,
    private readonly room: Room,
  ) {
    const on = <E extends keyof RoomEventCallbacks>(event: E, handler: RoomEventCallbacks[E]) => {
      room.on(event, handler);
      this.listeners.push(() => room.off(event, handler));
    };
    const refresh = () => { if (!this.closed) this.refresh(); };
    for (const event of [RoomEvent.Connected, RoomEvent.Reconnected, RoomEvent.ParticipantConnected,
      RoomEvent.ParticipantDisconnected, RoomEvent.TrackPublished, RoomEvent.TrackUnpublished,
      RoomEvent.TrackSubscribed, RoomEvent.TrackUnsubscribed, RoomEvent.TrackMuted, RoomEvent.TrackUnmuted]) {
      on(event, refresh);
    }
    on(RoomEvent.AudioPlaybackStatusChanged, () => { if (!this.closed) this.onChange(); });
    const reset = () => {
      if (this.closed) return;
      window.clearTimeout(this.grantTimer);
      this.authorizedUntil = 0;
      this.requested.clear();
      this.clear();
      this.onChange();
    };
    on(RoomEvent.Reconnecting, reset);
    on(RoomEvent.SignalReconnecting, reset);
    on(RoomEvent.Disconnected, reset);
    on(RoomEvent.TrackSubscriptionFailed, () => { if (!this.closed) this.clearSources(); });
    on(RoomEvent.DataReceived, (payload: Uint8Array, participant: RemoteParticipant | undefined,
      kind: DataPacket_Kind | undefined, topic: string | undefined) => {
      if (this.closed || this.authorizedUntil <= Date.now()
        || kind !== DataPacket_Kind.RELIABLE || participant?.identity !== 'audio:slots'
        || room.remoteParticipants.get('audio:slots') !== participant
        || topic !== 'audio.slots' || payload.byteLength > 4096) return;
      try {
        const data: unknown = JSON.parse(new TextDecoder().decode(payload));
        if (!data || typeof data !== 'object' || !('sources' in data) || Object.keys(data).length !== 1) return;
        const sources = data.sources;
        if (!Array.isArray(sources) || sources.length !== 5
          || !sources.every((id: unknown, i: number) => typeof id === 'string'
            && (id === '' || (isUser(id) && sources.indexOf(id) === i)))) return;
        window.clearTimeout(this.mapTimer);
        this.sources = sources;
        this.onSources(this.sources.includes(this.self()) ? emptySources() : this.sources);
        this.mapTimer = window.setTimeout(() => this.clearSources(), mapLifetime);
        refresh();
      } catch { /* Ignore malformed/untrusted data without extending its lifetime. */ }
    });
  }

  get blocked() { return !this.room.canPlaybackAudio; }

  authorize(expiresAt: string) {
    if (this.closed) return;
    const expires = Date.parse(expiresAt);
    if (!/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z$/.test(expiresAt)
      || !Number.isFinite(expires) || expires <= Date.now()
      || new Date(expires).toISOString().slice(0, 19) !== expiresAt.slice(0, 19)) {
      throw new Error('Invalid native audio permission.');
    }
    window.clearTimeout(this.grantTimer);
    this.authorizedUntil = expires;
    this.grantTimer = window.setTimeout(() => {
      this.authorizedUntil = 0;
      this.clear();
      this.onChange();
    }, expires - Date.now());
    this.refresh();
  }

  private refresh() {
    const keep = new Set<Track>();
    const publications = new Set<object>();
    if (!this.room.remoteParticipants.has('audio:slots')) this.clearSources();
    this.room.remoteParticipants.forEach((participant: RemoteParticipant) => {
      for (const publication of participant.trackPublications.values()) {
        if (publication.kind !== Track.Kind.Audio) continue;
        publications.add(publication);
        const valid = participant.identity === 'audio:slots' && /^slot:[0-4]$/.test(publication.trackName);
        // SDK's initial isDesired can already be true with autoSubscribe=false.
        // Explicitly request every slot before waiting for TrackSubscribed/RTP.
        if (publication.isDesired !== valid || (valid && !this.requested.has(publication))) {
          this.requested.add(publication);
          publication.setSubscribed(valid);
        }
        if (!valid || publication.isMuted || !publication.track || this.authorizedUntil <= Date.now()) continue;
        const track = publication.track;
        keep.add(track);
        if (!this.elements.has(track)) {
          const element = document.createElement('audio');
          element.autoplay = true;
          element.hidden = true;
          this.elements.set(track, element);
          this.root.append(element);
          track.attach(element);
        }
        this.elements.get(track)!.muted = this.sources[Number(publication.trackName.slice(5))] === this.self();
      }
    });
    for (const publication of this.requested) {
      if (!publications.has(publication)) this.requested.delete(publication);
    }
    for (const [track, element] of this.elements) {
      if (!keep.has(track)) { track.detach(element); element.remove(); this.elements.delete(track); }
    }
    this.onChange();
  }

  private clearSources() {
    window.clearTimeout(this.mapTimer);
    this.mapTimer = undefined;
    this.sources = emptySources();
    this.onSources(this.sources);
  }

  private clear() {
    for (const [track, element] of this.elements) { track.detach(element); element.remove(); }
    this.elements.clear();
    this.clearSources();
  }

  async start() { await this.room.startAudio(); this.onChange(); }

  async disconnect() {
    if (this.closed) return;
    this.closed = true;
    window.clearTimeout(this.grantTimer);
    this.authorizedUntil = 0;
    this.clear();
    for (const remove of this.listeners) remove();
    this.listeners.length = 0;
    this.requested.clear();
  }
}
