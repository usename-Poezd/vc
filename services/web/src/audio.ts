import { ConnectionState, DataPacket_Kind, Room, RoomEvent, Track, type RemoteParticipant } from 'livekit-client';
import { isUser } from './stage';

// Only the server publisher and the five named slots are ever subscribed/played.
export class PersonalAudio {
  private room?: Room;
  private pending?: Promise<void>;
  private closed = false;
  private sources: string[] = ['', '', '', '', ''];
  private readonly elements = new Map<Track, HTMLAudioElement>();

  constructor(
    private readonly root: HTMLElement,
    private readonly self: () => string,
    private readonly onSources: (sources: string[]) => void,
    private readonly onChange: () => void,
  ) {}

  get blocked() { return !!this.room && !this.room.canPlaybackAudio; }

  async connect(url: string, token: string) {
    if (this.closed) return;
    if (this.pending) return this.pending;
    if (this.room && this.room.state !== ConnectionState.Disconnected) return;
    const operation = this.open(url, token);
    this.pending = operation;
    try { await operation; } finally { if (this.pending === operation) this.pending = undefined; }
  }

  private async open(url: string, token: string) {
    const previous = this.room;
    this.room = undefined;
    this.clear();
    await previous?.dispose();
    if (this.closed) return;
    const room = new Room({ adaptiveStream: false });
    this.room = room;
    const refresh = () => { if (!this.closed && this.room === room) this.refresh(room); };
    for (const event of [RoomEvent.Connected, RoomEvent.Reconnected, RoomEvent.ParticipantConnected,
      RoomEvent.ParticipantDisconnected, RoomEvent.TrackPublished, RoomEvent.TrackUnpublished,
      RoomEvent.TrackSubscribed, RoomEvent.TrackUnsubscribed, RoomEvent.TrackMuted, RoomEvent.TrackUnmuted]) {
      room.on(event, refresh);
    }
    room.on(RoomEvent.AudioPlaybackStatusChanged, this.onChange);
    room.on(RoomEvent.Reconnecting, () => {
      if (this.room === room) this.clear();
    });
    room.on(RoomEvent.TrackSubscriptionFailed, () => {
      if (this.room === room) {
        this.sources = ['', '', '', '', ''];
        this.onSources(this.sources);
      }
    });
    room.on(RoomEvent.DataReceived, (payload, participant, kind, topic) => {
      if (this.closed || this.room !== room || kind !== DataPacket_Kind.RELIABLE || participant?.identity !== 'audio:slots'
        || topic !== 'audio.slots' || payload.byteLength > 4096) return;
      try {
        const data = JSON.parse(new TextDecoder().decode(payload));
        if (!Array.isArray(data.sources) || data.sources.length !== 5 || Object.keys(data).length !== 1
          || !data.sources.every((id: unknown, i: number) => typeof id === 'string'
            && (id === '' || (isUser(id) && data.sources.indexOf(id) === i)))) return;
        this.sources = data.sources;
        // A self assignment is invalid. Silence the affected track, but do
        // not present the erroneous snapshot as a list of remote speakers.
        if (!this.sources.includes(this.self())) this.onSources(this.sources);
        refresh();
      } catch { /* Ignore malformed/untrusted data, retain the last valid snapshot. */ }
    });
    room.on(RoomEvent.Disconnected, () => {
      if (this.room === room) { this.clear(); this.onChange(); }
    });
    try {
      await room.connect(url, token, { autoSubscribe: false });
      if (this.closed || this.room !== room) { await room.dispose(); return; }
      refresh();
    } catch (error) {
      if (this.room === room) { this.room = undefined; this.clear(); }
      await room.dispose();
      throw error;
    }
  }

  private refresh(room: Room) {
    const keep = new Set<Track>();
    if (!room.remoteParticipants.has('audio:slots')) {
      this.sources = ['', '', '', '', ''];
      this.onSources(this.sources);
    }
    room.remoteParticipants.forEach((participant: RemoteParticipant) => {
      for (const publication of participant.trackPublications.values()) {
        const valid = participant.identity === 'audio:slots' && publication.kind === Track.Kind.Audio
          && /^slot:[0-4]$/.test(publication.trackName);
        if (publication.isDesired !== valid) publication.setSubscribed(valid);
        const source = valid ? this.sources[Number(publication.trackName.slice(5))] : '';
        if (!valid || publication.isMuted || !publication.track) continue;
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
        // Slot maps are for highlighting, not a playback gate: audio can precede
        // reliable data. Keep elements through silent slots and speaker changes.
        this.elements.get(track)!.muted = source === this.self();
      }
    });
    for (const [track, element] of this.elements) {
      if (!keep.has(track)) { track.detach(element); element.remove(); this.elements.delete(track); }
    }
    this.onChange();
  }

  private clear() {
    for (const [track, element] of this.elements) { track.detach(element); element.remove(); }
    this.elements.clear();
    this.sources = ['', '', '', '', ''];
    this.onSources(this.sources);
  }

  async start() { await this.room?.startAudio(); this.onChange(); }

  async disconnect() {
    if (this.closed) return;
    this.closed = true;
    this.clear();
    await this.room?.dispose();
    // A connect already in flight must settle and release its room too.
    await this.pending?.catch(() => undefined);
    this.room = undefined;
  }
}
