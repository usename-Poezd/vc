import { Track, type Participant, type Room } from 'livekit-client';
import { participantLabel } from './identity';

const userID = /^[A-Za-z0-9_-]{1,128}$/;
export const isUser = (identity: string) => userID.test(identity);

class Tile {
  readonly element = document.createElement('div');
  private readonly avatar = document.createElement('div');
  private readonly caption = document.createElement('div');
  private readonly video = document.createElement('video');
  private track?: Track;

  constructor(readonly identity: string, private readonly screen: boolean) {
    this.element.className = 'tile';
    this.element.classList.toggle('screen', screen);
    this.avatar.className = 'avatar';
    this.caption.className = 'caption';
    this.video.autoplay = true;
    this.video.playsInline = true;
    this.video.muted = true;
    this.element.append(this.avatar, this.video, this.caption);
  }

  update(participant: Participant | undefined, track?: Track, names?: Readonly<Record<string, string>>) {
    const local = !!participant?.isLocal;
    const name = participantLabel(this.identity, names, participant?.identity === this.identity ? participant.name : undefined);
    this.element.classList.toggle('local', local);
    this.caption.textContent = `${name}${this.screen ? ' · Экран' : ''}${local ? ' · Вы' : ''}`;
    this.avatar.textContent = name.slice(0, 2).toLocaleUpperCase('ru');
    if (this.track !== track) {
      this.track?.detach(this.video);
      this.track = track;
      track?.attach(this.video);
    }
    const visible = track?.mediaStreamTrack.readyState === 'live';
    this.video.hidden = !visible;
    this.avatar.hidden = !!visible;
  }

  speaking(active: boolean) { this.element.classList.toggle('speaking', active); }
  remove() { this.track?.detach(this.video); this.element.remove(); }
}

// Stage handles video only; PersonalAudio owns any audio in this room.
export class Stage {
  private readonly tiles = new Map<string, Tile>();
  private active = new Set<string>();
  private participants = 0;
  constructor(private readonly root: HTMLElement) {}
  get count() { return this.participants; }

  private show(key: string, identity: string, participant: Participant | undefined, screen: boolean, track?: Track, names?: Readonly<Record<string, string>>) {
    let tile = this.tiles.get(key);
    if (!tile) {
      tile = new Tile(identity, screen);
      this.tiles.set(key, tile);
      this.root.append(tile.element);
    }
    tile.update(participant, track, names);
    tile.speaking(this.active.has(identity));
  }

  update(room: Room, roster: readonly string[] = [], displayNames?: Readonly<Record<string, string>>) {
    const visible = new Set<string>();
    const people = new Map<string, { participant?: Participant; track?: Track }>();
    for (const identity of roster) people.set(identity, {});
    const screens = new Map<string, { participant: Participant; track?: Track }>();
    const render = (participant: Participant) => {
      const bridge = participant.identity.startsWith('bridge:');
      const direct = people.get(participant.identity);
      if (!bridge && !direct) return;
      if (direct) direct.participant = participant;
      for (const publication of participant.trackPublications.values()) {
        const identity = bridge ? publication.trackName : participant.identity;
        const person = direct ?? people.get(identity);
        if (!person || (bridge && identity === room.localParticipant.identity)) continue;
        const track = publication.isMuted ? undefined : publication.track;
        // Direct cameras win over mirrored ones; an empty viewer avatar does not.
        if (publication.source === Track.Source.Camera && publication.kind === Track.Kind.Video
          && (!person.track || !bridge)) {
          if (!bridge || !person.participant) person.participant = participant;
          person.track = track;
        }
        if (publication.source === Track.Source.ScreenShare && publication.kind === Track.Kind.Video
          && (!screens.has(identity) || !bridge)) screens.set(identity, { participant, track });
      }
    };
    render(room.localParticipant);
    room.remoteParticipants.forEach(participant => {
      if (!participant.identity.startsWith('bridge:')) render(participant);
    });
    room.remoteParticipants.forEach(participant => {
      if (participant.identity.startsWith('bridge:')) render(participant);
    });
    for (const [identity, person] of people) {
      const key = `participant:${identity}`;
      visible.add(key);
      this.show(key, identity, person.participant, false, person.track, displayNames);
    }
    for (const [identity, screen] of screens) {
      const key = `screen:${identity}`;
      visible.add(key);
      this.show(key, identity, screen.participant, true, screen.track, displayNames);
    }
    this.participants = people.size;
    for (const [key, tile] of this.tiles) {
      if (!visible.has(key)) { tile.remove(); this.tiles.delete(key); }
    }
    this.root.classList.toggle('sharing', screens.size > 0);
  }

  speakersChanged(sources: readonly string[]) {
    this.active = new Set(sources.filter(isUser));
    for (const tile of this.tiles.values()) tile.speaking(this.active.has(tile.identity));
  }

  clear() {
    this.participants = 0;
    this.active.clear();
    for (const tile of this.tiles.values()) tile.remove();
    this.tiles.clear();
    this.root.classList.remove('sharing');
  }
}
