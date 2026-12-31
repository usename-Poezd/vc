import {
  ConnectionState, DataPacket_Kind, LocalVideoTrack, LogLevel, ParticipantEvent, Room, RoomEvent, Track,
  createLocalScreenTracks,
  setLogLevel, supportsVP9, type LocalTrack, type LocalAudioTrack, type LocalParticipant,
} from 'livekit-client';
import { Stage, isUser } from './stage';
import { PersonalAudio } from './audio';
import { VoiceGate } from './vad';
import { RoomControl, requestTopic, stateTopic, serverIdentity, type Command, type ControlError } from './room-control';

// Сигнальные сообщения SDK могут содержать реквизиты подключения.
setLogLevel(LogLevel.silent);

export type Source = 'camera' | 'microphone' | 'screen';

const sources: Record<Source, Track.Source> = {
  camera: Track.Source.Camera,
  microphone: Track.Source.Microphone,
  screen: Track.Source.ScreenShare,
};

async function capture(source: Source, participant: LocalParticipant): Promise<LocalTrack> {
  switch (source) {
    case 'microphone': {
      // createTracks supplies the room's AudioContext before setProcessor;
      // createLocalAudioTrack({processor}) in SDK 2.26.3 does not.
      const [track] = await participant.createTracks({
        audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true }, video: false,
      });
      return track;
    }

    case 'camera': {
      // Own this capture: SDK-managed tracks may restart after a delayed
      // permissions query, even after stop/unpublish has revoked the source.
      const stream = await navigator.mediaDevices.getUserMedia({
        audio: false, video: { width: { ideal: 1280 }, height: { ideal: 720 } },
      });
      return new LocalVideoTrack(stream.getVideoTracks()[0], undefined, true);
    }

    case 'screen': {
      const [video] = await createLocalScreenTracks({ audio: false, systemAudio: 'exclude' });
      return video;
    }
  }
}

// Каждый вход создаёт новую комнату. SDK восстанавливает её при сетевом сбое,
// но после явного выхода повторное подключение требует нового join в Go API.
export class Call {
  private readonly room = new Room({
    adaptiveStream: true,
    dynacast: true,
    stopLocalTrackOnUnpublish: true,
    publishDefaults: {
      videoCodec: 'vp9', backupCodec: false, simulcast: false,
      scalabilityMode: 'L3T3_KEY', red: false, dtx: true,
    },
  });

  private readonly stage: Stage;
  private readonly audio: PersonalAudio;
  readonly control: RoomControl;
  private readonly captures = new Map<LocalTrack, Source>();
  private readonly attempts: Record<Source, number> = { microphone: 0, camera: 0, screen: 0 };
  private readonly permissions: Record<Source, boolean> = { microphone: false, camera: false, screen: false };
  private closed = false;
  private roster: readonly string[] = [];
  private displayNames?: Readonly<Record<string, string>>;

  private readonly permissionsChanged = () => {
    if (this.closed) return;
    const names: Record<Source, string> = { microphone: 'микрофон', camera: 'камеру', screen: 'показ экрана' };
    let changed = false;
    const available: string[] = [];
    for (const source of Object.keys(sources) as Source[]) {
      const allowed = this.allowed(source);
      if (!allowed) this.revoke(source);
      if (allowed !== this.permissions[source]) changed = true;
      if (allowed) available.push(names[source]);
      this.permissions[source] = allowed;
    }
    if (changed) this.onPermission(available.length ? `Можно включить ${available.join(', ')}` : '');
    this.refresh();
  };

  allowed(source: Source): boolean {
    const permission = this.room.localParticipant.permissions;
    return !this.closed && !!permission?.canPublish
      && !!permission.canPublishSources?.includes(Track.sourceToProto(sources[source]));
  }

  private revoke(source: Source) {
    this.attempts[source]++;
    const participant = this.room.localParticipant;
    const publication = participant.getTrackPublication(sources[source]);
    const tracks = new Set<LocalTrack>();
    if (publication?.track) tracks.add(publication.track);
    for (const [track, capturedSource] of this.captures) if (capturedSource === source) tracks.add(track);
    for (const track of tracks) {
      track.stop();
      this.captures.delete(track);
      void participant.unpublishTrack(track).catch(() => {
        if (!this.closed) this.onError('Не удалось снять публикацию устройства.');
      });
    }
  }

  constructor(
    root: HTMLElement,
    private readonly onChange: () => void,
    onDisconnect: () => void,
    private readonly onError: (message: string) => void,
    private readonly onPermission: (message: string) => void = () => {},
    onControlError: (error: ControlError) => void = () => {},
  ) {
    this.stage = new Stage(root);
    this.control = new RoomControl(
      payload => this.room.localParticipant.publishData(payload, { reliable: true, topic: requestTopic }),
      () => {
        const roster = this.control.participation?.roster;
        const names = this.control.participation?.display_names;
        if (!this.closed && roster && (roster.length !== this.roster.length
          || roster.some((identity, index) => identity !== this.roster[index] || names?.[identity] !== this.displayNames?.[identity]))) {
          this.roster = roster;
          this.displayNames = names;
          this.stage.update(this.room, roster, names);
        }
        onChange();
      }, error => {
        if (this.closed) return;
        if (error.code === 'invalid_stream') {
          void this.disconnect().then(onDisconnect, onDisconnect);
        } else onControlError(error);
      },
    );
    this.room.on(RoomEvent.DataReceived, (payload, participant, kind, topic, _encryption, participantIdentity) => {
      // SFU-authored packets carry an authenticated identity but no remote peer.
      // Never accept controls relayed from an ordinary participant.
      if (kind === DataPacket_Kind.RELIABLE && topic === stateTopic
        && !participant && participantIdentity === serverIdentity) this.control.receive(payload);
    });
    this.room.on(RoomEvent.Reconnecting, () => this.control.interrupted());
    this.room.on(RoomEvent.SignalReconnecting, () => this.control.interrupted());
    this.room.on(RoomEvent.Reconnected, () => this.control.sync());
    this.audio = new PersonalAudio(root, () => this.room.localParticipant.identity,
      sources => this.stage.speakersChanged(sources), onChange, this.room);
    const refresh = () => this.refresh();

    // Состояние берём из SDK, а не из последней нажатой кнопки: публикация
    // может исчезнуть при остановке демонстрации в системном интерфейсе.
    for (const event of [
      RoomEvent.ParticipantConnected, RoomEvent.ParticipantDisconnected, RoomEvent.ParticipantNameChanged,
      RoomEvent.TrackPublished, RoomEvent.TrackUnpublished, RoomEvent.TrackSubscribed, RoomEvent.TrackUnsubscribed,
      RoomEvent.LocalTrackPublished, RoomEvent.LocalTrackUnpublished, RoomEvent.TrackMuted, RoomEvent.TrackUnmuted,
      RoomEvent.Connected, RoomEvent.Reconnected,
    ]) {
      this.room.on(event, refresh);
    }

    this.room.localParticipant.on(ParticipantEvent.ParticipantPermissionsChanged, this.permissionsChanged);
    this.room.on(RoomEvent.Connected, this.permissionsChanged);
    this.room.on(RoomEvent.Reconnected, this.permissionsChanged);
    this.room.on(RoomEvent.AudioPlaybackStatusChanged, onChange);
    this.room.on(RoomEvent.ConnectionStateChanged, onChange);
    this.room.on(RoomEvent.TrackSubscriptionFailed, () => onError('Не удалось получить дорожку участника.'));
    this.room.on(RoomEvent.Disconnected, () => {
      if (!this.closed) {
        this.control.interrupted();
        onDisconnect();
      }
    });
  }

  get blockedAudio() { return this.audio.blocked; }
  get count() { return this.control.participation?.count; }

  get reconnecting() {
    const state = this.room.state;
    return state === ConnectionState.Reconnecting || state === ConnectionState.SignalReconnecting;
  }

  private refresh() {
    if (this.closed) return;

    for (const track of this.captures.keys()) {
      if (track.mediaStreamTrack.readyState !== 'live') this.captures.delete(track);
    }
    for (const participant of this.room.remoteParticipants.values()) {
      const bridge = participant.identity.startsWith('bridge:');
      for (const publication of participant.trackPublications.values()) {
        if (publication.kind !== Track.Kind.Video) continue;
        const identity = bridge ? publication.trackName : participant.identity;
        const wanted = isUser(identity)
          && (!bridge || identity !== this.room.localParticipant.identity);
        if (publication.isDesired !== wanted) publication.setSubscribed(wanted);
      }
    }
    this.stage.update(this.room, this.control.participation?.roster, this.control.participation?.display_names);
    this.onChange();
  }

  async connect(url: string, token: string) {
    // ICE-серверы приходят от SFU, без внешнего списка STUN на клиенте.
    await this.room.connect(url, token, { autoSubscribe: false });
    if (this.closed) return;
    this.permissionsChanged();
    this.control.sync();
  }

  command(command: Command, signal?: AbortSignal) {
    return this.control.request(command, signal);
  }

  async disconnect() {
    if (this.closed) return;
    this.closed = true;
    this.control.close();
    this.stage.clear();
    this.room.localParticipant.off(ParticipantEvent.ParticipantPermissionsChanged, this.permissionsChanged);
    for (const source of Object.keys(sources) as Source[]) this.revoke(source);
    await Promise.all([this.room.dispose(), this.audio.disconnect()]);
  }

  enabled(source: Source) {
    const publication = this.room.localParticipant.getTrackPublication(sources[source]);
    return !publication?.isMuted && publication?.track?.mediaStreamTrack.readyState === 'live';
  }

  async toggle(source: Source) {
    if (!this.allowed(source)) return;
    const attempt = ++this.attempts[source];
    const valid = () => this.allowed(source) && this.attempts[source] === attempt;
    const participant = this.room.localParticipant;
    const previous = participant.getTrackPublication(sources[source])?.track;
    if (previous) {
      const turnOff = this.enabled(source);
      previous.stop();
      this.captures.delete(previous);
      await participant.unpublishTrack(previous);
      if (turnOff || !valid()) return;
    }

    if (source !== 'microphone' && !supportsVP9()) {
      throw new Error('В браузере нет поддержки VP9.');
    }

    const track = await capture(source, participant);
    if (!valid()) { track.stop(); return; }
    this.captures.set(track, source);
    track.mediaStreamTrack.addEventListener?.('ended', () => {
      this.captures.delete(track);
      this.refresh();
    }, { once: true });
    try {
      if (source === 'microphone') {
        const gate = new VoiceGate();
        try {
          await (track as LocalAudioTrack).setProcessor(gate);
        } catch (error) {
          await gate.destroy();
          throw error;
        }
      }
      if (!valid()) { track.stop(); return; }
      await participant.publishTrack(track, { source: sources[source] });
      if (!valid()) {
        track.stop();
        await participant.unpublishTrack(track);
      }
    } catch (error) {
      track.stop();
      if (valid()) throw error;
    } finally {
      if (!valid() || track.mediaStreamTrack.readyState !== 'live') this.captures.delete(track);
      this.refresh();
    }
  }

  async startAudio() {
    await this.audio.start();
    this.onChange();
  }
}
