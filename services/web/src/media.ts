import {
  ConnectionState, LogLevel, Room, RoomEvent, Track,
  createLocalScreenTracks, createLocalVideoTrack,
  setLogLevel, supportsVP9, type LocalTrack, type LocalAudioTrack, type LocalParticipant,
} from 'livekit-client';
import { Stage, isUser } from './stage';
import { PersonalAudio } from './audio';
import { VoiceGate } from './vad';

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

    case 'camera':
      return createLocalVideoTrack();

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
  private readonly publishing = new Set<LocalTrack>();
  private closed = false;

  constructor(
    root: HTMLElement,
    private readonly onChange: () => void,
    onDisconnect: () => void,
    onError: (message: string) => void,
    onReconnect: () => void = () => {},
  ) {
    this.stage = new Stage(root);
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

    this.room.on(RoomEvent.AudioPlaybackStatusChanged, onChange);
    this.room.on(RoomEvent.ConnectionStateChanged, onChange);
    this.room.on(RoomEvent.Reconnected, onReconnect);
    this.room.on(RoomEvent.TrackSubscriptionFailed, () => onError('Не удалось получить дорожку участника.'));
    this.room.on(RoomEvent.Disconnected, () => {
      if (!this.closed) onDisconnect();
    });
  }

  get blockedAudio() { return this.audio.blocked; }
  get count() { return this.stage.count; }

  get reconnecting() {
    const state = this.room.state;
    return state === ConnectionState.Reconnecting || state === ConnectionState.SignalReconnecting;
  }

  private refresh() {
    if (this.closed) return;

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
    this.stage.update(this.room);
    this.onChange();
  }

  async connect(url: string, token: string) {
    // ICE-серверы приходят от SFU, без внешнего списка STUN на клиенте.
    await this.room.connect(url, token, { autoSubscribe: false });
    this.refresh();
  }

  get participantSID() { return this.room.localParticipant.sid; }

  authorizeAudio(expiresAt: string) {
    this.audio.authorize(expiresAt);
  }

  async disconnect() {
    if (this.closed) return;
    this.closed = true;
    this.stage.clear();

    // Между захватом и подтверждением публикации SDK ещё может не видеть трек.
    for (const track of this.publishing) track.stop();
    await Promise.all([this.room.dispose(), this.audio.disconnect()]);
  }

  enabled(source: Source) {
    const publication = this.room.localParticipant.getTrackPublication(sources[source]);
    return !publication?.isMuted && publication?.track?.mediaStreamTrack.readyState === 'live';
  }

  async toggle(source: Source) {
    const participant = this.room.localParticipant;
    const previous = participant.getTrackPublication(sources[source])?.track;
    if (previous) {
      const turnOff = this.enabled(source);
      previous.stop();
      await participant.unpublishTrack(previous);
      if (turnOff || this.closed) return;
    }

    if (source !== 'microphone' && !supportsVP9()) {
      throw new Error('В браузере нет поддержки VP9.');
    }

    const track = await capture(source, participant);
    // Пользователь мог покинуть встречу, пока системный диалог был открыт.
    if (this.closed) {
      track.stop();
      return;
    }

    this.publishing.add(track);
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
      if (this.closed) { track.stop(); return; }
      await participant.publishTrack(track, { source: sources[source] });
    } catch (error) {
      track.stop();
      throw error;
    } finally {
      this.publishing.delete(track);
      this.refresh();
    }
  }

  async startAudio() {
    await this.audio.start();
    this.onChange();
  }
}
