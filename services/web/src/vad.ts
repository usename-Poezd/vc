import { Track, type AudioProcessorOptions, type TrackProcessor } from 'livekit-client';

// Runs before the Opus encoder, never connected to the physical audio output.
export class VoiceGate implements TrackProcessor<Track.Kind.Audio, AudioProcessorOptions> {
  readonly name = 'voice-gate';
  processedTrack?: MediaStreamTrack;
  private source?: MediaStreamAudioSourceNode;
  private node?: AudioWorkletNode;
  private destination?: MediaStreamAudioDestinationNode;
  private generation = 0;

  async init(options: AudioProcessorOptions) { await this.restart(options); }

  async restart({ audioContext, track }: AudioProcessorOptions) {
    const cleanup = this.destroy();
    const generation = this.generation;
    await cleanup;
    await audioContext.audioWorklet.addModule('/vad-worklet.js');
    if (generation !== this.generation) return;
    await audioContext.resume();
    if (generation !== this.generation) return;
    this.source = audioContext.createMediaStreamSource(new MediaStream([track]));
    this.node = new AudioWorkletNode(audioContext, 'voice-gate', {
      numberOfInputs: 1, numberOfOutputs: 1, outputChannelCount: [1],
    });
    this.destination = audioContext.createMediaStreamDestination();
    this.source.connect(this.node);
    this.node.connect(this.destination);
    this.processedTrack = this.destination.stream.getAudioTracks()[0];
  }

  async destroy() {
    this.generation++;
    this.source?.disconnect();
    this.node?.disconnect();
    this.node?.port.close();
    this.processedTrack?.stop();
    this.source = undefined;
    this.node = undefined;
    this.destination = undefined;
    this.processedTrack = undefined;
  }
}
