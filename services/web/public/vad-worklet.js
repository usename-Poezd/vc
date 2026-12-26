// Forty milliseconds of look-ahead retain the attack of a word. Hysteresis and
// a 250 ms hangover avoid chopping quiet syllables; DTX receives actual silence.
class VoiceGate extends AudioWorkletProcessor {
  constructor() {
    super();
    this.delay = new Float32Array(Math.ceil(sampleRate * 0.04));
    this.offset = 0;
    this.hold = 0;
    this.gain = 1;
  }

  process(inputs, outputs) {
    const input = inputs[0]?.[0];
    const output = outputs[0][0];
    let energy = 0;
    if (input) for (let i = 0; i < input.length; i++) energy += input[i] * input[i];
    const rms = input ? Math.sqrt(energy / input.length) : 0;
    const threshold = this.hold > 0 ? 0.006 : 0.012;
    if (rms >= threshold) this.hold = Math.ceil(sampleRate * 0.29);
    const target = this.hold > 0 ? 1 : 0;
    // Open immediately: the audio in the delay precedes the detection frame.
    if (target) this.gain = 1;
    const release = 1 / (sampleRate * 0.005);
    for (let i = 0; i < output.length; i++) {
      if (!target) this.gain = Math.max(0, this.gain - release);
      output[i] = this.delay[this.offset] * this.gain;
      this.delay[this.offset] = input?.[i] ?? 0;
      this.offset = (this.offset + 1) % this.delay.length;
    }
    this.hold = Math.max(0, this.hold - output.length);
    return true;
  }
}
registerProcessor('voice-gate', VoiceGate);
