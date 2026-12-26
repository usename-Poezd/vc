import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { runInNewContext } from 'node:vm';
import { test } from 'node:test';
import { load } from './helpers.mjs';

const worklet = await readFile(new URL('../public/vad-worklet.js', import.meta.url), 'utf8');
function gate() {
  let Processor;
  runInNewContext(worklet, {
    AudioWorkletProcessor: class {}, sampleRate: 48000,
    registerProcessor: (_name, value) => { Processor = value; },
  });
  const processor = new Processor();
  return value => {
    const input = new Float32Array(128).fill(value);
    const output = new Float32Array(128);
    processor.process([[input]], [[output]]);
    return output;
  };
}

test('look-ahead preserves every onset sample while sustained silence reaches exact zero for DTX', () => {
  const process = gate();
  for (let i = 0; i < 30; i++) process(0.001);
  const output = [];
  output.push(...process(0.1));
  for (let i = 0; i < 150; i++) output.push(...process(0.001));
  const onset = output.filter(value => value > 0.09);
  assert.equal(onset.length, 128, 'all first-frame voice samples survive detection latency');
  assert.equal(output.slice(-128).every(value => value === 0), true);
});

test('hysteresis retains quieter syllables but does not open on the same steady background level', () => {
  const silent = gate();
  for (let i = 0; i < 200; i++) silent(0.008);
  assert.equal(silent(0.008).every(value => value === 0), true);
  const speaking = gate();
  speaking(0.1);
  let output;
  for (let i = 0; i < 300; i++) output = speaking(0.008);
  assert.equal(output.every(value => value > 0.007), true, 'release threshold stays below attack threshold');
});

const { VoiceGate } = await load('vad');
function graph() {
  const nodes = [];
  const outputTrack = { stopped: 0, stop() { this.stopped++; } };
  const context = {
    destination: { physical: true },
    audioWorklet: { async addModule() {} }, async resume() {},
    createMediaStreamSource() { return node(); },
    createMediaStreamDestination() { return { ...node(), stream: { getAudioTracks: () => [outputTrack] } }; },
  };
  function node() {
    const value = { connections: [], disconnected: 0, connect(target) { this.connections.push(target); }, disconnect() { this.disconnected++; }, port: { close() {} } };
    nodes.push(value);
    return value;
  }
  globalThis.MediaStream = class { constructor(tracks) { this.tracks = tracks; } };
  globalThis.AudioWorkletNode = class { constructor() { return node(); } };
  return { context, nodes, outputTrack };
}

test('processor connects only to a MediaStream destination and releases processed media without stopping raw input', async () => {
  const { context, nodes, outputTrack } = graph();
  const raw = { stopped: 0, stop() { this.stopped++; } };
  const processor = new VoiceGate();
  await processor.init({ audioContext: context, track: raw });
  assert.equal(nodes.some(node => node.connections.includes(context.destination)), false);
  assert.equal(processor.processedTrack, outputTrack);
  await processor.destroy();
  assert.equal(outputTrack.stopped, 1);
  assert.equal(raw.stopped, 0, 'SDK owns capture and mute');
  assert.equal(nodes[0].disconnected, 1);
  assert.equal(nodes[1].disconnected, 1);
  assert.equal(processor.processedTrack, undefined);
});

test('destroy during worklet module loading cannot recreate a graph or processed track', async () => {
  const { context, nodes } = graph();
  let resolve;
  context.audioWorklet.addModule = () => new Promise(done => { resolve = done; });
  const processor = new VoiceGate();
  const initializing = processor.init({ audioContext: context, track: {} });
  await new Promise(done => setImmediate(done));
  await processor.destroy();
  resolve();
  await initializing;
  assert.equal(nodes.length, 0);
  assert.equal(processor.processedTrack, undefined);
});
