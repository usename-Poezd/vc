import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { transform } from 'esbuild';

const require = createRequire(import.meta.url);

// Execute the real TypeScript module; only browser/SDK boundaries are replaced
// by the individual tests. Nothing is written into src or dist.
export async function load(name, replacements = {}) {
  const source = await readFile(new URL(`../src/${name}.ts`, import.meta.url), 'utf8');
  const { code } = await transform(source, { loader: 'ts', format: 'cjs', target: 'es2022' });
  const module = { exports: {} };
  new Function('module', 'exports', 'require', code)(module, module.exports,
    dependency => Object.hasOwn(replacements, dependency) ? replacements[dependency] : require(dependency));
  return module.exports;
}

export class Element {
  children = [];
  parent;
  textContent = '';
  hidden = false;
  disabled = false;
  checked = false;
  onclick = null;
  dataset = {};
  attributes = new Map();
  className = '';
  classes = new Set();
  classList = {
    toggle: (name, value) => {
      const enabled = value ?? !this.classes.has(name);
      if (enabled) this.classes.add(name);
      else this.classes.delete(name);
      return enabled;
    },
    remove: name => this.classes.delete(name),
    contains: name => this.classes.has(name),
  };

  constructor(tag = 'div') { this.tagName = tag; }
  get childElementCount() { return this.children.length; }
  reset() {}
  replaceWith(element) {
    const parent = this.parent;
    if (!parent) return;
    const index = parent.children.indexOf(this);
    this.remove();
    element.parent = parent;
    parent.children.splice(index, 0, element);
  }
  focus() { globalThis.document.activeElement = this; }
  setCustomValidity(message) { this.validationMessage = message; }
  click() { this.onclick?.(); }
  insertBefore(element, before) {
    element.remove();
    element.parent = this;
    const index = before ? this.children.indexOf(before) : this.children.length;
    this.children.splice(index, 0, element);
  }
  removeAttribute(name) { this.attributes.delete(name); }
  querySelector(selector) {
    if (selector.startsWith('.')) return this.children.find(child => child.className === selector.slice(1)) ?? null;
    this.queries ??= new Map();
    if (!this.queries.has(selector)) this.queries.set(selector, new Element());
    return this.queries.get(selector);
  }
  prepend(element) {
    element.remove();
    element.parent = this;
    this.children.unshift(element);
  }
  append(...elements) {
    for (const element of elements) {
      element.remove();
      element.parent = this;
      this.children.push(element);
    }
  }
  remove() {
    if (!this.parent) return;
    this.parent.children = this.parent.children.filter(child => child !== this);
    this.parent = undefined;
  }
  replaceChildren(...elements) {
    for (const child of [...this.children]) child.remove();
    this.append(...elements);
  }
  setAttribute(name, value) { this.attributes.set(name, value); }
  querySelectorAll() { return this.devices ?? []; }
}

export function browser() {
  const elements = new Map();
  const timers = new Map();
  let nextTimer = 1;
  const document = {
    createElement: tag => new Element(tag),
    querySelector: selector => {
      if (!elements.has(selector)) elements.set(selector, new Element());
      return elements.get(selector);
    },
  };
  const listeners = new Map();
  const window = {
    addEventListener(type, listener) {
      if (!listeners.has(type)) listeners.set(type, new Set());
      listeners.get(type).add(listener);
    },
    removeEventListener(type, listener) { listeners.get(type)?.delete(listener); },
    setTimeout: (fn, delay) => { const id = nextTimer++; fn.delay = delay; timers.set(id, fn); return id; },
    clearTimeout: id => timers.delete(id),
  };
  document.querySelector('#room').devices = ['microphone', 'camera', 'screen'].map(source => {
    const button = new Element('button');
    button.dataset.source = source;
    return button;
  });
  globalThis.document = document;
  globalThis.window = window;
  globalThis.location = { protocol: 'https:', host: 'meet.example', origin: 'https://meet.example', hash: '', pathname: '/', search: '' };
  globalThis.history = { replaceState(_state, _unused, url) { location.hash = new URL(url, location.origin).hash; } };
  return { elements, timers, get: document.querySelector,
    async dispatch(type, event = {}) {
      for (const listener of [...listeners.get(type) ?? []]) listener(event);
      await flush();
    },
    async tick(delay) {
      const entry = [...timers].find(([, fn]) => fn.delay === delay);
      if (!entry) throw new Error(`No timer for ${delay}ms`);
      timers.delete(entry[0]);
      entry[1]();
      await flush();
    },
  };
}

// Native WebSocket boundary with explicit server delivery and managed clocks.
export function webSockets() {
  const sockets = [];
  globalThis.WebSocket = class {
    sent = [];
    closed = false;
    constructor(url) { this.url = url; sockets.push(this); }
    send(data) { this.sent.push(JSON.parse(data)); }
    close() { this.closed = true; }
    open() { this.onopen?.({}); }
    message(value) { this.onmessage?.({ data: JSON.stringify(value) }); }
    end(code = 1006) { this.onclose?.({ code }); }
  };
  return sockets;
}
export const flush = () => new Promise(resolve => setImmediate(resolve));
