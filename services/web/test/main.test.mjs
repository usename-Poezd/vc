import assert from 'node:assert/strict';
import { test } from 'node:test';
import { browser, flush, load } from './helpers.mjs';

const { RequestError } = await load('api');
async function setup({ items = [], host = true } = {}) {
  const dom = browser();
  window.isSecureContext = true;
  const joins = [], creates = [], rooms = [];
  class Api {
    async list() { return { items, next_cursor: null }; }
    profile() { return { sub: 'participant', organizer: host }; }
    async join(...args) { joins.push(args); return { node_id: 'edge' }; }
    async transition(meeting) { return { ...meeting, states: { meeting_state: 'live' } }; }
    async create(title, defaults) {
      creates.push([title, defaults]);
      return { title, default_permissions: defaults, meeting_id: 'created', states: { meeting_state: 'scheduled' } };
    }
  }
  await load('main', { './api': { Api, RequestError }, './room': { async enterRoom(...args) { rooms.push(args); } } });
  dom.get('#token').value = 'api.pass.sig';
  dom.get('#login').onsubmit({ preventDefault() {} }); await flush();
  return { ...dom, joins, creates, rooms };
}
function button(card, label) { return card.children.at(-1).children.find(item => item.textContent === label); }
const live = { meeting_id: 'meeting', title: 'Встреча', default_permissions: { microphone: false, camera: false, screen: false }, states: { meeting_state: 'live' } };

for (const host of [false, true]) {
  test(`live meeting has one role-free entry (host=${host})`, async () => {
    const app = await setup({ items: [live], host });
    const card = app.get('#list').children[0];
    assert.equal(card.children[0].textContent, 'В эфире');
    assert.deepEqual(card.children.at(-1).children.map(item => item.textContent), host ? ['Войти во встречу', 'Завершить'] : ['Войти во встречу']);
    button(card, 'Войти во встречу').onclick(); await flush();
    assert.deepEqual(app.joins, [[live]]);
    assert.equal(app.rooms.length, 1);
  });
}

test('start and enter uses the same role-free entry', async () => {
  const app = await setup({ items: [{ ...live, states: { meeting_state: 'scheduled' } }] });
  button(app.get('#list').children[0], 'Начать и войти').onclick(); await flush();
  assert.deepEqual(app.joins, [[live]]);
  assert.equal(app.rooms.length, 1);
});

test('creation submits three explicit defaults without any scenario or mode', async () => {
  const app = await setup();
  app.get('#title').value = 'Обсуждение';
  app.get('#create').onsubmit({ preventDefault() {} }); await flush();
  app.get('#default-camera').checked = true;
  app.get('#create').onsubmit({ preventDefault() {} }); await flush();
  assert.deepEqual(app.creates, [
    ['Обсуждение', { microphone: false, camera: false, screen: false }],
    ['Обсуждение', { microphone: false, camera: true, screen: false }],
  ]);
});
