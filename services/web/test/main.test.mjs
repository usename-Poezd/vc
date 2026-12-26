import assert from 'node:assert/strict';
import { test } from 'node:test';
import { browser, flush, load } from './helpers.mjs';

const { RequestError } = await load('api');
async function setup(items = []) {
  const dom = browser();
  window.isSecureContext = true;
  const joins = [];
  const creates = [];
  class Api {
    async list() { return { items, next_cursor: null }; }
    profile() { return { sub: 'participant', organizer: true }; }
    async join(meeting, role) { joins.push([meeting.meeting_id, role]); return {}; }
    async create(title, scenario, mode) {
      creates.push([title, scenario, mode]);
      return { title, scenario, mode, meeting_id: 'created', states: { meeting_state: 'scheduled' } };
    }
  }
  await load('main', { './api': { Api, RequestError }, './room': { async enterRoom() {} } });
  dom.get('#token').value = 'api.pass.sig';
  dom.get('#login').onsubmit({ preventDefault() {} });
  await flush();
  return { ...dom, joins, creates };
}
function button(card, label) { return card.children.at(-1).children.find(item => item.textContent === label); }

test('conference enters as speaker explicitly; legacy webinar keeps viewer join and separate speaker action', async () => {
  // Organizer=false matters for webinar's default role, but conference must not
  // derive its role from an approval or scenario. Use a participant profile here.
  const dom = browser();
  window.isSecureContext = true;
  const joins = [];
  const items = [
    { meeting_id: 'conference', title: 'Встреча', mode: 'conference', scenario: 'lecture', states: { meeting_state: 'live' } },
    { meeting_id: 'legacy', title: 'Старая лекция', scenario: 'lecture', states: { meeting_state: 'live' } },
  ];
  class Api {
    async list() { return { items, next_cursor: null }; }
    profile() { return { sub: 'guest' }; }
    async join(meeting, role) { joins.push([meeting.meeting_id, role]); return {}; }
  }
  await load('main', { './api': { Api, RequestError }, './room': { async enterRoom() {} } });
  dom.get('#token').value = 'api.pass.sig';
  dom.get('#login').onsubmit({ preventDefault() {} });
  await flush();
  const [conference, legacy] = dom.get('#list').children;
  assert.match(conference.children[0].textContent, /Конференция/);
  assert.match(legacy.children[0].textContent, /Вебинар/);
  button(conference, 'Войти как спикер').onclick();
  await flush();
  button(legacy, 'Войти во встречу').onclick();
  await flush();
  assert.deepEqual(joins, [['conference', 'speaker'], ['legacy', 'viewer']]);
  assert.ok(button(conference, 'Войти зрителем'));
  assert.ok(button(legacy, 'Войти как спикер'));
});

test('create submits selected mode independently of the unchanged scenario', async () => {
  const app = await setup();
  app.get('#title').value = 'Обсуждение';
  app.get('#scenario').value = 'lecture';
  app.get('#mode').value = 'conference';
  app.get('#create').onsubmit({ preventDefault() {} });
  await flush();
  app.get('#mode').value = 'webinar';
  app.get('#create').onsubmit({ preventDefault() {} });
  await flush();
  assert.deepEqual(app.creates, [['Обсуждение', 'lecture', 'conference'], ['Обсуждение', 'lecture', 'webinar']]);
});
