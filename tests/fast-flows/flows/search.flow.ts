// The search page.
import { expect } from 'e2e';
import { LOOKS, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = { search: /search/i, tabs: ['Tasks', 'Comments', 'Documents', 'Artifacts', 'Agents', 'Projects', 'All'] };
const COVERS = ['pages/Search.tsx', 'components/search/SearchResultRow.tsx'];
const field = (x: X) => x.main.getByPlaceholder(NAME.search, visible).or(x.main.getByRole('searchbox', visible)).or(x.main.getByRole('textbox', visible)).first();

const find: Steps = async (x) => {
  await x.go('/search');
  await x.step('empty', () => expect(field(x)).toBeVisible());
  await x.step('found', async () => { await field(x).fill('printer'); await x.see(x.other.title); });
};
// A long walk: every tab. The company holds one thing of each kind with the same word in it, so each tab has to show its own and no other.
const WORD = 'lantern';
const walk: Steps = async (x) => {
  await find(x);
  const hits = x.main.getByRole('tabpanel').getByRole('link', visible), all = Object.values(x.extra.found as Record<string, string>);
  const shows = async (tab: string, found: string[]) => {
    await expect(x.main.getByRole('tab', { name: new RegExp(`^${tab}\\s*${found.length}$`), selected: true })).toBeVisible();
    await expect(hits).toHaveCount(found.length);
    for (const words of found) await expect(hits.filter({ hasText: words })).toHaveCount(1);
  };
  await x.step('one of each kind', async () => { await field(x).fill(WORD); await shows('All', all); });
  for (const name of NAME.tabs) await x.step(name, async () => {
    await x.main.getByRole('tab', { name: new RegExp(`^${name}`) }).first().click();
    await shows(name, name === 'All' ? all : [x.extra.found[name]]);
  });
};
const oneOfEach = async ({ maker, world }: Make) => {
  const c = `/api/companies/${world.company.id}`, found = { Tasks: `Order the ${WORD}`, Comments: `The ${WORD} is late`, Documents: `Hang up the ${WORD}`, Artifacts: `Drawing of the ${WORD}`, Agents: `Keeper of the ${WORD}`, Projects: `Feast of the ${WORD}` };
  const holder = await maker.post(`${c}/issues`, { title: 'Draw it first', status: 'todo' }), form = new FormData();
  form.append('file', new Blob(['It is round.'], { type: 'text/plain' }), 'drawing.txt');
  const file = await maker.post(`${c}/issues/${holder.id}/attachments`, form);
  await maker.post(`${c}/issues`, { title: found.Tasks, status: 'todo' });
  await maker.post(`/api/issues/${world.task.id}/comments`, { body: found.Comments });
  await maker.put(`/api/issues/${world.other.id}/documents/plan`, { title: 'Plan', format: 'markdown', body: found.Documents });
  await maker.post(`/api/issues/${holder.id}/work-products`, { type: 'artifact', provider: 'paperclip', title: found.Artifacts, metadata: { attachmentId: file.id } });
  await maker.post(`${c}/agents`, { name: found.Agents, appearance: LOOKS, adapterType: 'process', adapterConfig: { command: process.execPath, args: ['--version'] }, runtimeConfig: { heartbeat: { enabled: false } } });
  await maker.post(`${c}/projects`, { name: found.Projects });
  return { found };
};

export default [
  { name: 'search: find a task by a word', covers: COVERS, roles: { owner: find, operator: find, viewer: find } },
  { name: 'walk: search, every tab', covers: [...COVERS, 'components/PageTabBar.tsx'], sizes: ['computer'], warms: true, roles: { administrator: walk }, prepare: oneOfEach },
] satisfies PaperclipFlow[];
