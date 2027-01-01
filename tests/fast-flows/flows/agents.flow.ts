// Agents: the list and an agent's own pages.
import { expect } from 'e2e';
import { button, opens, visible, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  chat: (a: string) => `Chat with ${a}`, message: 'editable markdown', menu: (a: string) => `${a} navigation`,
  // each page: its name in the menu, its address, and words that stand only in its own part
  tabs: {
    overview: ['Overview', /\/overview$/, 'Events this week'], identity: ['Identity', /\/identity$/, 'Instructions bundles are only available for local adapters.'], runtime: ['Harness / Runtime', /\/runtime$/, 'Thinking effort'],
    secrets: ['Secrets & variables', /\/secrets$/, 'Secret access'], permissions: ['Permissions / Trust', /\/permissions$/, 'No connectors are allowed yet.'], advanced: ['Advanced', /\/advanced$/, 'Runs at once'],
    activity: ['Activity', /\/activity$/, 'Export CSV'], runs: ['Runs', /\/runs$/, 'No runs match these filters.'], costs: ['Costs', /\/costs$/, /^No cost events for Alpha/], budgets: ['Budgets', /\/budgets$/, 'No cap configured'],
  } as Record<string, [string, RegExp, string | RegExp]>,
};
const COVERS = ['pages/AgentDetailPage.tsx', 'pages/AgentDetail.tsx'];

// The agent's name stands above every page, so it says nothing about the page itself.
const shows = async (x: X, page: string) => {
  await expect(x.screen.getByRole('heading', { name: new RegExp(x.agent.name), ...visible }).first()).toBeVisible();
  await x.see(x.agent.name);
  await x.see(NAME.tabs[page][2]);
};
const eachPage: Steps = async (x) => {
  await x.go(`/agents/${x.agent.id}`);
  await x.step('overview', () => shows(x, 'overview'));
  for (const page of ['identity', 'permissions', 'runs', 'budget', 'budgets']) await x.step(page, async () => {
    await x.go(`/agents/${x.agent.id}/${page}`);
    await shows(x, page === 'budget' ? 'budgets' : page);
  });
};
const intoTheChat: Steps = async (x) => {
  const chat = button(x.screen, NAME.chat(x.agent.name)).first();
  await x.go(`/agents/${x.agent.id}`);
  await x.step('overview', () => expect(chat).toBeVisible());
  await x.step('chat', async () => { await chat.click(); await x.browser.waitForURL(/chats/); await expect(x.screen.getByRole('textbox', { name: NAME.message, ...visible }).last()).toBeVisible(); });
};
// A long walk: every tab by its link.
const walk: Steps = async (x) => {
  const menu = x.screen.getByRole('navigation', { name: NAME.menu(x.agent.name) });
  await x.go(`/agents/${x.agent.id}/overview`);
  const marked = () => x.browser.evaluate((name: string) => [...document.querySelectorAll(`nav[aria-label="${name}"] [aria-current=page]`)].map((e) => (e.textContent ?? '').trim()), NAME.menu(x.agent.name));
  await x.step('at the start', () => shows(x, 'overview'));
  const [overview, ...others] = Object.keys(NAME.tabs);
  for (const page of [...others, overview]) await x.step(NAME.tabs[page][0], async () => {
    const [name, url] = NAME.tabs[page];
    const link = menu.getByRole('link', { name, exact: true }).first();
    await link.click(); await x.browser.waitForURL(url);
    await shows(x, page); await expect.poll(marked).toEqual([name]); await expect(link).toBeVisible();
    await expect(x.main).not.toContainText(/something went wrong|page not found/i);
  });
};

export default [
  { name: 'agent: look at each page', covers: COVERS, roles: { owner: eachPage, operator: eachPage, viewer: eachPage } },
  { name: 'agent: from its page into the chat', covers: [...COVERS, 'pages/AgentChat.tsx'], roles: { owner: intoTheChat, operator: intoTheChat, viewer: intoTheChat } },
  opens('page: agents: the list', '/agents/all', (x) => x.agent.name, ['pages/Agents.tsx']),
  { name: "walk: an agent's pages", covers: [...COVERS, 'components/AgentContextualSidebar.tsx'], sizes: ['computer'], warms: true, roles: { administrator: walk } },
] satisfies PaperclipFlow[];
