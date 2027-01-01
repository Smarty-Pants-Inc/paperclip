// Agents: the list and an agent's own pages.
import { expect } from 'e2e';
import { button, opens, visible, type PaperclipFlow, type Steps } from '../product.ts';

const NAME = {
  chat: (a: string) => `Chat with ${a}`, message: 'editable markdown', menu: (a: string) => `${a} navigation`,
  tabs: [['Identity', /identity/], ['Harness / Runtime', /runtime/], ['Secrets & variables', /secrets/], ['Permissions / Trust', /permissions/], ['Advanced', /advanced/], ['Activity', /activity/], ['Runs', /runs/], ['Costs', /costs/], ['Budgets', /budget/], ['Overview', /overview/]] as [string, RegExp][],
};
const COVERS = ['pages/AgentDetailPage.tsx', 'pages/AgentDetail.tsx'];

const eachPage: Steps = async (x) => {
  await x.go(`/agents/${x.agent.id}`);
  await x.step('overview', () => expect(x.screen.getByRole('heading', { name: new RegExp(x.agent.name) }).first()).toBeVisible());
  for (const page of ['identity', 'permissions', 'runs', 'budget']) await x.step(page, async () => { await x.go(`/agents/${x.agent.id}/${page}`); await expect(x.screen.getByText(x.agent.name, visible).first()).toBeVisible(); });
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
  await x.step('Overview', () => expect(x.main).toContainText(x.agent.name));
  for (const [name, url] of NAME.tabs) await x.step(name, async () => {
    const link = menu.getByRole('link', { name, exact: true }).first();
    await link.click(); await x.browser.waitForURL(url); await expect(link).toBeVisible();
    await expect(x.main).not.toContainText(/something went wrong|page not found/i);
  });
};

export default [
  { name: 'agent: look at each page', covers: COVERS, roles: { owner: eachPage, operator: eachPage, viewer: eachPage } },
  { name: 'agent: from its page into the chat', covers: [...COVERS, 'pages/AgentChat.tsx'], roles: { owner: intoTheChat, operator: intoTheChat, viewer: intoTheChat } },
  opens('page: agents: the list', '/agents/all', (x) => x.agent.name, ['pages/Agents.tsx']),
  { name: "walk: an agent's pages", covers: [...COVERS, 'components/AgentContextualSidebar.tsx'], sizes: ['computer'], warms: true, roles: { administrator: walk } },
] satisfies PaperclipFlow[];
