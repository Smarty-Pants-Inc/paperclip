// Agents: the list and an agent's own pages.
import { expect } from 'e2e';
import { button, opens, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  max: 'Maximum', guaranteed: 'Guaranteed', save: 'Save', saveText: 'Save changes', editor: 'Agent YAML configuration',
  actions: (a: string) => `Open actions for ${a}`, duplicate: 'Duplicate agent',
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

const limits = (maxConcurrentRuns: number, reservedRuns: number) =>
  ({ runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns, reservedRuns } } });
const withLimits = async ({ admin, world }: Make) => {
  await admin.patch(`/api/agents/${world.agent.id}`, limits(5, 2));
  return {};
};
const config = (x: X) => `/api/agents/${x.agent.id}/configuration`;
const number = (x: X, name: string) => x.main.getByRole('spinbutton', { name });
const yaml = (x: X) => x.main.getByRole('textbox', { name: NAME.editor });
const advanced = (x: X) => x.go(`/agents/${x.agent.id}/advanced`);
const unchanged = (x: X) => x.see('No unsaved changes in the text');
const openLimits: Steps = async (x) => {
  await advanced(x);
  await x.step('the limits above the text', async () => {
    await expect(number(x, NAME.max)).toHaveValue('5');
    await expect(yaml(x)).toContainText('maxConcurrentRuns: 5');
    await unchanged(x);
    expect((await number(x, NAME.max).boundingBox())!.y).toBeLessThan((await yaml(x).boundingBox())!.y);
    if (x.role === 'administrator') await expect(number(x, NAME.guaranteed)).toHaveValue('2');
    else {
      await expect(number(x, NAME.guaranteed)).toHaveCount(0);
      await expect(x.main).not.toContainText('Guaranteed');
      expect(await x.tries('PATCH', `/api/agents/${x.agent.id}`, limits(5, 3))).toBe(403);
    }
    expect((await x.stored(config(x))).runtimeConfig.heartbeat).toMatchObject(limits(5, 2).runtimeConfig.heartbeat);
  });
};
const noLimits: Steps = async (x) => {
  await advanced(x);
  await x.step('no configuration to read or edit', async () => {
    await x.see(/Missing permission: agents:create/);
    await expect(number(x, NAME.max)).toHaveCount(0);
    await expect(yaml(x)).toHaveCount(0);
    expect(await x.tries('PATCH', `/api/agents/${x.agent.id}`, { runtimeConfig: { heartbeat: { maxConcurrentRuns: 8 } } })).toBe(403);
    expect((await x.stored(config(x))).runtimeConfig.heartbeat.maxConcurrentRuns).toBe(5);
  });
};
const savePanel = async (x: X, reservedRuns = 2) => {
  await button(x.main, NAME.save).click();
  await x.see('Saved');
  expect((await x.stored(config(x))).runtimeConfig.heartbeat).toMatchObject(limits(8, reservedRuns).runtimeConfig.heartbeat);
};
const addTitle = async (x: X) => {
  await yaml(x).getByText('name: ' + x.agent.name).click();
  await x.browser.keyboard.press('End');
  await x.browser.keyboard.press('Enter');
  await x.browser.keyboard.type('title: Answers mail # a note');
  await x.see('Unsaved changes in the text');
};
const saveText = async (x: X, reservedRuns: number) => {
  await button(x.main, NAME.saveText).click();
  await unchanged(x);
  expect(await x.stored(config(x))).toMatchObject({ title: 'Answers mail', ...limits(8, reservedRuns) });
};
const panelFirst: Steps = async (x) => {
  await advanced(x);
  await x.step('type as soon as the panel opens', async () => {
    await number(x, NAME.max).fill('8');
    await unchanged(x);
    await expect(number(x, NAME.max)).toHaveValue('8');
    await x.screen.getByRole('link', { name: 'Overview', exact: true }).first().click();
    await expect(x.screen.getByText('Discard unsaved changes?', visible)).toBeVisible();
    await button(x.screen, 'Keep editing').click();
  });
  await x.step('the text follows a save', async () => {
    await savePanel(x);
    await expect(yaml(x)).toContainText('maxConcurrentRuns: 8');
    await expect(yaml(x)).toContainText('reservedRuns: 2');
  });
  await x.step('a later edit keeps both numbers', async () => { await addTitle(x); await saveText(x, 2); });
};
const textFirst = (conflict: boolean): Steps => async (x) => {
  await openLimits(x);
  await x.step('an unsaved title', async () => {
    await addTitle(x);
    if (conflict) await x.admin.patch(`/api/agents/${x.agent.id}`, { capabilities: 'Reads mail' });
    else {
      await yaml(x).getByText('reservedRuns: 2').click();
      await x.browser.keyboard.press('End');
      await x.browser.keyboard.press('Backspace');
      await x.browser.keyboard.type('1');
    }
  });
  await x.step('only the numbers are saved', async () => {
    await number(x, NAME.max).fill('8');
    if (!conflict) await number(x, NAME.guaranteed).fill('4');
    await savePanel(x, conflict ? 2 : 4);
    await expect(yaml(x)).toContainText('title: Answers mail # a note');
    await x.see('Unsaved changes in the text');
    expect((await x.stored(config(x))).title).toBeNull();
  });
  if (conflict) await x.step('the other edit is not overwritten', async () => {
    await button(x.main, NAME.saveText).click();
    await x.see(/changed while you were editing/);
    await expect(yaml(x)).toContainText('Answers mail');
    expect(await x.stored(config(x))).toMatchObject({ title: null, capabilities: 'Reads mail', ...limits(8, 2) });
  });
  else await x.step('the edited text keeps the new numbers', async () => {
    await expect(yaml(x)).toContainText('maxConcurrentRuns: 8');
    await expect(yaml(x)).toContainText('reservedRuns: 4');
    await saveText(x, 4);
  });
};
const followNumbers: Steps = async (x) => {
  await openLimits(x);
  await x.step('only the untouched number follows another save', async () => {
    await number(x, NAME.max).fill('8');
    await x.admin.patch(`/api/agents/${x.agent.id}`, limits(6, 1));
    await expect(number(x, NAME.guaranteed)).toHaveValue('1');
    await expect(number(x, NAME.max)).toHaveValue('8');
  });
  await x.step('back at the saved number it follows again', async () => {
    await number(x, NAME.max).fill('6');
    await expect(button(x.main, NAME.save)).toHaveCount(0);
    await x.admin.patch(`/api/agents/${x.agent.id}`, limits(7, 1));
    await expect(number(x, NAME.max)).toHaveValue('7');
    expect((await x.stored(config(x))).runtimeConfig.heartbeat.maxConcurrentRuns).toBe(7);
  });
};
const duplicate: Steps = async (x) => {
  await openLimits(x);
  await x.step('a copy gets no guaranteed runs', async () => {
    await x.browser.onDialog('accept');
    await button(x.main, NAME.actions(x.agent.name)).click();
    await button(x.screen, NAME.duplicate).click();
    await x.see(x.agent.name + ' Copy');
    const copy = (await x.stored(`/api/companies/${x.company.id}/agents`)).find((a: any) => a.name === x.agent.name + ' Copy');
    const saved = await x.stored(`/api/agents/${copy.id}/configuration`);
    expect(saved.runtimeConfig.heartbeat).toEqual({ enabled: false, wakeOnDemand: true, maxConcurrentRuns: 5 });
    expect((await x.stored(config(x))).runtimeConfig.heartbeat.reservedRuns).toBe(2);
  });
};
const runs = (name: string, administrator: Steps, other: Record<string, Steps> = {}): PaperclipFlow => ({
  name: 'agent: runs at once: ' + name, covers: [...COVERS, 'components/agent-detail/RunsAtOncePanel.tsx', 'pages/AgentAdvancedTab.tsx'],
  roles: { administrator, ...other }, sizes: ['computer'], prepare: withLimits,
});

export default [
  runs('who sees the numbers', openLimits, { owner: openLimits, viewer: noLimits }),
  runs('save the panel then the text', panelFirst),
  runs('save with an unsaved text', textFirst(false)),
  runs('another editor', textFirst(true)),
  runs('follow changes', followNumbers),
  runs('duplicate', duplicate),
  { name: 'agent: look at each page', covers: COVERS, roles: { owner: eachPage, operator: eachPage, viewer: eachPage } },
  { name: 'agent: from its page into the chat', covers: [...COVERS, 'pages/AgentChat.tsx'], roles: { owner: intoTheChat, operator: intoTheChat, viewer: intoTheChat } },
  opens('page: agents: the list', '/agents/all', (x) => x.agent.name, ['pages/Agents.tsx']),
  { name: "walk: an agent's pages", covers: [...COVERS, 'components/AgentContextualSidebar.tsx'], sizes: ['computer'], warms: true, roles: { administrator: walk } },
] satisfies PaperclipFlow[];
