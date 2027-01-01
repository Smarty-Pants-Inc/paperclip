// The apps that a company's agents may use.
import { expect } from 'e2e';
import { ACTIONS, CLUB, PRESS, button, connectApp, dialog, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  app: /Leaflet press$/, agents: 'Which agents can use this connection', some: /^Just agents I pick/, all: /^Any agent/, choose: 'Choose agents', allow: (agent: string) => `Allow ${agent}`, done: 'Done', notYours: /^You cannot edit agent /, anyAgent: 'Any agent can use this connection.',
  set: (action: string, to: 'Off' | 'Ask first' | 'Allowed') => `${action}: ${to}`, find: 'Find an action', read: /^Read 2$/, write: /^Write 2$/, everything: /^All 4$/, refresh: 'Refresh actions',
  rename: 'Rename app', appName: 'App name', save: 'Save', readOnly: 'Viewer access is read-only', review: /^Review/, waiting: 'Waiting for your OK', once: 'Allow once', decline: 'Decline', nothing: 'Nothing is waiting for your OK right now.',
  reconnect: 'Reconnect', notConnected: 'Not connected', mayNot: "You don't have permission to reconnect this identity.", connect: 'Connect your own MCP server', display: 'Display name', check: 'Check link', ready: 'Leaflet press is ready.', gone: /This app doesn.t exist anymore/, installed: 'Installed',
  add: 'Add', byAddress: /MCP server URL/, address: 'https://example.com/actions', next: 'Continue', forAll: /available to all agents/, clientId: /^Client ID/, secret: /client secret/i, waits: /Waiting for/,
  advanced: /Advanced/, ownApp: /Use your own LinkedIn OAuth app/, go: 'Continue to sign in',
  url: 'MCP server URL', later: 'Save & exit', connectIt: 'Connect Executor',
};
const permissions = async (x: X) => { await x.go(`/apps/${x.extra.id}/permissions`); };
const choice = (x: X, name: string | RegExp) => x.main.getByRole('radio', { name });
const again = async (x: X) => { await x.browser.reload(); await expect(x.main.getByRole('heading', { name: NAME.app })).toBeVisible(); };
// What an agent of the company may do with the app, as the server works it out for a run.
const may = async (x: X, agentId: string): Promise<string[]> => { const all = await x.stored(`/api/companies/${x.company.id}/tools/profiles/effective/agents/${agentId}`); return all.installedConnections.some((c: any) => (c.connectionId ?? c.id) === x.extra.id) ? all.allowedTools.map((t: any) => t.title ?? t.name).sort() : []; };
const every = Object.values(ACTIONS).sort();
const asks = async (x: X) => (await x.stored(`/api/companies/${x.company.id}/tools/action-requests`)).actionRequests;

// ---- who may use it
const allow = (x: X, agent: string) => dialog(x).getByRole('checkbox', { name: NAME.allow(agent) });
const oneAgent: Steps = async (x) => {
  await permissions(x);
  await x.step('any agent', () => expect(choice(x, NAME.all)).toBeChecked());
  await x.step('one chosen', async () => {
    await choice(x, NAME.some).click(); await button(x.main, NAME.choose).click(); await allow(x, 'Beta').click(); await expect(allow(x, 'Beta')).toBeChecked();
  });
  await x.step('only that one', async () => { await button(dialog(x), NAME.done).click(); await expect.poll(() => may(x, x.extra.beta.id)).toEqual(every); await expect.poll(() => may(x, x.agent.id)).toEqual([]); });
  await x.step('still so after a reload', async () => { await again(x); await expect(choice(x, NAME.some)).toBeChecked(); await x.see('Beta'); });
};
const anyAgent: Steps = async (x) => {
  await permissions(x);
  await x.step('one agent', () => expect(choice(x, NAME.some)).toBeChecked());
  expect(await may(x, x.agent.id)).toEqual([]);
  await x.step('any agent', async () => { await choice(x, NAME.all).click(); await expect(choice(x, NAME.all)).toBeChecked(); await expect.poll(() => may(x, x.agent.id)).toEqual(every); });
  await x.step('still so after a reload', async () => { await again(x); await expect(choice(x, NAME.all)).toBeChecked(); });
};
// an operator may not give an app to an agent that is somebody else's own
const notTheirs: Steps = async (x) => {
  await permissions(x);
  await x.step('refused, and says why', async () => {
    await choice(x, NAME.some).click(); await button(x.main, NAME.choose).click(); await expect.poll(() => may(x, x.extra.beta.id)).toEqual([]);
    await allow(x, x.agent.name).click(); await expect(x.screen.getByText(NAME.notYours, visible).first()).toBeVisible(); expect(await may(x, x.agent.id)).toEqual([]); await expect(allow(x, x.agent.name)).not.toBeChecked();
  });
  await x.step('back', () => button(dialog(x), NAME.done).click());
};
const onlyReads: Steps = async (x) => {
  await permissions(x);
  await x.step('who may use it, and no choice', async () => { await x.see(NAME.anyAgent); await x.see(ACTIONS.print); await expect(choice(x, NAME.some)).toHaveCount(0); await expect(choice(x, NAME.set(ACTIONS.print, 'Off'))).toHaveCount(0); });
  await x.step('no new name, and says why', async () => { await rename(x, 'My press'); await expect(x.screen.getByText(NAME.readOnly, visible).first()).toBeVisible(); expect((await x.stored(`/api/tool-connections/${x.extra.id}`)).name).toBe('Leaflet press'); });
};

// ---- what it may do
const askOrOff: Steps = async (x) => {
  const print = NAME.set(ACTIONS.print, 'Ask first'), remove = NAME.set(ACTIONS.remove, 'Off');
  await permissions(x);
  await x.step('all allowed', () => expect(choice(x, NAME.set(ACTIONS.print, 'Allowed'))).toBeChecked());
  await x.step('one off', async () => { await choice(x, remove).click(); await expect(choice(x, remove)).toBeChecked(); await expect.poll(() => may(x, x.agent.id)).toEqual(every.filter((a) => a !== ACTIONS.remove)); });
  await x.step('one asks first', async () => { await choice(x, print).click(); await expect(choice(x, print)).toBeChecked(); await expect.poll(async () => JSON.stringify(await x.stored(`/api/companies/${x.company.id}/tools/policies`))).toContain('require_approval'); });
  await x.step('still so after a reload', async () => { await again(x); await expect(choice(x, remove)).toBeChecked(); await expect(choice(x, print)).toBeChecked(); await expect(choice(x, NAME.set(ACTIONS.read, 'Allowed'))).toBeChecked(); });
};
const findAction: Steps = async (x) => {
  const shown = async (...actions: string[]) => { for (const a of Object.values(ACTIONS)) await expect(x.main.getByRole('radiogroup', { name: `${a} permission` })).toHaveCount(actions.includes(a) ? 1 : 0); };
  await permissions(x);
  await x.step('all', () => shown(...every));
  await x.step('by a word', async () => { await x.main.getByRole('textbox', { name: NAME.find }).fill('print'); await shown(ACTIONS.print); });
  await x.step('only reading', async () => { await x.main.getByRole('textbox', { name: NAME.find }).fill(''); await button(x.main, NAME.read).click(); await shown(ACTIONS.list, ACTIONS.read); });
  await x.step('only writing', async () => { await button(x.main, NAME.write).click(); await shown(ACTIONS.print, ACTIONS.remove); });
};
const rename = async (x: X, to: string) => { await button(x.main, NAME.rename).click(); await x.main.getByRole('textbox', { name: NAME.appName }).fill(to); await button(x.main, NAME.save).first().click(); };
const newName: Steps = async (x) => {
  await permissions(x);
  await x.step('old', () => expect(x.main.getByRole('heading', { name: NAME.app })).toBeVisible());
  await x.step('new', async () => { await rename(x, 'Paper office'); await expect(x.main.getByRole('heading', { name: /Paper office$/ })).toBeVisible(); });
  expect((await x.stored(`/api/tool-connections/${x.extra.id}`)).name).toBe('Paper office');
  await x.go('/apps');
  await x.step('among the accounts', async () => { await x.main.getByRole('radio', { name: NAME.installed }).click(); await button(x.main, 'Leaflet press').click(); await x.see('Paper office'); });
};

// ---- what waits for a yes
const toReview = async (x: X) => { await permissions(x); await x.step('one waits', async () => { await x.main.getByRole('link', { name: NAME.review }).click(); await x.see(NAME.waiting); await x.see(ACTIONS.print); }); };
const allowOnce: Steps = async (x) => {
  expect((await asks(x)).length).toBe(1);
  await toReview(x);
  await x.step('allowed', async () => { await button(x.main, NAME.once).click(); await expect(button(x.main, NAME.once)).toHaveCount(0); await expect.poll(async () => (await asks(x)).length).toBe(0); });
  await expect.poll(async () => { const did = await x.stored(`/api/tool-connections/${x.extra.id}/test-calls/${x.extra.asked}`); return [did.phase, did.error ?? '']; }).toEqual(['done', '']);
};
const decline: Steps = async (x) => {
  await toReview(x);
  await x.step('declined', async () => { await button(x.main, NAME.decline).click(); await expect(button(x.main, NAME.decline)).toHaveCount(0); await expect.poll(async () => (await asks(x)).length).toBe(0); });
  expect((await x.stored(`/api/tool-connections/${x.extra.id}/test-calls/${x.extra.asked}`)).phase).toBe('denied');
};

// ---- it isn't connected any more
const lost = async (x: X) => { await x.go(`/apps/app/${x.extra.applicationId}`); };
const state = async (x: X) => (await x.stored(`/api/companies/${x.company.id}/tools/connections`)).connections.filter((c: any) => c.applicationId === x.extra.applicationId).map((c: any) => [c.id, c.status]);
const toConnect: Steps = async (x) => {
  await lost(x);
  await x.step('not connected', async () => { await x.see(NAME.notConnected); await expect(button(x.main, NAME.reconnect)).toBeVisible(); });
  await x.step('the page for this app', async () => { await button(x.main, NAME.reconnect).click(); await expect(x.main.getByRole('heading', { name: NAME.connect })).toBeVisible(); await x.see(`${PRESS}/`); await expect(x.main.getByRole('textbox', { name: NAME.display })).toHaveValue('Leaflet press'); });
};
const reconnect: Steps = async (x) => {
  await toConnect(x);
  await x.step('ready', async () => { await button(x.main, NAME.check).click(); await expect(x.main.getByRole('heading', { name: NAME.ready })).toBeVisible(); });
  expect(await state(x)).toEqual([[x.extra.id, 'active']]);
};
// ---- an app that wants a sign-in, for all agents
const kept = async (x: X, is: (app: any) => boolean) => {
  const apps = (await x.stored(`/api/companies/${x.company.id}/tools/connections`)).connections.filter(is);
  expect(apps.length).toBe(1);
  expect((await x.stored(`/api/tool-connections/${apps[0].id}/installs`)).installs.map((i: any) => [i.targetType, i.targetId])).toEqual([['company', x.company.id]]);
};
// the club knows nobody yet, so the page asks for the name under which Paperclip is registered there
const registered: Steps = async (x) => {
  await x.go('/apps');
  await x.step('its address', async () => { await button(x.main, NAME.add).click(); await x.screen.getByRole('menuitem', { name: NAME.byAddress }).click(); await x.main.getByPlaceholder(NAME.address).fill(CLUB); await button(x.main, NAME.next).click(); await x.see(NAME.forAll); });
  await x.step('asks for a name', async () => { await button(x.main, NAME.check).click(); await expect(x.main.getByRole('textbox', { name: NAME.clientId })).toBeVisible(); });
  await x.step('on to the sign-in', async () => { await x.main.getByRole('textbox', { name: NAME.clientId }).fill('leaflet-office'); await button(x.main, NAME.check).click(); await x.see(NAME.waits); });
  await kept(x, (app) => app.config?.url === CLUB);
};
// LinkedIn opens in a window of its own. The real one is never reached: a made-up page answers, and counts how often it was opened.
const leftAndBack: Steps = async (x) => {
  let opened = 0;
  await x.browser.route(/^https:\/\/www\.linkedin\.com\/oauth\//, async (route) => { opened += 1; await route.fulfill({ status: 200, contentType: 'text/html', body: '<h1>LinkedIn</h1>' }); });
  const signIn = async (times: number) => {
    await x.go('/apps/connect?source=linkedin');
    await button(x.main, NAME.advanced).click(); await button(x.main, NAME.ownApp).click();
    await x.main.getByRole('textbox', { name: NAME.clientId }).fill('leaflet-office'); await x.main.getByLabel(NAME.secret).fill('made-up');
    await button(x.main, NAME.go).click(); await expect.poll(() => opened).toBe(times);
  };
  await x.step('the sign-in opens', () => signIn(1));
  await x.step('left', async () => { await x.go('/apps'); await expect(button(x.main, NAME.add)).toBeVisible(); });
  await x.step('back, and it opens again', () => signIn(2));
  await kept(x, (app) => app.config?.sourceTemplateKey === 'linkedin');
};
// an app with a setup page of its own: saved for later, then taken up again where it was left
const later: Steps = async (x) => {
  const saved = async () => (await x.stored(`/api/companies/${x.company.id}/tools/connections`)).connections.filter((c: any) => c.config?.sourceTemplateKey === 'executor');
  await x.go('/apps/connect?source=executor');
  await x.step('saved for later', async () => { await x.main.getByLabel(NAME.url, { exact: true }).fill(PRESS); await x.see(NAME.forAll); await button(x.main, NAME.later).click(); await expect(button(x.main, NAME.add)).toBeVisible(); });
  const [draft] = await saved();
  expect(draft.status).toBe('draft');
  await x.go(`/apps/connect?source=executor&resume=${draft.id}`);
  await x.step('connected', async () => { await button(x.main, NAME.connectIt).click(); await expect.poll(async () => (await saved()).map((c: any) => [c.id, c.status])).toEqual([[draft.id, 'active']]); await expect(button(x.main, NAME.add)).toBeVisible(); });
  await kept(x, (app) => app.id === draft.id);
};
const mayNotReconnect: Steps = async (x) => {
  await lost(x);
  await x.step('no button, and says why', async () => { await x.see(NAME.notConnected); await x.see(NAME.mayNot); await expect(button(x.main, NAME.reconnect)).toHaveCount(0); });
};
const gone: Steps = async (x) => {
  await x.go(`/apps/app/${x.company.id}`);
  await x.step('says so', () => x.see(NAME.gone));
};

// ---- what the companies hold
const connected = async ({ maker, world }: Make) => connectApp(maker, world.company.id);
const twoAgents = (chosen: boolean) => async ({ maker, world }: Make) => {
  const beta = await maker.post(`/api/companies/${world.company.id}/agents`, { name: 'Beta', adapterType: 'process', adapterConfig: { command: process.execPath, args: ['--version'] }, runtimeConfig: { heartbeat: { enabled: false } } });
  return { ...await connectApp(maker, world.company.id, chosen ? { agents: [beta.id] } : {}), beta };
};
const asked = async ({ maker, world }: Make) => {
  const app = await connectApp(maker, world.company.id, { askFirst: [ACTIONS.print] });
  return { ...app, asked: (await maker.post(`/api/tool-connections/${app.id}/test-calls`, { agentId: world.agent.id, toolName: 'print_leaflet', parameters: {} })).actionRequestId };
};
// The owner of a company doesn't administer the server, and somebody else there has an agent of their own, too.
const colleague = async ({ admin, world }: Make) => {
  await admin.post(`/api/companies/${world.company.id}/agents`, { name: 'Gamma', adapterType: 'process', adapterConfig: { command: process.execPath, args: ['--version'] }, runtimeConfig: { heartbeat: { enabled: false } } });
  return {};
};
const disconnected = async (m: Make) => { await colleague(m); const app = await connected(m); await m.maker.json('DELETE', `/api/tool-connections/${app.id}`); await m.maker.patch(`/api/tool-applications/${app.applicationId}`, { status: 'active' }); return app; };

const DETAIL = ['pages/apps/AppDetail.tsx'], ACTION = [...DETAIL, 'pages/apps/app-detail/PermissionsPanel.tsx'], LOST = ['pages/apps/AppNotConnected.tsx'], SETUP = ['pages/apps/AppsConnect.tsx', 'features/connections/ConnectionSetupFlow.tsx'];
export default [
  { name: 'app: only one agent may use it', covers: ACTION, roles: { owner: oneAgent, operator: oneAgent }, prepare: twoAgents(false) },
  { name: 'app: any agent may use it', covers: ACTION, roles: { owner: anyAgent, operator: anyAgent }, prepare: twoAgents(true) },
  { name: "app: somebody else's agent may not use it", covers: ACTION, roles: { operator: notTheirs }, prepare: twoAgents(false) },
  { name: 'app: who may use it, only to read', covers: ACTION, roles: { viewer: onlyReads }, prepare: connected },
  { name: 'app: an action asks first, another is off', covers: ACTION, roles: { owner: askOrOff, operator: askOrOff }, prepare: connected },
  { name: 'app: find an action', covers: ACTION, roles: { owner: findAction }, prepare: connected },
  { name: 'app: rename it', covers: [...DETAIL, 'pages/apps/Browse.tsx'], roles: { owner: newName, operator: newName }, prepare: connected },
  { name: 'app: allow once what waits', covers: [...DETAIL, 'pages/apps/app-detail/ReviewPanel.tsx', 'pages/apps/ReviewQueueCard.tsx'], roles: { owner: allowOnce, operator: allowOnce }, prepare: asked },
  { name: 'app: decline what waits', covers: [...DETAIL, 'pages/apps/app-detail/ReviewPanel.tsx', 'pages/apps/ReviewQueueCard.tsx'], roles: { owner: decline, operator: decline }, prepare: asked },
  { name: 'app: connect it again', covers: [...LOST, ...SETUP], roles: { owner: reconnect, operator: reconnect, viewer: mayNotReconnect }, prepare: disconnected },
  { name: 'app: one that wants a registered name', covers: SETUP, roles: { owner: registered, operator: registered }, prepare: colleague },
  { name: 'app: back to a sign-in that was left', covers: SETUP, roles: { owner: leftAndBack, operator: leftAndBack }, prepare: colleague },
  { name: 'app: saved for later, then connected', covers: [SETUP[0], 'features/connections/remote-mcp/RemoteMcpProductionSetup.tsx'], roles: { owner: later, operator: later }, prepare: colleague },
  { name: "app: it doesn't exist", covers: LOST, roles: { owner: gone } },
] satisfies PaperclipFlow[];
