// Chat with an agent in Slack: the set-up, the page of the connection, and whose account it is over there. Slack is made up (product.ts).
import fs from 'node:fs';
import path from 'node:path';
import { expect } from 'e2e';
import { SLACK, button, connectSlack, dialog, pasted, paula, readsWhy, signIn, signedOut, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  choose: 'Choose an active agent', select: (agent: string) => `Select ${agent}`, next: 'Continue', token: 'App configuration access token', advanced: 'Advanced', own: 'Use an existing app', key: 'Bot User OAuth Token', secret: 'Signing Secret', connect: 'Connect Slack app',
  failed: 'Connection failed', reason: /Slack rejected the bot token: invalid_auth/, verify: 'Verify Slack connection', account: 'Connect your Slack account', mine: /^Link .* to my Paperclip account$/, linked: 'Linked to you', test: 'Continue to message test', tryIt: (agent: string) => `Try ${agent} in Slack`, done: 'Done',
  leave: 'Save & exit', installed: 'Installed', app: 'Slackbot', finish: 'Finish setup', credentials: 'Add Slack credentials',
  activity: 'Recent activity', noActivity: 'No connection activity yet.', processed: 'direct message processed', controls: 'Connection health and controls', pause: 'Pause', resume: 'Resume', paused: 'Connection is paused. Resume it to receive new messages.', remove: 'Remove connection', cancel: 'Cancel', asks: 'Remove this connection?',
  invite: 'Invite people', copy: 'Copy invitation', copied: 'Invitation copied', close: 'Close', replay: 'Replay failed publication', queued: 'Publication queued for replay',
  whose: 'Link your external identity', confirm: 'Confirm identity', done2: 'Identity linked', back: 'Return to Slack', ask: 'Request access', asked: /^Access requested\./, gone: 'This identity link is unavailable',
};
const heading = (x: X, name: string) => expect(x.screen.getByRole('heading', { name, exact: true })).toBeVisible();
const endpoints = async (x: X): Promise<any[]> => { const all = await x.stored(`/api/companies/${x.company.id}/chat-endpoints`); return all.endpoints ?? all; };

// ---- the set-up
const toKeys = async (x: X) => {
  await x.go('/apps/chat/connect?provider=slack');
  await x.step('agent chosen', async () => { await button(x.main, NAME.choose).click(); await button(x.screen, NAME.select(x.agent.name)).click(); await expect(button(x.main, NAME.next)).toBeEnabled(); });
  await x.step('asks for the keys', async () => { await button(x.main, NAME.next).click(); await heading(x, NAME.token); await x.browser.waitForURL(/resume=/); await x.main.getByText(NAME.advanced, { exact: true, ...visible }).last().click(); await button(x.main, NAME.own).click(); await heading(x, NAME.credentials); });
};
const enter = async (x: X, key: string) => { await x.main.getByRole('textbox', { name: NAME.key }).fill(key); await x.main.getByRole('textbox', { name: NAME.secret }).fill(SLACK.secret); await button(x.main, NAME.connect).click(); };
const setUp: Steps = async (x) => {
  await toKeys(x);
  await x.step('Slack looks for the server', async () => { await enter(x, SLACK.key(x)); await heading(x, NAME.verify); });
  const her = paula(x, (await endpoints(x))[0]);
  await x.step('asks who the person is there', async () => { await her.knocks(); await heading(x, NAME.account); });
  await x.step('linked', async () => { await her.connects(); await x.main.getByRole('button', { name: NAME.mine }).click(); await x.see(NAME.linked); });
  await x.step('try it', async () => { await button(x.main, NAME.test).click(); await heading(x, NAME.tryIt(x.agent.name)); });
  await x.step('its page', async () => { await button(x.main, NAME.done).click(); await x.browser.waitForURL(/\/apps\/chat\/[^/]+\/settings/); await heading(x, x.agent.name); await x.see('The print shop'); });
  expect((await endpoints(x)).map((e) => e.status)).toEqual(['active']);
};
const wrongKey: Steps = async (x) => {
  await toKeys(x);
  await x.step('refused, and says why', async () => { await enter(x, 'xoxb-wrong'); await expect(x.screen.getByText(NAME.failed, visible).first()).toBeVisible(); await expect(x.screen.getByText(NAME.reason, visible).first()).toBeVisible(); await heading(x, NAME.credentials); });
  expect((await endpoints(x)).map((e) => e.providerAccountId)).toEqual([null]);
};
const later: Steps = async (x) => {
  await toKeys(x);
  await x.step('left', async () => { await button(x.main, NAME.leave).click(); await x.browser.waitForURL(/\/apps$/); await x.main.getByRole('radio', { name: NAME.installed }).click(); await expect(button(x.main, NAME.app)).toBeVisible(); });
  await x.step('the same step', async () => { await button(x.main, NAME.app).click(); await button(x.main, NAME.finish).click(); await heading(x, NAME.credentials); });
  expect(await endpoints(x)).toHaveLength(1);
};

// ---- its page
const page = (x: X, tab: string) => x.go(`/apps/chat/${x.extra.id}/${tab}`);
const state = async (x: X) => (await x.stored(`/api/chat-endpoints/${x.extra.id}`)).status;
// What a person would miss first: the agent's own words have to come back to where she wrote. Twice, because the server once locked itself
// while it wrote down that Slack had taken an answer, and every later one waited for good.
const works: Steps = async (x) => {
  const her = paula(x, x.extra), messages = async (what: string, status: string) => (await x.stored(`/api/chat-endpoints/${x.extra.id}/activity`)).filter((a: any) => a.kind === what && a.status === status).length;
  await page(x, 'activity');
  await x.step('nothing yet', () => x.see(NAME.noActivity));
  for (const [n, words] of [[1, 'Are you there?'], [2, 'And still there?']] as const) await x.step(`answer ${n} reaches her in Slack`, async () => { await her.writes(words); await expect.poll(async () => (await her.reads()).filter((s) => s.includes(`I read: ${words}`)).length).toBe(1); await expect.poll(() => messages('delivery', 'processed')).toBe(n); });
  await x.step('its last messages', async () => { await x.browser.reload(); await x.main.getByRole('heading', { name: NAME.activity }).waitFor(); await expect(x.main.getByText(NAME.processed, visible)).toHaveCount(2); });
  expect(await messages('publication', 'failed')).toBe(0);
};
const invite: Steps = async (x) => {
  await page(x, 'access');
  await x.step('how to join', async () => { await button(x.main, NAME.invite).click(); await expect(dialog(x)).toContainText('/alpha connect'); });
  await x.step('copied', async () => { await button(dialog(x), NAME.copy).click(); await expect(dialog(x).getByText(NAME.copied, visible).first()).toBeVisible(); });
  await button(dialog(x), NAME.close).click();
  expect(await pasted(x)).toContain('/alpha connect');
};
const pauseIt: Steps = async (x) => {
  await page(x, 'activity');
  await x.step('its controls', async () => { await x.main.getByText(NAME.controls, visible).click(); await expect(button(x.main, NAME.pause)).toBeVisible(); });
  await x.step('paused', async () => { await button(x.main, NAME.pause).click(); await x.see(NAME.paused); expect(await state(x)).toBe('paused'); });
  await x.step('resumed', async () => { await button(x.main, NAME.resume).click(); await expect(x.main.getByText(NAME.paused)).toHaveCount(0); await expect.poll(() => state(x)).toBe('active'); });
};
// a viewer sees the buttons all the same
const mayNotTouch: Steps = async (x) => {
  await page(x, 'activity');
  await x.step('its controls', async () => { await x.main.getByText(NAME.controls, visible).click(); await expect(button(x.main, NAME.pause)).toBeVisible(); });
  await x.step('pause: refused, and says why', async () => { await button(x.main, NAME.pause).click(); await readsWhy(x); await expect(x.main.getByText(NAME.paused)).toHaveCount(0); });
  for (const action of ['pause', 'remove']) expect(await x.tries('POST', `/api/chat-endpoints/${x.extra.id}/setup`, { action })).toBe(403);
  expect(await state(x)).toBe('active');
};
const replay: Steps = async (x) => {
  const last = async () => (await x.stored(`/api/chat-endpoints/${x.extra.id}/activity`)).find((a: any) => a.kind === 'publication' && /completed/.test(a.summary)).status;
  await page(x, 'activity');
  await x.step('failed', async () => { await expect(button(x.main, NAME.replay).first()).toBeVisible(); expect(await last()).toBe('failed'); });
  await paula(x, x.extra).clearsTheJam();
  await x.step('sent again', async () => { await button(x.main, NAME.replay).first().click(); await expect(x.screen.getByText(NAME.queued, visible).first()).toBeVisible(); await expect.poll(last).toBe('published'); });
};
const removeIt: Steps = async (x) => {
  const ask = x.screen.getByRole('alertdialog', { name: NAME.asks });
  await page(x, 'activity');
  await x.step('asks first', async () => { await x.main.getByText(NAME.controls, visible).click(); await button(x.main, NAME.remove).click(); await expect(ask).toBeVisible(); });
  await x.step('still there', async () => { await button(ask, NAME.cancel).click(); await expect(ask).toHaveCount(0); expect(await state(x)).toBe('active'); });
  await x.step('removed', async () => { await button(x.main, NAME.remove).click(); await button(ask, NAME.remove).click(); await x.browser.waitForURL(/\/apps(\/|\?|$)(?!chat)/); expect((await endpoints(x)).filter((e) => e.status !== 'archived')).toEqual([]); });
};

// ---- whose account it is
const identity = async (x: X) => { const her = paula(x, x.extra); await her.connects(); return her.link(); };
const linkedTo = async (x: X) => (await x.stored(`/api/chat-endpoints/${x.extra.id}/principals`)).map((p: any) => p.paperclipUserId);
const confirm: Steps = async (x) => {
  const link = await identity(x);
  await x.out(link);
  await x.step('whose it is', async () => { await heading(x, NAME.whose); await expect(x.screen.getByText(/paula/i).first()).toBeVisible(); });
  expect(await linkedTo(x)).toEqual([null]);
  await x.step('linked', async () => { await button(x.screen, NAME.confirm).click(); await heading(x, NAME.done2); await expect(x.screen.getByRole('link', { name: NAME.back })).toBeVisible(); });
  expect(await linkedTo(x)).toEqual([x.me.id]);
  await x.browser.reload();
  await x.step('works only once', () => heading(x, NAME.gone));
};
const signedOutFirst: Steps = async (x) => {
  const link = await identity(x);
  await signedOut(x, link);
  await signIn(x);
  await x.step('the same question', async () => { await heading(x, NAME.whose); await expect(button(x.screen, NAME.confirm)).toBeVisible(); });
};
const stranger: Steps = async (x) => {
  const requests = async () => { const all = await x.stored(`/api/companies/${x.extra.elsewhere}/join-requests?status=pending_approval`); return (all.requests ?? all).filter((r: any) => JSON.stringify(r).includes(x.me.id)).length; };
  const her = paula({ ...x, company: { ...x.company, issuePrefix: x.extra.prefix } } as X, x.extra); await her.connects();
  const link = await her.link();
  await x.out(link);
  await x.step('not a member', async () => { await heading(x, NAME.whose); await expect(button(x.screen, NAME.confirm)).toHaveCount(0); expect(await requests()).toBe(0); });
  await x.step('asked', async () => { await button(x.screen, NAME.ask).click(); await expect(x.screen.getByText(NAME.asked)).toBeVisible(); expect(await requests()).toBe(1); });
  // past the page, too, somebody from outside can't take her account
  expect(await x.tries('POST', '/api/chat-identity-links/confirm', { token: decodeURIComponent(link.split('token=')[1]) })).toBe(403); expect(await linkedTo(x)).toEqual([null]);
};

// ---- what the companies hold
const settled = async ({ admin, world }: Make, id: string, wanted: (a: any) => boolean) => { for (const t0 = Date.now(); !(await admin.get(`/api/chat-endpoints/${id}/activity`)).some(wanted); await new Promise((go) => setTimeout(go, 200))) if (Date.now() - t0 > 90_000) throw new Error(`Slack in ${world.company.name} does not come to rest`); };
const connected = (m: Make) => connectSlack(m, m.maker);
const unlinked = (m: Make) => connectSlack(m);
const answering = async (m: Make) => {
  const c = `/api/companies/${m.world.company.id}`, folder = path.join(m.state, 'folders', m.world.company.id); fs.mkdirSync(folder, { recursive: true });
  const agent = await m.maker.post(`${c}/agents`, { name: 'Gamma', adapterType: 'pi_local', runner: 'legacy', adapterConfig: { command: path.join(import.meta.dirname, '../answers.mjs'), model: 'made-up/one', cwd: folder }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
  for (const t0 = Date.now(); (await m.admin.get(`/api/agents/${agent.id}`)).lifecycleState !== 'ready'; await new Promise((go) => setTimeout(go, 100))) if (Date.now() - t0 > 60_000) throw new Error('the agent that answers does not come up');
  return connected({ ...m, world: { ...m.world, agent } });
};
// Paula writes in a jammed channel: the agent takes it up, and no answer reaches her.
const jammed = async (m: Make) => {
  await m.maker.patch(`/api/agents/${m.world.agent.id}`, { adapterConfig: { command: process.execPath, args: ['--version'], graceSec: 1 } });
  const e = await connected(m);
  await paula(m.world, e).writes('Hello Alpha', 'D0JAM00001');
  await settled(m, e.id, (a) => a.kind === 'publication' && a.status === 'failed' && /completed/.test(a.summary));
  return e;
};
const elsewhere = async (m: Make) => {
  const company = await m.admin.post('/api/companies', { name: `${m.world.company.name} next door` });
  const agent = await m.admin.post(`/api/companies/${company.id}/agents`, { name: 'Gamma', adapterType: 'process', adapterConfig: { command: process.execPath, args: ['--version'] }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
  for (const t0 = Date.now(); (await m.admin.get(`/api/agents/${agent.id}`)).status !== 'idle'; await new Promise((go) => setTimeout(go, 100))) if (Date.now() - t0 > 60_000) throw new Error('the agent next door does not come up');
  return { ...await connectSlack({ ...m, maker: m.admin, world: { ...m.world, company, agent } }), elsewhere: company.id, prefix: company.issuePrefix };
};

const SETUP = ['pages/apps/chat/ChatEndpointSetup.tsx'], DETAIL = ['pages/apps/chat/ChatEndpointDetail.tsx'], IDENTITY = ['pages/apps/chat/ChatIdentityConfirm.tsx'], sizes = ['computer'];
export default [
  { name: 'Slack: set it up', covers: SETUP, sizes, roles: { owner: setUp, operator: setUp } },
  { name: 'Slack: a wrong key', covers: SETUP, sizes, roles: { owner: wrongKey, operator: wrongKey } },
  { name: 'Slack: finish the set-up later', covers: SETUP, sizes, roles: { owner: later } },
  { name: 'Slack: whether it works', covers: DETAIL, sizes, roles: { owner: works, operator: works }, prepare: answering },
  { name: 'Slack: invite people', covers: DETAIL, sizes, roles: { owner: invite }, prepare: connected },
  { name: 'Slack: pause and resume', covers: DETAIL, sizes, roles: { owner: pauseIt, operator: pauseIt, viewer: mayNotTouch }, prepare: connected },
  { name: 'Slack: send a failed message again', covers: DETAIL, sizes, roles: { owner: replay, operator: replay }, prepare: jammed },
  { name: 'Slack: remove it', covers: DETAIL, sizes, roles: { owner: removeIt, operator: removeIt }, prepare: connected },
  { name: "Slack: it's my account", covers: IDENTITY, roles: { owner: confirm, operator: confirm, viewer: confirm }, prepare: unlinked },
  { name: "Slack: it's my account, sign in first", covers: [...IDENTITY, 'pages/Auth.tsx'], roles: { operator: signedOutFirst }, prepare: unlinked },
  { name: 'Slack: not a member yet', covers: IDENTITY, roles: { owner: stranger }, prepare: elsewhere },
] satisfies PaperclipFlow[];
