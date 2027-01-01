// Pages for engineers, which no menu leads to: access profiles and gateways. A profile says which tools an agent may use; through a
// gateway a program outside uses the tools of one profile.
import { expect } from 'e2e';
import { ACTIONS, Elsewhere, button, connectApp, dialog, visible, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  profile: 'Leaflet readers', name: 'Name', next: 'Continue', allTools: /^All Leaflet press tools/, choose: 'Select agents', done: 'Done', save: 'Save profile', saved: 'Profile saved', mayNot: 'Access profiles require editing access',
  edit: 'Edit', update: 'Save', updated: 'Profile updated', remove: 'Remove', removed: 'Assignment removed', nobody: 'Not assigned yet', delete: 'Delete', deleted: 'Profile deleted',
  gateway: 'Toggle gateway', off: 'Gateway off', on: 'Gateway on', issue: 'Issue token', tokenName: /^Token name/, copyNow: /^New token/, dismiss: 'Dismiss new token', noGateway: "Couldn't load the gateway", why: /^Connection management requires an active, eligible company membership/,
};
const note = (x: X, text: string) => expect(x.screen.getByText(text, { exact: true, ...visible }).first()).toBeVisible();
const tools = (x: X) => `/api/companies/${x.company.id}/tools`;
const profiles = async (x: X): Promise<any[]> => (await x.stored(`${tools(x)}/profiles`)).profiles;
const mine = async (x: X, name: string) => (await profiles(x)).find((p) => p.name === name);
// The tools that this profile gives to the company's agent.
const given = async (x: X): Promise<string[]> => (await x.stored(`${tools(x)}/profiles/effective/agents/${x.agent.id}`)).allowedTools.map((t: any) => t.title ?? t.name).sort();
// An agent that has the app has the one tool that comes with it. The others it gets from a profile, and only if it has the app.
const every = Object.values(ACTIONS).sort(), withTheApp = [ACTIONS.read];

// ---- profiles
// The agent doesn't have the app yet: the page says so, and whoever may gives it there.
const lacks = (x: X) => x.main.getByText(`${x.agent.name} can't use these tools yet: Leaflet press isn't given to this agent.`, { exact: true, ...visible });
const giveIt = (x: X) => button(x.main, `Give Leaflet press to ${x.agent.name}`);
const lacksApp = async (x: X) => { await expect(lacks(x)).toBeVisible(); await expect(giveIt(x)).toHaveCount(x.role === 'owner' ? 1 : 0); expect(await given(x)).toEqual([]); };
const fillIn = async (x: X) => {
  await x.go('/apps/advanced/profiles/new');
  await x.step('a name', async () => { await x.main.getByRole('textbox', { name: NAME.name, exact: true }).fill(NAME.profile); await expect(button(x.main, NAME.next)).toBeEnabled(); });
  await x.step('its tools', async () => { await button(x.main, NAME.next).click(); await x.main.getByRole('checkbox', { name: NAME.allTools }).click(); await x.see('Allows 4 of 4 tools'); });
  await x.step('who gets it', async () => { await button(x.main, NAME.next).click(); await button(x.main, NAME.choose).click(); await dialog(x).getByRole('checkbox', { name: `Allow ${x.agent.name}` }).click(); await button(dialog(x), NAME.done).click(); await x.see(x.agent.name); });
};
const make: Steps = async (x) => {
  expect(await given(x)).toEqual(withTheApp);
  await fillIn(x);
  await x.step('saved', async () => { await button(x.main, NAME.save).click(); await note(x, NAME.saved); await x.see(ACTIONS.print); });
  expect((await mine(x, NAME.profile)).status).toBe('active'); expect(await given(x)).toEqual(every);
};
const makeWithout: Steps = async (x) => {
  expect(await given(x)).toEqual([]);
  await fillIn(x);
  await x.step('says that the app is missing', () => lacksApp(x));
  await x.step('saved, and still says so', async () => { await button(x.main, NAME.save).click(); await note(x, NAME.saved); await lacksApp(x); });
  if (x.role === 'owner') {
    await x.step('the app given', async () => { await giveIt(x).click(); await expect(lacks(x)).toHaveCount(0); await expect(giveIt(x)).toHaveCount(0); expect(await given(x)).toEqual(every); });
  } else {
    // the agent belongs to somebody else
    expect(await x.tries('PUT', `/api/tool-connections/${x.extra.id}/installs`, { installs: [{ targetType: 'agent', targetId: x.agent.id }] })).toBe(403);
    expect(await given(x)).toEqual([]);
  }
};
const makeRefused: Steps = async (x) => {
  await x.go('/apps/advanced/profiles/new');
  await x.step('says who may', async () => { await expect(x.main.getByRole('heading', { name: NAME.mayNot })).toBeVisible(); await expect(x.main.getByRole('textbox')).toHaveCount(0); });
  expect(await x.tries('POST', `${tools(x)}/profiles`, { profileKey: 'readers', name: NAME.profile, status: 'active', defaultAction: 'allow', entries: [] })).toBe(403); expect(await mine(x, NAME.profile)).toBeUndefined();
};
const open = async (x: X) => { await x.go(`/apps/advanced/profiles/${x.extra.profile}`); };
const rename: Steps = async (x) => {
  await open(x);
  await x.step('old', () => expect(x.main.getByRole('heading', { name: NAME.profile })).toBeVisible());
  await x.step('new', async () => { await button(x.main, NAME.edit).click(); await dialog(x).getByRole('textbox', { name: NAME.name }).fill('Leaflet printers'); await button(dialog(x), NAME.update).click(); await note(x, NAME.updated); await expect(x.main.getByRole('heading', { name: 'Leaflet printers' })).toBeVisible(); });
  expect((await x.stored(`${tools(x)}/profiles`)).profiles.find((p: any) => p.id === x.extra.profile).name).toBe('Leaflet printers');
};
const takeAway: Steps = async (x) => {
  await open(x);
  await x.step('assigned', async () => { await expect(button(x.main, NAME.remove)).toBeVisible(); expect(await given(x)).toEqual(every); });
  await x.step('asks first', async () => { await button(x.main, NAME.remove).click(); await expect(dialog(x)).toBeVisible(); expect(await given(x)).toEqual(every); });
  await x.step('nobody has it', async () => { await button(dialog(x), NAME.remove).click(); await note(x, NAME.removed); await x.see(NAME.nobody); expect(await given(x)).toEqual(withTheApp); });
};
const takeAwayWithout: Steps = async (x) => {
  await open(x);
  await x.step('assigned, and says that the app is missing', async () => { await expect(button(x.main, NAME.remove)).toBeVisible(); await lacksApp(x); });
  await x.step('asks first', async () => { await button(x.main, NAME.remove).click(); await expect(dialog(x)).toBeVisible(); expect(await given(x)).toEqual([]); });
  await x.step('nobody has it', async () => {
    await button(dialog(x), NAME.remove).click(); await note(x, NAME.removed); await x.see(NAME.nobody); await expect(lacks(x)).toHaveCount(0);
    expect((await mine(x, NAME.profile)).bindings).toEqual([]); expect(await given(x)).toEqual([]);
  });
};
const remove: Steps = async (x) => {
  await open(x);
  await x.step('asks first', async () => { await button(x.main, NAME.delete).click(); await expect(dialog(x)).toBeVisible(); expect(await mine(x, NAME.profile)).toBeTruthy(); });
  await x.step('gone', async () => { await button(dialog(x), NAME.delete).click(); await note(x, NAME.deleted); expect(await mine(x, NAME.profile)).toBeUndefined(); await expect(x.main.getByText(NAME.profile)).toHaveCount(0); });
};

// ---- a gateway
const printer = new Elsewhere();
const uses = async (x: X, token: string) => (await printer.send('POST', x.extra.address, { jsonrpc: '2.0', id: 1, method: 'tools/list', params: {} }, token)).status;
const turnOff: Steps = async (x) => {
  const isOn = async () => (await x.stored(`${tools(x)}/gateways`)).gateways.find((g: any) => g.id === x.extra.gateway).status;
  await x.go(`/apps/gateways/${x.extra.gateway}/overview`);
  const toggle = x.main.getByRole('switch', { name: NAME.gateway });
  await x.step('on', () => expect(toggle).toBeChecked());
  await x.step('off', async () => { await toggle.click(); await note(x, NAME.off); await expect(toggle).not.toBeChecked(); expect(await isOn()).toBe('disabled'); expect(await uses(x, x.extra.token)).not.toBe(200); });
  await x.step('on again', async () => { await toggle.click(); await note(x, NAME.on); await expect(toggle).toBeChecked(); expect(await isOn()).toBe('active'); expect(await uses(x, x.extra.token)).toBe(200); });
};
const token: Steps = async (x) => {
  await x.go(`/apps/gateways/${x.extra.gateway}/tokens`);
  await x.step('named', async () => { await button(x.main, NAME.issue).click(); await x.main.getByRole('textbox', { name: NAME.tokenName }).fill('The printer'); });
  let shown = '';
  await x.step('shown once', async () => {
    await button(x.main, NAME.issue).last().click(); await x.see(NAME.copyNow); shown = (await x.main.getByText(/^pcgw_/).first().textContent())!.trim();
    // the picture is taken at the end of the step: no key in it
    await button(x.main, NAME.dismiss).click(); await expect(x.main.getByText(shown)).toHaveCount(0);
  });
  expect(await uses(x, shown)).toBe(200); expect(await uses(x, `${shown}x`)).toBe(401);
};
const gatewayRefused: Steps = async (x) => {
  await x.go(`/apps/gateways/${x.extra.gateway}/overview`);
  await x.step('not shown, and says why', async () => { await x.see(NAME.noGateway); await x.see(NAME.why); await expect(x.main.getByRole('switch')).toHaveCount(0); });
  const at = `/api/tool-gateway/gateways/${x.extra.gateway}`, now = async () => (await x.stored(`${tools(x)}/gateways`)).gateways.map((g: any) => [g.id, g.status]), before = await now();
  expect(before).toEqual([[x.extra.gateway, 'active']]);
  expect(await x.tries('PATCH', at, { companyId: x.company.id, status: 'disabled' })).toBe(403);
  expect(await x.tries('POST', `${at}/tokens`, { companyId: x.company.id, name: 'second', clientLabel: 'second', allowedActions: ['tools/list'] })).toBe(403);
  expect(await now()).toEqual(before); expect(await uses(x, x.extra.token)).toBe(200);
};

// ---- what the companies hold
const app = async ({ maker, world }: Make, agents: string[] = []) => connectApp(maker, world.company.id, { agents, gives: agents.length ? withTheApp : undefined });
const appGiven = async (m: Make) => app(m, [m.world.agent.id]);
const profileOf = async (m: Make, id: string) => {
  const c = `/api/companies/${m.world.company.id}/tools/profiles`, made = await m.maker.post(c, { profileKey: 'readers', name: NAME.profile, status: 'active', defaultAction: 'deny', entries: [{ selectorType: 'connection', effect: 'include', connectionId: id }] });
  await m.maker.post(`${c}/${made.id}/bind`, { targetType: 'agent', targetId: m.world.agent.id });
  return { profile: made.id };
};
const profile = async (m: Make) => profileOf(m, (await app(m)).id), profileGiven = async (m: Make) => profileOf(m, (await appGiven(m)).id);
const gateway = async (m: Make) => {
  const { profile: profileId } = await profile(m), g = await m.maker.post(`/api/companies/${m.world.company.id}/tools/gateways`, { name: 'Print room', profileId });
  const t = await m.maker.post(`/api/tool-gateway/gateways/${g.id}/tokens`, { companyId: m.world.company.id, name: 'first', clientLabel: 'first', allowedActions: ['tools/list', 'tools/call'], expiresAt: '2099-01-01T00:00:00.000Z' });
  return { gateway: g.id, address: `/mcp/gateways/${g.gatewayPublicId}`, token: t.token };
};

const sizes = ['computer'], ONE = ['pages/tools/profiles/ProfileDetailRoute.tsx', 'pages/tools/profiles/ProfileDetail.tsx'], NEW = ['pages/tools/profiles/ProfileWizardRoute.tsx', 'pages/tools/profiles/ProfileWizard.tsx'], GATEWAY = ['pages/apps/gateways/GatewayDetail.tsx'];
export default [
  { name: 'profile: make one', covers: NEW, sizes, roles: { owner: make, operator: make }, prepare: appGiven },
  { name: 'profile: make one for an agent without the app', covers: NEW, roles: { owner: makeWithout, operator: makeWithout }, prepare: (m: Make) => app(m) },
  { name: 'profile: who may not make one', covers: NEW.slice(0, 1), sizes, roles: { viewer: makeRefused } },
  { name: 'profile: rename it', covers: ONE, sizes, roles: { owner: rename, operator: rename }, prepare: profile },
  { name: 'profile: take it from an agent', covers: ONE, sizes, roles: { owner: takeAway, operator: takeAway }, prepare: profileGiven },
  { name: 'profile: take it from an agent without the app', covers: ONE, roles: { owner: takeAwayWithout, operator: takeAwayWithout }, prepare: profile },
  { name: 'profile: delete it', covers: ONE, sizes, roles: { owner: remove, operator: remove }, prepare: profile },
  { name: 'gateway: turn it off and on', covers: GATEWAY, sizes, roles: { owner: turnOff, operator: turnOff, viewer: gatewayRefused }, prepare: gateway },
  { name: 'gateway: make a token', covers: GATEWAY, sizes, roles: { owner: token, operator: token }, prepare: gateway },
] satisfies PaperclipFlow[];
