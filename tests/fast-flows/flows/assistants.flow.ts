// Assistants from outside that work with a company's data: the person lets them in, and takes the access back.
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { expect } from 'e2e';
import { ASSISTANT, Elsewhere, button, pasted, product, signIn, signedOut, visible, type Api, type Make, type PaperclipFlow, type Steps, type X } from '../product.ts';

const NAME = {
  assistant: 'Leaflet helper', heading: 'Connect Leaflet helper to Paperclip', write: 'Write all of your Paperclip data', connect: 'Connect organization', cancel: 'Cancel',
  readOnlyRole: 'Your role in this organization is read-only.', readOnly: 'Read only', startNew: 'Start a new connection from your assistant.', signIn: 'Sign in / Create account',
  code: 'Enter the code shown by your assistant', next: 'Continue', approved: 'Access approved', declined: 'Connection declined', otherCode: 'Enter a different code',
  revokeConnection: 'Revoke connection', none: 'No assistant connections.', revoke: /^Revoke .*Leaflet helper connection$/, noneHere: (company: string) => `No assistants connected to ${company} yet.`,
  invite: 'Copy invitation', copiedInvitation: 'Copied to clipboard', manual: 'Set up manually', copyAddress: 'Copy MCP server URL', copied: 'Copied',
};
const COVERS = ['pages/McpConnect.tsx'];
const DEVICE = 'urn:ietf:params:oauth:grant-type:device_code', address = `${product.base}/mcp/paperclip`, everything = 'paperclip:read paperclip:write offline_access';

// ---- the assistant, with the key it got. `call` uses one of Paperclip's tools.
class Helper {
  constructor(it: Elsewhere, client: string, key: { access_token: string; refresh_token: string; scope: string }) { this.it = it; this.client = client; this.key = key; }
  it: Elsewhere; client: string; key: { access_token: string; refresh_token: string; scope: string };
  call = (name: string, args: object = {}) => this.it.send('POST', '/mcp/paperclip', { jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name, arguments: args } }, this.key.access_token);
  renew = () => this.it.send('POST', '/mcp/oauth/token', { grant_type: 'refresh_token', client_id: this.client, refresh_token: this.key.refresh_token, resource: address });
}
const FROM_IT = 'Fold the leaflets', mayWrite = 'paperclip:write';
// It works with exactly what it was given: it reads this company, and writes a task there only with the right to write.
const worksWith = async (x: X, helper: Helper, may: 'read' | 'write') => {
  const written = async () => (await x.stored(`/api/companies/${x.company.id}/issues`)).filter((t: any) => t.title === FROM_IT).length;
  const who = await helper.call('paperclip_connection');
  expect(who.status).toBe(200); expect(who.body.result.isError ?? false).toBe(false); expect(JSON.stringify(who.body.result)).toContain(x.company.id);
  const wrote = (await helper.call('paperclip_create_task', { companyId: x.company.id, requestId: randomUUID(), title: FROM_IT, description: 'In three.' })).body.result;
  expect([wrote.isError ?? false, await written()]).toEqual(may === 'write' ? [false, 1] : [true, 0]);
  if (may === 'read') expect(JSON.stringify(wrote)).toContain('paperclip:write permission is required');
  // and it was told so: an assistant goes by the scope in the answer
  expect(helper.key.scope.split(' ').includes(mayWrite)).toBe(may === 'write');
};
// It asks for access; `uses` is what it does with the answer.
async function asks(redirect = `${ASSISTANT}/callback`) {
  const it = new Elsewhere(), secret = randomBytes(32).toString('base64url'), client_id = (await it.send('POST', '/mcp/oauth/register', { client_name: NAME.assistant, redirect_uris: [redirect] })).body.client_id;
  const asked = await it.send('GET', `/mcp/oauth/authorize?${new URLSearchParams({ client_id, redirect_uri: redirect, response_type: 'code', resource: address, code_challenge: createHash('sha256').update(secret).digest('base64url'), code_challenge_method: 'S256', state: 'leaflets', scope: everything })}`);
  expect(asked.status).toBe(303);
  const uses = async (back: string): Promise<Helper> => {
    const answer = new URL(back).searchParams;
    expect(answer.get('state')).toBe('leaflets');
    return new Helper(it, client_id, (await it.send('POST', '/mcp/oauth/token', { grant_type: 'authorization_code', client_id, redirect_uri: redirect, resource: address, code: answer.get('code'), code_verifier: secret })).body);
  };
  const page = new URL(asked.location).pathname;
  return { page, consent: `/api/mcp/requests/${page.split('/').at(-1)}/consent`, uses };
}
async function asksWithCode() {
  const it = new Elsewhere(), client_id = (await it.send('POST', '/mcp/oauth/register', { client_name: NAME.assistant, application_type: 'native', redirect_uris: [], grant_types: [DEVICE, 'refresh_token'] })).body.client_id;
  const asked = (await it.send('POST', '/mcp/oauth/device_authorization', { client_id, resource: address, scope: everything })).body;
  const answer = async () => (await it.send('POST', '/mcp/oauth/token', { grant_type: DEVICE, client_id, device_code: asked.device_code, resource: address })).body;
  return { code: asked.user_code as string, answer, uses: async () => new Helper(it, client_id, await answer()) };
}
// What the assistant shows when the person comes back to it.
const assistantsPage = (x: X) => x.browser.route(`${ASSISTANT}/**`, (r) => r.fulfill({ status: 200, contentType: 'text/html', body: `<title>${NAME.assistant}</title><h1>Back at ${NAME.assistant}</h1>` }));
const back = async (x: X) => { await x.browser.waitForURL(new RegExp(`^${ASSISTANT}/callback`)); await expect(x.screen.getByText(`Back at ${NAME.assistant}`)).toBeVisible(); return x.browser.url(); };
const connections = async (x: X) => (await x.mine('/api/mcp/connections')).filter((c: any) => c.companyId === x.company.id && !c.revokedAt);
const heading = (x: X) => expect(x.screen.getByRole('heading', { name: NAME.heading })).toBeVisible();
const company = (x: X) => x.screen.getByRole('radio', { name: x.company.name, exact: true });
const writes = (x: X) => x.screen.getByRole('checkbox', { name: NAME.write });

// ---- the assistant leads the person to Paperclip
const connect: Steps = async (x) => {
  const assistant = await asks(); let url = '';
  await assistantsPage(x); await x.out(assistant.page);
  await x.step('who asks', async () => { await heading(x); await expect(x.screen.getByText(ASSISTANT)).toBeVisible(); });
  await x.step('company chosen', async () => { await company(x).check(); await expect(company(x)).toBeChecked(); await expect(writes(x)).toBeChecked(); });
  await x.step('back at the assistant', async () => { await button(x.screen, NAME.connect).click(); url = await back(x); });
  await worksWith(x, await assistant.uses(url), 'write');
  expect((await connections(x)).map((c: any) => c.scopes.includes(mayWrite))).toEqual([true]);
};
const connectToRead: Steps = async (x) => {
  const assistant = await asks(); let url = '';
  await assistantsPage(x); await x.out(assistant.page);
  await x.step('only reading', async () => { await heading(x); await company(x).check(); await writes(x).uncheck(); await expect(writes(x)).not.toBeChecked(); });
  await x.step('back at the assistant', async () => { await button(x.screen, NAME.connect).click(); url = await back(x); });
  await worksWith(x, await assistant.uses(url), 'read');
  expect((await connections(x)).map((c: any) => c.scopes.includes(mayWrite))).toEqual([false]);
  await x.browser.goto(`${product.base}/assistant-connections`);
  await x.step('listed as read only', async () => { await expect(x.screen.getByText(`Organization: ${x.company.name}`)).toBeVisible(); await expect(x.screen.getByText(NAME.readOnly, { exact: true }).first()).toBeVisible(); });
};
const viewerReads: Steps = async (x) => {
  const assistant = await asks(); let url = '';
  // past the page, the server refuses it, too
  expect(await x.tries('POST', assistant.consent, { decision: 'approve', companyId: x.company.id, allowWrites: true })).toBe(403); expect(await connections(x)).toEqual([]);
  await assistantsPage(x); await x.out(assistant.page);
  await x.step('may not write, and says why', async () => { await heading(x); await company(x).check(); await expect(writes(x)).toBeDisabled(); await expect(writes(x)).not.toBeChecked(); await expect(x.screen.getByText(NAME.readOnlyRole)).toBeVisible(); });
  await x.step('back at the assistant', async () => { await button(x.screen, NAME.connect).click(); url = await back(x); });
  await worksWith(x, await assistant.uses(url), 'read');
  expect((await connections(x)).map((c: any) => c.scopes.includes(mayWrite))).toEqual([false]);
};
const cancel: Steps = async (x) => {
  const assistant = await asks(); let url = '';
  await assistantsPage(x); await x.out(assistant.page);
  await x.step('who asks', () => heading(x));
  await x.step('back without access', async () => { await button(x.screen, NAME.cancel).click(); url = await back(x); });
  expect(new URL(url).searchParams.get('error')).toBe('access_denied'); expect(new URL(url).searchParams.has('code')).toBe(false);
  expect(await connections(x)).toEqual([]);
};
const signedOutFirst: Steps = async (x) => {
  const assistant = await asks();
  await signedOut(x, assistant.page);
  await x.step('has to sign in', async () => { await heading(x); await expect(x.screen.getByRole('link', { name: NAME.signIn })).toBeVisible(); });
  await x.step('the same request', async () => { await x.screen.getByRole('link', { name: NAME.signIn }).click(); await signIn(x); await x.browser.waitForURL(new RegExp(`${assistant.page}$`)); await heading(x); await expect(company(x)).toBeVisible(); });
};
const old: Steps = async (x) => {
  await x.out(x.extra.page);
  await x.step('no longer open', async () => { await expect(x.screen.getByText(NAME.startNew)).toBeVisible(); await expect(x.screen.getByRole('button', { name: NAME.connect })).toHaveCount(0); });
};
const decided = async ({ me }: Make) => { const { page, consent } = await asks(); await me.post(consent, { decision: 'deny', allowWrites: false }); return { page }; };

// ---- the assistant shows a code
const typed = async (x: X, code: string) => { await x.screen.getByLabel(NAME.code).fill(code); await button(x.screen, NAME.next).click(); };
const device: Steps = async (x) => {
  const assistant = await asksWithCode(), viewer = x.role === 'viewer';
  await x.out('/mcp-device');
  await x.step('asks for the code', () => expect(x.screen.getByLabel(NAME.code)).toBeVisible());
  await x.step('the same code', async () => { await typed(x, assistant.code); await heading(x); await expect(x.screen.getByText(assistant.code, { exact: true })).toBeVisible(); await company(x).check(); if (viewer) { await expect(writes(x)).toBeDisabled(); await expect(x.screen.getByText(NAME.readOnlyRole)).toBeVisible(); } });
  if (viewer) { expect(await x.tries('POST', '/api/mcp/device/consent', { userCode: assistant.code, decision: 'approve', companyId: x.company.id, allowWrites: true })).toBe(403); expect(await connections(x)).toEqual([]); }
  await x.step('approved', async () => { await button(x.screen, NAME.connect).click(); await expect(x.screen.getByRole('heading', { name: NAME.approved })).toBeVisible(); });
  await worksWith(x, await assistant.uses(), viewer ? 'read' : 'write');
  expect((await connections(x)).map((c: any) => c.scopes.includes(mayWrite))).toEqual([!viewer]);
};
const deviceDeclined: Steps = async (x) => {
  const assistant = await asksWithCode();
  await x.out('/mcp-device');
  await x.step('the same code', async () => { await typed(x, assistant.code); await heading(x); });
  await x.step('declined', async () => { await button(x.screen, NAME.cancel).click(); await expect(x.screen.getByRole('heading', { name: NAME.declined })).toBeVisible(); });
  expect((await assistant.answer()).error).toBe('access_denied'); expect(await connections(x)).toEqual([]);
};
const wrongCode: Steps = async (x) => {
  const assistant = await asksWithCode();
  await x.out('/mcp-device');
  await x.step('not a code', async () => { await typed(x, 'BBBB-2222'); await expect(x.screen.getByText(NAME.startNew)).toBeVisible(); await expect(x.screen.getByRole('button', { name: NAME.connect })).toHaveCount(0); });
  await x.step('asks again', async () => { await button(x.screen, NAME.otherCode).click(); await expect(x.screen.getByLabel(NAME.code)).toBeVisible(); });
  await x.step('the right one', async () => { await typed(x, assistant.code); await heading(x); await expect(company(x)).toBeVisible(); });
};

// ---- what is connected
const connected = async (me: Api, companyId: string, allowWrites: boolean) => {
  const assistant = await asks(), { redirectUrl } = await me.post(assistant.consent, { decision: 'approve', companyId, allowWrites }), { client, key } = await assistant.uses(redirectUrl);
  return { client, key };
};
// The assistant works until the person takes its access back, and then neither its key works nor can it get a new one. It renews its key
// first: the one from the preparation may have run out by now.
const untilTakenBack = async (x: X, takeBack: () => Promise<void>) => {
  const it = new Elsewhere(), renewed = await new Helper(it, x.extra.client, x.extra.key).renew(), helper = new Helper(it, x.extra.client, renewed.body);
  expect(renewed.status).toBe(200); expect((await helper.call('paperclip_connection')).status).toBe(200);
  await takeBack();
  expect((await helper.call('paperclip_connection')).status).toBe(401); expect((await helper.renew()).status).toBe(400);
};
const revoke: Steps = (x) => untilTakenBack(x, async () => {
  await x.out('/assistant-connections');
  await x.step('one', async () => { await expect(x.screen.getByText(`Organization: ${x.company.name}`)).toBeVisible(); expect(await connections(x)).toHaveLength(1); });
  await x.step('none', async () => { await button(x.screen, NAME.revokeConnection).click(); await expect(x.screen.getByText(NAME.none)).toBeVisible(); await expect.poll(() => connections(x)).toEqual([]); });
});
const revokeInApps: Steps = (x) => untilTakenBack(x, async () => {
  await x.go('/apps/assistant-connection');
  await x.step('one', () => expect(x.main.getByRole('button', { name: NAME.revoke })).toBeVisible());
  await x.step('none', async () => { await x.main.getByRole('button', { name: NAME.revoke }).click(); await x.see(NAME.noneHere(x.company.name)); await expect.poll(() => connections(x)).toEqual([]); });
});
const invite: Steps = async (x) => {
  await x.go('/apps/assistant-connection');
  await x.step('its page', () => x.see(x.company.name));
  await x.step('copied', async () => { await button(x.main, NAME.invite).click(); await expect(x.screen.getByText(NAME.copiedInvitation)).toBeVisible(); });
  const words = await pasted(x);
  expect(words).toContain(x.company.name); expect(words).toContain(`${product.base}/mcp/setup?company=${x.company.id}`);
};
const byHand: Steps = async (x) => {
  await x.go('/apps/assistant-connection');
  await x.step('unfolded', async () => { await x.main.getByText(NAME.manual).click(); await expect(x.main.getByRole('tab', { name: 'Codex' })).toBeVisible(); });
  await x.step("another assistant's steps", async () => { await x.main.getByRole('tab', { name: 'Claude Code' }).click(); await expect(x.main.getByRole('region', { name: 'Set up Claude Code' })).toContainText(`claude mcp add`); });
  await x.step('address copied', async () => { await button(x.main, NAME.copyAddress).click(); await expect(x.main.getByText(NAME.copied, { exact: true, ...visible })).toBeVisible(); });
  expect(await pasted(x)).toBe(address);
};

const computer = ['computer'], one = ({ world, me }: Make) => connected(me, world.company.id, world.role !== 'viewer');
export default [
  { name: 'assistant: connect it', covers: COVERS, sizes: computer, roles: { owner: connect, operator: connect, viewer: viewerReads } },
  { name: 'assistant: connect it only to read', covers: COVERS, sizes: computer, roles: { owner: connectToRead, operator: connectToRead } },
  { name: 'assistant: cancel', covers: COVERS, sizes: computer, roles: { owner: cancel, viewer: cancel } },
  { name: 'assistant: sign in first', covers: [...COVERS, 'pages/Auth.tsx'], sizes: computer, roles: { operator: signedOutFirst } },
  { name: 'assistant: an old request', covers: COVERS, sizes: computer, roles: { owner: old }, prepare: decided },
  { name: 'assistant: connect it with a code', covers: COVERS, roles: { owner: device, operator: device, viewer: device } },
  { name: 'assistant: decline its code', covers: COVERS, roles: { owner: deviceDeclined, viewer: deviceDeclined } },
  { name: 'assistant: a wrong code', covers: COVERS, roles: { operator: wrongCode } },
  // the page shows the connections of all companies: this person has only one
  { name: 'assistant: take its access back', covers: COVERS, roles: { owner: revoke, viewer: revoke }, prepare: one },
  { name: "assistant: take its access back on the company's page", covers: ['pages/apps/AssistantConnection.tsx'], sizes: computer, roles: { owner: revokeInApps, operator: revokeInApps, viewer: revokeInApps }, prepare: one },
  { name: 'assistant: copy the invitation', covers: ['pages/apps/AssistantConnection.tsx', 'components/AgentSetupPrompt.tsx'], sizes: computer, roles: { owner: invite, viewer: invite } },
  { name: 'assistant: set it up by hand', covers: ['pages/apps/AssistantConnection.tsx'], sizes: computer, roles: { operator: byHand } },
] satisfies PaperclipFlow[];
