// Everything the flows need to know about Paperclip: start the server, sign in, make a company, read what is stored.
import { launch } from './kit/end.ts';
import { execFileSync } from 'node:child_process';
import { createHmac, randomBytes } from 'node:crypto';
import fs from 'node:fs';
import { createServer, request, type IncomingMessage, type ServerResponse } from 'node:http';
import path from 'node:path';
import { expect } from 'e2e';
import type { Flow, Locator, Made, Product, Stage, Unit } from './kit/types.ts';

const root = path.resolve(import.meta.dirname, '../..'), port = Number(process.env.FLOWS_PORT ?? 3199), base = `http://127.0.0.1:${port}`, instance = 'playwright-e2e';

// ---- what is made for each flow: a company of its own, with an agent, a project and two tasks
export interface Task { id: string; identifier: string; title: string }
export interface Person { id: string; name: string; email: string }
export interface World {
  role: string; size: string;
  company: { id: string; name: string; issuePrefix: string };
  agent: { id: string; name: string }; project: { id: string; name: string };
  task: Task; other: Task;
  me: Person;
  extra: any;
}
// What a flow's `prepare` gets: the routes as the server's administrator, as whoever filled the company, and as the person of the flow;
// and the folder of the server's state, for files that every machine has to have.
export interface Make { world: World; admin: Api; maker: Api; me: Api; state: string }
export interface X extends World, Stage {
  prefix: string; main: Locator;
  // to a page outside the company; `go` leads to one inside
  out(path: string, as?: 'nobody'): Promise<void>;
  // the text stands in the main part of the page
  see(text: string | RegExp): Promise<void>;
  // the server's administrator, for what somebody else does meanwhile
  admin: Api;
  // what the server has stored, read as its administrator, whoever sits in front of the screen
  stored(path: string): Promise<any>;
  // what the server gives this person
  mine(path: string): Promise<any>;
  // this person asks the server directly, past the page: the status it answers with
  tries(method: string, path: string, data?: unknown): Promise<number>;
}
export type Steps = (x: X) => Promise<void>;
export type PaperclipFlow = Flow<X>;
export const visible = { visible: true };
// On a phone the bar at the bottom gives way when the page moves down: after a click further down it's chance whether it's there.
export const BAR = 'nav[aria-label="Mobile navigation"]';
// A task in the menu shows how far its agent has come, and whether there is news: both change by themselves.
export const RECENT = 'nav a[href*="/issues/"]';
export const button = (on: { getByRole: Locator['getByRole'] }, name: string | RegExp) => on.getByRole('button', { name, exact: typeof name === 'string', ...visible });
export const dialog = (x: X) => x.screen.getByRole('dialog', visible).first();
// Where a role may not do something, the person reads why.
export const readsWhy = (x: X) => expect(x.screen.getByText(x.role === 'viewer' ? /Viewer access is read-only/ : /Only its owner or an instance admin can/, visible).first()).toBeVisible();

// What was copied, pasted into another field. The search page writes the words into the address a moment later; the flow leaves after that.
export const pasted = async (x: X) => { await x.go('/search'); const field = x.main.getByRole('textbox', visible).first(); await field.fill(''); await field.press('Control+v'); await expect(field).not.toHaveValue(''); const words = await field.inputValue(); await x.browser.waitForURL(/[?&]q=/); return words; };

// Somebody whose sign-in is gone opens a page, signs in again there, and nothing else.
export const signedOut = (x: X, to: string) => x.out(to, 'nobody');
export const signIn = async (x: X) => {
  await expect(x.screen.getByLabel('Email')).toBeVisible();
  await x.screen.getByLabel('Email').fill(x.me.email); await x.screen.getByLabel('Password').fill(PASSWORD);
  await x.screen.getByRole('button', { name: /^Sign in$/i }).last().click();
};

// A page opens for every role and shows what it is for.
export const opens = (name: string, to: string, shows: RegExp | ((x: X) => string), covers: string[]): PaperclipFlow => {
  const look: Steps = async (x) => {
    await x.go(to);
    await x.step('opens', () => expect(x.main).toContainText(typeof shows === 'function' ? shows(x) : shows));
    await x.step('not broken', () => expect(x.main).not.toContainText(/something went wrong|page not found/i));
  };
  return { name, covers, roles: { owner: look, operator: look, viewer: look } };
};

// ---- the product's own routes, as one signed-in person
export class Api {
  jar = new Map<string, string>();
  constructor(cookies: { name: string; value: string }[] = []) { for (const c of cookies) this.jar.set(c.name, c.value); }
  get cookies() { return [...this.jar].map(([name, value]) => ({ name, value })); }
  async send(method: string, to: string, data?: unknown): Promise<Response> {
    const file = data instanceof FormData, json = data !== undefined && !file;
    const r = await fetch(base + to, { method, headers: { origin: base, cookie: this.cookies.map((c) => `${c.name}=${c.value}`).join('; '), ...(json ? { 'content-type': 'application/json' } : {}) }, body: file ? data : json ? JSON.stringify(data) : undefined });
    for (const line of r.headers.getSetCookie()) { const [, name, value] = /^([^=]+)=([^;]*)/.exec(line)!; this.jar.set(name, value); }
    return r;
  }
  async json(method: string, to: string, data?: unknown): Promise<any> {
    const r = await this.send(method, to, data);
    if (!r.ok) throw new Error(`${r.status} ${method} ${to} ${(await r.text()).slice(0, 300)}`);
    return r.status === 204 ? null : r.json();
  }
  get = (to: string) => this.json('GET', to);
  post = (to: string, data: unknown = {}) => this.json('POST', to, data);
  patch = (to: string, data: unknown) => this.json('PATCH', to, data);
  put = (to: string, data: unknown) => this.json('PUT', to, data);
}

// A program on another computer: an assistant or a terminal that asks for access. It calls from an address of its own on the
// loopback, because the server counts such requests by address, and in life they never come from one computer.
export const ASSISTANT = 'https://assistant.example.test';
// the name under which Slack knows this server
export const DOOR = 'press.example.test';
export class Elsewhere {
  address = `127.${[...randomBytes(3)].map((b) => 1 + (b % 253)).join('.')}`;
  send(method: string, to: string, data?: unknown, token?: string): Promise<{ status: number; location: string; body: any }> {
    return new Promise((done, failed) => {
      const r = request(base + to, { method, localAddress: this.address, headers: { accept: 'application/json, text/event-stream', ...(data === undefined ? {} : { 'content-type': 'application/json' }), ...(token ? { authorization: `Bearer ${token}` } : {}) } }, (answer) => {
        let text = ''; answer.setEncoding('utf8').on('data', (t) => { text += t; }).on('end', () => { let body: any; try { body = JSON.parse(/^data: (.*)$/m.exec(text)?.[1] ?? text); } catch { body = null; } done({ status: answer.statusCode!, location: answer.headers.location ?? '', body }); });
      });
      r.on('error', failed).end(data === undefined ? undefined : JSON.stringify(data));
    });
  }
}

// ---- a made-up Slack. The server's calls to slack.com end here (outside.mjs); `said` is what the server has told people there.
const cleared = new Set<string>(), said: { team: string; method: string; [field: string]: string }[] = [], SCOPES = 'app_mentions:read,assistant:write,channels:history,channels:join,channels:read,chat:write,commands,files:read,files:write,groups:history,groups:read,im:history,im:read,im:write,mpim:history,mpim:read,mpim:write,reactions:read,reactions:write,users:read,users:read.email';
function slack(asked: IncomingMessage, text: string, answer: ServerResponse) {
  const url = new URL(asked.url!, 'http://slack'), method = url.pathname.split('/').at(-1)!, key = (asked.headers.authorization ?? '').replace('Bearer ', ''), form = /json/.test(asked.headers['content-type'] ?? '') ? JSON.parse(text || '{}') : Object.fromEntries(new URLSearchParams(text));
  const f: Record<string, string> = { ...Object.fromEntries(url.searchParams), ...form }, team = `T${(key || f.token || '').replace(/^xoxb-press-/, '')}`, known = (key || f.token || '').startsWith('xoxb-press-');
  const paula = (id: string) => ({ id, name: 'paula', real_name: 'Paula Printer', profile: { real_name: 'Paula Printer', display_name: 'Paula' } });
  const answers: Record<string, () => object> = {
    'auth.test': () => ({ team_id: team, team: 'The print shop', user_id: 'U0PRESS001', user: 'alpha', bot_id: 'B0PRESS001', app_id: 'A0PRESS001' }),
    'conversations.open': () => ({ channel: { id: 'D0PRESS001' } }),
    'conversations.list': () => ({ channels: [{ id: 'C0PRESS001', name: 'leaflets', is_channel: true, is_member: true, is_private: false }], response_metadata: { next_cursor: '' } }),
    'conversations.info': () => ({ channel: { id: f.channel, name: 'leaflets', is_channel: true, is_member: true } }),
    'users.info': () => ({ user: paula(f.user) }), 'users.list': () => ({ members: [paula('U0PAULA001')], response_metadata: { next_cursor: '' } }),
  };
  // what one team was told, for the flows
  if (method === 'said') return answer.end(JSON.stringify(said.filter((s) => s.team === f.team)));
  // a jammed channel refuses every message, until somebody clears it
  if (method === 'clear') { cleared.add(f.team); return answer.end('{}'); }
  const jammed = known && /^chat\.(postMessage|update)$/.test(method) && f.channel?.startsWith('D0JAM') && !cleared.has(team);
  if (known && method.startsWith('chat.')) said.push({ ...f, team, method });
  if (jammed) return answer.writeHead(200, { 'content-type': 'application/json' }).end('{"ok":false,"error":"restricted_action"}');
  answer.writeHead(200, { 'content-type': 'application/json', 'x-oauth-scopes': SCOPES }).end(JSON.stringify(known ? { ok: true, ts: `${1_700_000_000 + said.length}.000100`, message_ts: '1700000000.000100', channel: f.channel, ...answers[method]?.() } : { ok: false, error: 'invalid_auth' }));
}

export const SLACK = { secret: '0123456789abcdef0123456789abcdef', key: (w: World) => `xoxb-press-${w.company.issuePrefix}`, user: 'U0PAULA001' };
type SlackBlock = { type: string; text?: string | { text: string }; fields?: SlackBlock[]; elements?: SlackBlock[]; accessory?: SlackBlock };
type SlackMessage = { method: string; channel?: string; user?: string; text?: string; markdown_text?: string; blocks?: SlackBlock[] | string };
const hers = (s: SlackMessage) => s.method === 'chat.postEphemeral' && s.user === SLACK.user;

// Read text, not block IDs, button values or other data sent along with it.
function blockWords(block: SlackBlock): string {
  const text = typeof block.text === 'string' ? block.text : block.text?.text;
  const children = [...(block.fields ?? []), ...(block.elements ?? [])];
  if (block.accessory) children.push(block.accessory);
  return [text, ...children.map(blockWords)].filter(Boolean).join(block.type === 'rich_text_section' ? '' : '\n');
}
function messageWords(s: SlackMessage): string {
  // Slack's form requests encode blocks as JSON. When there are blocks, text is only a notification fallback.
  const blocks: SlackBlock[] | undefined = typeof s.blocks === 'string' ? JSON.parse(s.blocks) : s.blocks;
  return blocks?.length ? blocks.map(blockWords).filter(Boolean).join('\n') : s.markdown_text ?? s.text ?? '';
}

// Paula in that Slack: what she types reaches the server as Slack would send it, signed and by the name of the server that Slack knows.
export class Paula {
  hook: string; command: string; team: string;
  constructor(hook: string, command: string, team: string) { this.hook = hook; this.command = command; this.team = team; }
  private async sends(type: string, text: string) {
    const t = String(Math.floor(Date.now() / 1000)), signature = `v0=${createHmac('sha256', SLACK.secret).update(`v0:${t}:${text}`).digest('hex')}`;
    const { status, words } = await new Promise<{ status: number; words: string }>((done, failed) => request(base + new URL(this.hook).pathname, { method: 'POST', headers: { host: DOOR, 'content-type': type, 'x-slack-request-timestamp': t, 'x-slack-signature': signature } }, (a) => { let words = ''; a.setEncoding('utf8').on('data', (w) => { words += w; }).on('end', () => done({ status: a.statusCode!, words })); }).on('error', failed).end(text));
    if (status !== 200) throw new Error(`the server answered Slack with ${status}`);
    return words;
  }
  // Slack itself asks whether the address is right, and takes it only from a server that says the word back
  knocks = async () => { const words = await this.sends('application/json', JSON.stringify({ type: 'url_verification', token: 'x', challenge: 'press' })); if (words !== 'press' && !/^\{\s*"challenge"\s*:\s*"press"\s*\}$/.test(words)) throw new Error(`Slack would refuse this address: the server did not say "press" back, but ${words.slice(0, 200)}`); };
  connects = () => this.sends('application/x-www-form-urlencoded', new URLSearchParams({ command: this.command, text: 'connect', team_id: this.team, team_domain: 'press', channel_id: 'D0PRESS001', channel_name: 'directmessage', user_id: SLACK.user, user_name: 'paula', trigger_id: `1.${randomBytes(4).readUInt32BE()}`, api_app_id: 'A0PRESS001' }).toString());
  writes = (text: string, channel = 'D0PRESS001') => {
    const now = Date.now();
    return this.sends('application/json', JSON.stringify({ type: 'event_callback', token: 'x', team_id: this.team, api_app_id: 'A0PRESS001', event_id: `Ev${randomBytes(5).toString('hex')}`, event_time: Math.floor(now / 1000), authorizations: [{ team_id: this.team, user_id: 'U0PRESS001', is_bot: true }], event: { type: 'message', channel, channel_type: 'im', user: SLACK.user, text, ts: `${Math.floor(now / 1000)}.${String(now % 1000).padStart(3, '0')}100`, team: this.team } }));
  };
  clearsTheJam = () => fetch(`${PRESS}/slack/clear?team=${this.team}`);
  private told = async (): Promise<SlackMessage[]> => (await fetch(`${PRESS}/slack/said?team=${this.team}`)).json();
  // the words she sees in the channel where she writes, and nothing else of what the server sends along
  reads = async (): Promise<string[]> => (await this.told())
    .filter((s) => s.channel === 'D0PRESS001' && (s.method === 'chat.postMessage' || s.method === 'chat.update' || hers(s)))
    .map(messageWords);
  // the private link that the server sends her after `connects`. Whoever opens it can take her account, so nobody else may see it.
  link = async () => {
    const found = (s: object) => /chat-identity\/confirm\?token=[\w%-]+/.exec(JSON.stringify(s))?.[0];
    for (const t0 = Date.now(); ; await pause(100)) {
      const all = await this.told(), open = all.find((s) => found(s) && !hers(s));
      if (open) throw new Error(`the private link went out for others to read, too: ${open.method} to ${open.channel}`);
      const url = all.filter(hers).map(found).filter(Boolean).at(-1);
      if (url) return `/${url}`;
      if (Date.now() - t0 > 30_000) throw new Error('Slack got no private link');
    }
  };
}
const teamOf = (w: World) => `T${w.company.issuePrefix}`;
export const paula = (w: World, endpoint: any) => new Paula(endpoint.setup.webhookUrl, endpoint.setup.command, teamOf(w));
// A new agent is tried out by the server first; until then it can't be connected to anything.
export const ready = async (by: Api, agent: { id: string }) => { for (const t0 = Date.now(); (await by.get(`/api/agents/${agent.id}`)).lifecycleState !== 'ready'; await pause(100)) if (Date.now() - t0 > 60_000) throw new Error('the agent does not come up'); };
// A company whose agent answers in Slack. `linked` is the person to whom Paula's account belongs.
export async function connectSlack({ maker, world }: Make, linked?: Api): Promise<any> {
  await ready(maker, world.agent);
  const made = await maker.post(`/api/companies/${world.company.id}/chat-endpoints`, { provider: 'slack', assignedAgentId: world.agent.id, slackSetupMethod: 'existing', slackApp: { appName: 'alpha-paperclip', botName: 'alpha', command: '/alpha' } }), at = `/api/chat-endpoints/${made.id}`;
  const set = await maker.post(`${at}/setup`, { action: 'configure', credentials: { botToken: SLACK.key(world), signingSecret: SLACK.secret } }), her = paula(world, set);
  await her.knocks(); await maker.post(`${at}/setup`, { action: 'verify' });
  // without an account the set-up can't be finished; people can connect theirs all the same
  if (linked) { await her.connects(); await linked.post('/api/chat-identity-links/confirm', { token: decodeURIComponent((await her.link()).split('token=')[1]) }); await maker.post(`${at}/finish`); }
  return maker.get(at);
}

// ---- an app outside Paperclip: a printer's, with four actions. It runs as long as the server does, and each company has an address of its
// own there, so that it knows what whose agents asked it to do.
export const PRESS = `http://127.0.0.1:${port + 1}`;
export const ACTIONS = { list: 'List leaflets', read: 'Read a leaflet', print: 'Print a leaflet', remove: 'Delete a leaflet' };
const did = new Map<string, string[]>();
export const didFor = async (w: World): Promise<string[]> => (await fetch(`${PRESS}/did/${w.company.id}`)).json();
async function press() {
  const tools = [['list_leaflets', ACTIONS.list, 'Shows all leaflets.'], ['read_leaflet', ACTIONS.read, 'Shows one leaflet.'], ['print_leaflet', ACTIONS.print, 'Prints one leaflet.'], ['delete_leaflet', ACTIONS.remove, 'Deletes one leaflet for good.']]
    .map(([name, title, description]) => ({ name, title, description, inputSchema: { type: 'object', properties: {}, additionalProperties: false }, annotations: { readOnlyHint: /^(list|read)/.test(name), destructiveHint: /^delete/.test(name) } }));
  const does: Record<string, (params: any) => object> = {
    initialize: (p) => ({ protocolVersion: p?.protocolVersion ?? '2025-06-18', capabilities: { tools: {} }, serverInfo: { name: 'leaflets', version: '1' } }),
    'tools/list': () => ({ tools }), 'tools/call': () => ({ content: [{ type: 'text', text: 'Printed.' }] }),
  };
  const server = createServer(async (asked, answer) => {
    let text = ''; for await (const part of asked) text += part;
    if (asked.url!.startsWith('/slack/')) return slack(asked, text, answer);
    const [, what, whose] = asked.url!.split('/');
    if (what === 'did') return answer.end(JSON.stringify(did.get(whose) ?? []));
    let call: any = {}; try { call = JSON.parse(text); } catch { /* asked for nothing */ }
    if (call.method === 'tools/call') did.set(what, [...(did.get(what) ?? []), call.params.name]);
    answer.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify({ jsonrpc: '2.0', id: call.id ?? null, result: does[call.method]?.(call.params) ?? {} }));
  });
  await new Promise<void>((up, failed) => { server.on('error', failed).listen(port + 1, '127.0.0.1', up); });
  return () => { server.closeAllConnections(); server.close(); };
}
// Connects a company to it. `askFirst` are the actions that wait for a person's yes, `agents` who may use it (everybody when left out),
// `gives` the actions that come with the app itself (all when left out); a profile can add others.
export async function connectApp(by: Api, companyId: string, how: { askFirst?: string[]; agents?: string[]; gives?: string[] } = {}): Promise<{ id: string; applicationId: string }> {
  const made = await by.post(`/api/companies/${companyId}/tools/apps/connect`, { link: `${PRESS}/${companyId}`, name: 'Leaflet press' }), actions: any[] = [...made.actions.readOnly, ...made.actions.canMakeChanges];
  await by.post(`/api/companies/${companyId}/tools/apps/${made.connectionId}/finish`, { enabledCatalogEntryIds: actions.filter((a) => how.gives?.includes(a.title) ?? true).map((a) => a.catalogEntryId), askFirstCatalogEntryIds: actions.filter((a) => how.askFirst?.includes(a.title)).map((a) => a.catalogEntryId), access: how.agents ? { agentIds: how.agents } : 'all_agents' });
  return { id: made.connectionId, applicationId: made.application.id };
}

// ---- two made-up plug-ins for the whole server: one with a page and settings, one with nothing to set
export const PLUGINS = { leaflets: 'fast-flows.leaflets', plain: 'fast-flows.plain' };
const install = async (admin: Api) => { for (const name of Object.keys(PLUGINS)) await admin.post('/api/plugins/install', { packageName: path.join(import.meta.dirname, 'plugins', name), isLocalPath: true }); };
export const pluginId = async (admin: Api, key: string): Promise<string> => (await admin.get('/api/plugins')).find((p: any) => p.pluginKey === key).id;

// ---- the server
const loader = path.join(root, 'cli/node_modules/tsx/dist/loader.mjs');
const home = (state: string) => path.join(state, 'home');
const config = (state: string) => path.join(home(state), 'instances', instance, 'config.json');

// Server mode "authenticated": the flows sign in, as people do. Each machine draws its own keys: those of the first server are gone
// when it has ended, so the state that goes from machine to machine holds none.
function keys(state: string): Record<string, string> {
  const file = path.join(state, 'keys');
  if (!fs.existsSync(file)) fs.writeFileSync(file, ['BETTER_AUTH_SECRET', 'PAPERCLIP_AGENT_JWT_SECRET', 'PAPERCLIP_DECISION_SIGNING_SECRET', 'PAPERCLIP_TOOL_ACTION_SIGNING_SECRET'].map((k) => `${k}=${randomBytes(32).toString('hex')}\n`).join(''), { mode: 0o600 });
  return Object.fromEntries(fs.readFileSync(file, 'utf8').trim().split('\n').map((l) => l.split('=')));
}

// Health already answers during startup recovery, before the launcher can shut the server down.
const readiness = () => fetch(`${base}/api/ready`, { method: 'HEAD' }).catch(() => null);
async function start(state: string, how: { fresh?: boolean; log: string }) {
  if (await readiness()) throw new Error(`a server is running at ${base} already; the flows would talk to that one`);
  fs.mkdirSync(path.join(state, 'tmp'), { recursive: true });
  const closeApp = await press();
  const database = path.join(state, 'database');
  // The loader and not tsx's own command: that one passes a signal on a second time when the server is busy for 30 ms, and at the
  // second one the database ends at once, without what was written last.
  const child = launch([process.execPath, '--import', loader, 'tests/e2e/start-e2e-server.ts'], root, how.log, {
      ...process.env, ...keys(state), NODE_ENV: 'production', PORT: String(port),
      // what the first server translated and compiled is not done again by the others
      NODE_COMPILE_CACHE: path.join(state, 'compiled'), TMPDIR: path.join(state, 'tmp'),
      // in a checkout, the server runs three git commands every few seconds and waits for them; an image has none to run
      GIT_DIR: '/nonexistent',
      ...(how.fresh ? { PAPERCLIP_E2E_DATABASE_KEEP: database } : { PAPERCLIP_E2E_DATABASE_FROM: database }),
      // The server lets few people sign in at once from one address. Here they all come from the same one, which never happens in life.
      PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: 'false',
      // a test server reports nothing about itself to anybody
      PAPERCLIP_TELEMETRY_DISABLED: '1',
      PAPERCLIP_E2E_BUILD_UI: '0', PAPERCLIP_UI_DEV_MIDDLEWARE: 'false', HEARTBEAT_SCHEDULER_INTERVAL_MS: '10000', PAPERCLIP_OPEN_ON_LISTEN: 'false',
      // without a public address, no assistant from outside can be connected
      PAPERCLIP_PUBLIC_URL: base,
      // Slack wants to be told an address on the internet; the made-up one (below) calls the server directly
      PAPERCLIP_CHAT_WEBHOOK_PUBLIC_URL: `https://${DOOR}`, PAPERCLIP_ALLOWED_HOSTNAMES: DOOR,
      PAPERCLIP_API_URL: base, PAPERCLIP_HOME: home(state), PAPERCLIP_INSTANCE_ID: instance, PAPERCLIP_CONFIG: config(state),
      PAPERCLIP_BIND: 'loopback', PAPERCLIP_DEPLOYMENT_MODE: 'authenticated', PAPERCLIP_DEPLOYMENT_EXPOSURE: 'private',
      FLOWS_PRESS: String(port + 1),
      NODE_OPTIONS: ['fast-flows/outside', 'e2e/fixtures/agent-chat-github', 'e2e/fixtures/ai-connection-provider'].map((f) => `--import=${root}/tests/${f}.mjs`).join(' '),
  }, 60);
  let exited = false;
  child.done.then(() => { exited = true; });
  const stop = async () => {
    closeApp();
    const early = exited;
    child.stop();
    const code = await child.done;
    // 0 is said only by a server that has ended everything in order, its database too
    if (early || code !== 0) throw Error(`server exit ${code}${early ? ' before stop' : ''}; see ${how.log}`);
    // the server itself goes on when a step of its ending fails or takes too long, and only its log says so
    const failed = fs.readFileSync(how.log, 'utf8').split('\n').filter((l) => /"shutdown step (failed|timed out)/.test(l)).map((l) => /"step":"([^"]*)"/.exec(l)?.[1]);
    if (failed.length) throw Error(`the server did not end in order (${failed.join(', ')}); see ${how.log}`);
    if (how.fresh && !fs.existsSync(path.join(database, 'PG_VERSION'))) throw Error(`database was not kept; see ${how.log}`);
    if (how.fresh) for (const file of [path.join(state, 'keys'), path.join(path.dirname(config(state)), 'secrets', 'master.key'), config(state)]) fs.rmSync(file);
  };
  for (let k = 0; k < 6000 && !exited; k++) {
    if ((await readiness())?.ok) {
      if (!how.fresh) {
        try { await setUp(state); } catch (error) { await stop(); throw error; }
      }
      return { stop };
    }
    await pause(50);
  }
  await stop();
  throw Error(`the server did not start; see ${how.log}`);
}
const pause = (ms: number) => new Promise((go) => setTimeout(go, ms));

// ---- people and companies
export const PASSWORD = 'only-for-this-run-1';
const MEMBER: Record<string, string> = { administrator: 'owner', owner: 'owner', operator: 'operator', viewer: 'viewer' };
const sideBySide = async <T>(list: T[], n: number, does: (item: T) => Promise<unknown>) => { let i = 0; await Promise.all(Array.from({ length: n }, async () => { while (i < list.length) await does(list[i++]); })); };
const email = (person: string) => `${person}@example.test`;

async function signBackIn(person: string): Promise<Api> {
  const api = new Api();
  await api.post('/api/auth/sign-in/email', { email: email(person), password: PASSWORD });
  return api;
}

async function signUp(person: string): Promise<Api> {
  const api = new Api();
  await api.post('/api/auth/sign-up/email', { name: `${person[0].toUpperCase()}${person.slice(1)} Person`, email: email(person), password: PASSWORD });
  return api;
}

async function administrator(state: string): Promise<Api> {
  const api = await signUp('admin');
  const out = execFileSync(process.execPath, ['--import', loader, 'packages/db/scripts/create-auth-bootstrap-invite.ts', '--config', config(state), '--base-url', base], { cwd: root, encoding: 'utf8', env: { ...process.env, PAPERCLIP_HOME: home(state), FORCE_COLOR: '0' }, stdio: ['ignore', 'pipe', 'pipe'] });
  await api.post(`/api/invites/${new URL(out.trim().split(/\s+/).at(-1)!).pathname.split('/').at(-1)}/accept`, { requestType: 'human' });
  return api;
}

// An agent without this gets a colour by chance.
export const LOOKS = { schemaVersion: 1, characterVersion: 'cap-v1', paletteId: 'lime-lagoon' };
// The first agent belongs to whoever hires it, and nobody else may give it work: in an owner's company the owner makes it.
async function fill(by: Api, w: World) {
  const c = w.company, X = c.issuePrefix;
  // one after the other: the company's history shows them in the order they were made
  w.agent = await by.post(`/api/companies/${c.id}/agents`, { name: `Alpha ${X}`, appearance: LOOKS, adapterType: 'process', adapterConfig: { command: process.execPath, args: [path.join(root, 'tests/e2e/fixtures/agent-chat.mjs')], graceSec: 1 }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
  await ready(by, w.agent);
  w.project = await by.post(`/api/companies/${c.id}/projects`, { name: `Onboarding ${X}` });
  w.task = await by.post(`/api/companies/${c.id}/issues`, { title: `Review the welcome email ${X}`, projectId: w.project.id, status: 'todo' });
  w.other = await by.post(`/api/companies/${c.id}/issues`, { title: `Call the printer ${X}`, status: 'todo' });
}

const members = async (admin: Api, w: World): Promise<any[]> => (await admin.get(`/api/companies/${w.company.id}/members`)).members;
const memberOf = async (admin: Api, w: World, person: string) => (await members(admin, w)).find((m) => m.user?.email === email(person));

// Bootstrap only the local copy, once per share or serve. No account, invitation or session goes into the template.
async function setUp(state: string) {
  const admin = await administrator(state);
  try {
    await install(admin);
    await admin.patch('/api/instance/settings/experimental', { enableIsolatedWorkspaces: true, enableChatConnectors: true });
  } finally {
    await admin.post('/api/auth/sign-out');
  }
}

// What an invitation for each role gives: one real one for each, in a company of its own. Everybody else gets the same by the
// administrator's own route, because the server takes only a few invitations in a short time.
async function invitations(admin: Api, letters: string): Promise<Record<string, any[]>> {
  const rights: Record<string, any[]> = {}, w = { company: await admin.post('/api/companies', { name: 'QQQ invitations' }) } as World;
  for (const role of new Set(Object.values(MEMBER))) {
    const who = `${role}-invited-${letters.toLowerCase()}`, guest = await signUp(who), made = await admin.post(`/api/companies/${w.company.id}/invites`, { allowedJoinTypes: 'human', humanRole: role });
    await guest.post(`/api/invites/${made.token ?? new URL(made.inviteUrl ?? made.url, base).pathname.split('/').at(-1)}/accept`, { requestType: 'human' });
    rights[role] = ((await memberOf(admin, w, who)).grants ?? []).map((g: any) => ({ permissionKey: g.permissionKey, scope: g.scope ?? null }));
  }
  return rights;
}

async function make(state: string, jobs: Unit[], flows: Map<string, PaperclipFlow>): Promise<Made<World>> {
  const admin = await signBackIn('admin'), people: Record<string, Api> = {};
  const worlds: Record<string, World> = {};
  const rights = await invitations(admin, jobs[0].letters);
  // Companies one after another, so that every list of them has the same order in each run; what is in them side by side.
  const signing = sideBySide([...new Set(jobs.map((j) => j.person))], 4, async (p) => { people[p] = await signUp(p); });
  signing.catch(() => {});
  let turn: Promise<unknown> = Promise.resolve();
  await sideBySide(jobs, 6, async (j) => {
    const c = await (turn = turn.then(() => admin.post('/api/companies', { name: `${j.letters} ${j.role} ${j.size}` }))) as World['company'];
    const w = worlds[j.id] = { role: j.role, size: j.size, company: { id: c.id, name: c.name, issuePrefix: c.issuePrefix }, extra: {} } as World;
    if (MEMBER[j.role] !== 'owner') await fill(admin, w);
  });
  await signing;
  await sideBySide(Object.entries(people), 6, async ([person, api]) => {
    const mine = jobs.filter((j) => j.person === person).map((j) => worlds[j.id]), role = MEMBER[mine[0].role];
    const grants = rights[role], id = (await api.get('/api/auth/get-session')).user.id;
    await admin.put(`/api/admin/users/${id}/company-access`, { companyIds: mine.map((w) => w.company.id) });
    for (const w of mine) {
      const m = await memberOf(admin, w, person), same = (a: any[]) => JSON.stringify(a.map((g) => g.permissionKey).sort());
      w.me = { id, name: m.user.name, email: m.user.email };
      if (m.membershipRole !== role || same(m.grants ?? []) !== same(grants)) await admin.patch(`/api/companies/${w.company.id}/members/${m.id}/role-and-grants`, { membershipRole: role, status: 'active', grants });
      if (role === 'owner') await fill(api, w);
    }
    // the settings are for an administrator of the whole server
    if (mine[0].role === 'administrator') await admin.post(`/api/admin/users/${id}/promote-instance-admin`);
  });
  await sideBySide(jobs, 6, async (j) => {
    const world = worlds[j.id], me = people[j.person];
    const prepare = flows.get(j.flow)!.prepare;
    if (!prepare) return;
    world.extra = await prepare({ world, admin, maker: MEMBER[j.role] === 'owner' ? me : admin, me, state: path.resolve(state) } satisfies Make) ?? {};
    // A server that is stopped while an agent works lets it do its work once more after the next start.
    const atWork = async () => (await admin.get(`/api/companies/${world.company.id}/heartbeat-runs`)).some((r: any) => ['queued', 'scheduled_retry', 'running'].includes(r.status));
    for (const t0 = Date.now(); await atWork(); await pause(200)) if (Date.now() - t0 > 120_000) throw new Error(`an agent does not come to an end while "${j.id}" is prepared`);
  });
  return { base, worlds, people: { admin: admin.cookies, ...Object.fromEntries(Object.entries(people).map(([p, a]) => [p, a.cookies])) } };
}

// ---- in the page
// '' when every link on the page belongs to this company, or after 10 seconds what is wrong. A page outside the company has none to look for.
const switched = (prefix: string) => new Promise<string>((done) => {
  if (!prefix) return done('');
  const t0 = performance.now();
  const look = () => {
    const seen = [...document.querySelectorAll('a[href]')].map((l) => /^\/([A-Z]{3,})\//.exec(l.getAttribute('href')!)?.[1]).filter(Boolean);
    if (seen.includes(prefix) && seen.every((p) => p === prefix)) return done('');
    if (performance.now() - t0 > 10000) return done(`the page did not switch to ${prefix}`);
    requestAnimationFrame(look);
  };
  look();
});

// Light and dark. By itself the page fades from one to the other; here it changes at once, or the picture would show the fade.
const otherLook = () => new Promise<null>((done) => {
  const html = document.documentElement, still = document.createElement('style');
  still.textContent = '*,*::before,*::after{transition:none!important}';
  document.head.append(still);
  html.classList.toggle('dark');
  html.style.colorScheme = html.classList.contains('dark') ? 'dark' : 'light';
  requestAnimationFrame(() => requestAnimationFrame(() => { still.remove(); done(null); }));
});

export const product: Product<World, X> = {
  root, base, start, make,
  sizes: { computer: { width: 1280, height: 800 }, phone: { width: 390, height: 844 } },
  rest: { main: 'main', loading: '\\bLoading\\b', placeholders: '.paperclip-loading,[data-slot=avatar]:empty,[data-slot=skeleton],.animate-pulse,[aria-busy=true]', menu: 'nav:not([aria-label=breadcrumb]) a[href]', window: '[role=dialog],[role=alertdialog],[role=menu]', closeNote: 'button[aria-label="Dismiss notification"]', bare: `^${ASSISTANT}/|^${base}/(auth|cli-auth|mcp-connect|mcp-device|assistant-connections|chat-identity|board-claim)\\b` },
  arrived: (w, to) => [switched, to.startsWith(`/${w.company.issuePrefix}/`) ? w.company.issuePrefix : ''],
  other: otherLook,
  passing: 'aside:has(button[aria-label="Dismiss notification"])',
  moving: [
    ['[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', 'abcdefab-abcd-4bcd-8bcd-abcdefabcdef'],
    ['(?<![0-9a-f])[0-9a-f]{32}(?![0-9a-f])', 'abcdefabcdefabcdefabcdefabcdefab'],
    ['\\b(?=[a-f]*\\d)[0-9a-f]{8}\\b', '1a2b3c4d'],
    // a code to compare, and the port a service got
    ['\\b[A-Z0-9]{4}-[A-Z0-9]{4}\\b', 'ABCD-1234'],
    ['\\b[3-6]\\d{4}\\b', '40000'],
    // the number of a process, which stands alone
    ['^\\d{3,7}$', '2000'],
    // how far the start of a run has come
    ['^(?:Starting|Getting ready|Waking up|Preparing workspace|Restoring session|Connecting tools|Starting agent|Resuming session)$', 'Getting ready'],
    // Dec 31, 2026 | Thursday, December 31 | 12/31/2026 | 12/31 | 2026-12-31
    ['\\b(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]* \\d{1,2}(?:, \\d{4})?\\b', 'Jan 5'],
    ['\\b\\d{1,2}/\\d{1,2}(?:/\\d{2,4})?\\b|\\b20\\d\\d-\\d\\d-\\d\\d(?:T[\\d:.]+Z)?', '1/5'],
    ['\\b(?:Mon|Tues|Wednes|Thurs|Fri|Satur|Sun)day\\b', 'Monday'],
    ['\\b\\d{1,2}:\\d{2}(?::\\d{2})?(?:\\s?[AP]M)?\\b', '9:30 AM'],
    // 3m ago | 2 minutes ago | Just now, and how long something took or has run when that stands alone: 45s | 1m 5s | 3m | 850ms
    ['\\b(?:\\d+ ?(?:s|m|h|d|sec|min|second|minute|hour|day)s? ago|[Jj]ust now)\\b|^(?:(?:\\d+(?:\\.\\d+)? ?(?:ms|[smhd]) ?)+|now)$', 'just now'],
    // a field that saves itself says so for a moment
    ['^(?:Saved|Idle)$', 'Saved'],
    // how long something took: 850ms | 1.2s | 1m 4s
    ['\\b(?:\\d+m )?\\d+(?:\\.\\d+)? ?(?:ms|s|sec|seconds?)\\b', '1s'],
  ],
  stage: (made, world, kit) => {
    const main = kit.screen.getByRole('main'), admin = new Api(made.people.admin), prefix = world.company.issuePrefix;
    return { ...world, ...kit, prefix, main, admin, go: (to) => kit.go(`/${prefix}${to}`), out: kit.go, see: (text) => expect(main.getByText(text, visible).first()).toBeVisible(), stored: (to) => admin.get(to), mine: (to) => new Api(made.people[kit.person]).get(to), tries: async (method, to, data) => (await new Api(made.people[kit.person]).send(method, to, data)).status };
  },
};
