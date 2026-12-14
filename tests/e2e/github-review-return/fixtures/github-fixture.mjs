// GitHub HTTPS fixture for review-return tests: a preload module for Paperclip server processes.
//
//   node --import /abs/path/github-fixture.mjs --import tsx <server entry or harness>
//
// It replaces globalThis.fetch for https://api.github.com in THIS process before the server imports
// anything (the server captures fetch at construction: chat-channels.ts `options.fetch ?? globalThis.fetch`).
// Nothing reaches real GitHub: unknown routes answer locally and are logged; https.request to *.github.com
// and GitHub OAuth (github.com/login/*) throw.
//
// Env:
//   GH_FIXTURE_CONTROL_PORT  localhost control port (default 3499; 0 = no control server)
//   GH_FIXTURE_CONTROL_AUTOSTART=1  bind the control endpoint at load (only if the server process alone loads
//                            this module); otherwise it binds when the harness calls setDatabaseUrl()/startControlServer()
//   GH_FIXTURE_LOG           JSONL request log (default $PAPERCLIP_HOME/github-requests.jsonl if set)
//
// Control endpoint (127.0.0.1 only):
//   GET  /__fixture/state[?full=1]   constants, PRs {number: {head, state}}, counts, pendingRules, heldWaiting{ruleId:n};
//                                    full=1 adds log (every request in order), checks, comments, tokens
//   GET  /__fixture/log?since=<seq>  request log entries with seq > since (JSON array)
//   GET  /__fixture/checks           check runs;  GET /__fixture/comments  bot/person comments
//   GET  /__fixture/database-url     {url, databaseUrl} only if GH_FIXTURE_EXPOSE_DATABASE_URL=1 (test DB; localhost);
//                                    value = process.env.DATABASE_URL ?? the url registered with setDatabaseUrl() ?? null
//   POST /__fixture/script           {rules:[Rule]} -> {ids:[...]}; one-shot overrides, first match wins
//   POST /__fixture/release          {id} release a held rule's waiting request(s) and stop it holding
//   POST /__fixture/reset            drop all pending rules (state and log stay)
//   POST /__fixture/pr               {number?=7, headSha?, baseSha?, state?, title?, files?} create or change a PR
//   POST /__fixture/comment          {kind:'issue'|'review', pr?=7, ...comment fields} seed a person comment
// Rule: { method?, path?, pathRegex?, tokenReadOnly?, bodyPermissions?, tokenPermissions?, times=1, status?, body?, delayMs?, hold?, grant? }
//   bodyPermissions: match only a request whose JSON body.permissions equals this object exactly (e.g. one mint).
//   tokenPermissions: match only a request whose token was minted here with exactly these granted permissions.
//   path matches url.pathname exactly; pathRegex is a JS regex source tested against pathname.
//   tokenReadOnly:true (alias readOnlyToken) matches only requests whose token was minted here with no write permission
//   (false: only tokens with a write permission). A "gate" is {method:'GET', pathRegex, tokenReadOnly:true,
//   hold:true, times:N}: matching reads wait until /release, after which the rule stops holding.
//   status/body replace the response (body is JSON). delayMs waits before answering. hold:true waits
//   until POST /__fixture/release {id}. grant (POST .../access_tokens only) sets what the mint GRANTS:
//   {permissions, repository_selection, repositories:[repoId,...]} — logged as `granted`.
// Log entry: { seq, at, method, path, query, status, tokenHash, tokenGrant?, permissions?, readOnly?, requestBody?, granted?,
//   issuedTokenHash?, issuedTokenHashes?, ruleId?, delayedMs?, held?, unexpected? }
//   tokenGrant/permissions = the permissions minted here for this request's token; readOnly = that grant has no write/admin.
//   issuedTokenHash (mint entries only) = the 16-hex sha256 of "Bearer <issued token>", i.e. the tokenHash its uses will carry;
//   issuedTokenHashes = {bearer, token} for both Authorization schemes.
//   tokenHash = first 16 hex of sha256(Authorization header value); requestBody only for non-GET,
//   with private_key/secret/token fields redacted.

import { createHash, randomUUID } from 'node:crypto';
import { appendFileSync } from 'node:fs';
import http from 'node:http';
import https from 'node:https';
import { syncBuiltinESMExports } from 'node:module';

const sha1 = s => createHash('sha1').update(s).digest('hex');
const now = () => new Date().toISOString();

// ---------------------------------------------------------------- constants (shared with harnesses)
export const APP_ID = 6092669; // the Paperclip Review App id
export const SLUG = 'paperclip-review-fixture';
export const BOT_LOGIN = `${SLUG}[bot]`;
export const INSTALL = 777001;
export const OWNER = { id: 99001, login: 'fixture-org', type: 'Organization' };
export const REPO = { id: 424242, name: 'app', full_name: 'fixture-org/app', private: false, owner: OWNER,
  html_url: 'https://github.com/fixture-org/app', default_branch: 'main' };
export const PERSON = { id: 42, login: 'octocat', type: 'User' };
export const AUTHOR = { id: 4243, login: 'writer-author', type: 'User' };
export const PR = 7;
export const PR_URL = `https://github.com/${REPO.full_name}/pull/${PR}`;
export const FILE = 'src/app.js';
export const PATCH = '@@ -1,2 +1,3 @@\n const a = 1;\n+const b = a / 0;\n module.exports = a;';
export const BASE = sha1('fixture-base');
export const INITIAL_HEAD = sha1('fixture-head-1');
export const PERMS = { contents: 'read', checks: 'write', issues: 'write', metadata: 'read', pull_requests: 'write' };
export const EVENTS = ['pull_request', 'github_app_authorization', 'installation', 'installation_repositories', 'issue_comment', 'pull_request_review_comment'];
const BOT = { login: BOT_LOGIN, id: 990001, type: 'Bot' };

// ---------------------------------------------------------------- state
const state = { nextId: 880000, seq: 0 };
const prs = new Map([[PR, { number: PR, head: INITIAL_HEAD, state: 'open', title: 'Fixture change', files: null }]]);
const tokens = new Map(); // sha256(token) -> granted
let databaseUrl = null;
const hookConfig = { url: '', content_type: 'json', insecure_ssl: '0' }; // GitHub never returns the secret
/** The in-process harness calls this right after the server starts; it also binds the control endpoint
 *  in THIS process (the server process), see startControlServer. */
export const setDatabaseUrl = url => { databaseUrl = url; startControlServer(); };
export const comments = new Map();
export const checks = new Map();
const reactions = new Map();
const log = [];
const rules = [];
const holds = new Map(); // ruleId -> [resolve]
const LOG_FILE = process.env.GH_FIXTURE_LOG ?? (process.env.PAPERCLIP_HOME ? process.env.PAPERCLIP_HOME + '/github-requests.jsonl' : null);
export const nextId = () => ++state.nextId;
export const head = (n = PR) => prs.get(n)?.head;
export const prUrl = n => `https://github.com/${REPO.full_name}/pull/${n}`;
const prOf = n => { const x = prs.get(Number(n)); if (!x) throw Object.assign(Error('no such PR'), { notFound: true }); return x; };

export const pull = (n = PR) => { const x = prOf(n); return {
  id: 5550000 + x.number, number: x.number, state: x.state, draft: false, locked: false, title: x.title, body: 'Fixture pull request.',
  html_url: prUrl(x.number), url: `https://api.github.com/repos/${REPO.full_name}/pulls/${x.number}`, user: AUTHOR, labels: [],
  head: { sha: x.head, ref: `fix-${x.number}`, label: `fixture-org:fix-${x.number}`, repo: REPO, user: OWNER },
  base: { sha: x.base ?? BASE, ref: 'main', label: 'fixture-org:main', repo: REPO, user: OWNER },
  merged: false, mergeable: true, created_at: now(), updated_at: now(), author_association: 'MEMBER',
}; };
export const issueOfPull = (n = PR) => { const p = pull(n); return { id: 6660000 + p.number, number: p.number, title: p.title, body: p.body, state: p.state, user: AUTHOR,
  html_url: p.html_url, labels: [], pull_request: { url: p.url, html_url: p.html_url }, created_at: now(), updated_at: now() }; };
const files = (n = PR) => { const x = prOf(n); return x.files ?? [{ sha: sha1('blob:' + x.head), filename: FILE, status: 'modified', additions: 1, deletions: 0, changes: 1, patch: PATCH,
  blob_url: `https://github.com/${REPO.full_name}/blob/${x.head}/${FILE}`, raw_url: `https://github.com/${REPO.full_name}/raw/${x.head}/${FILE}` }]; };

/** Create or change a PR. Defaults to PR 7; a new number needs headSha. */
export function setPull({ number = PR, headSha, baseSha, state: prState, title, files: fileList } = {}) {
  number = Number(number);
  if (!Number.isSafeInteger(number) || number < 1) throw Error('number must be a positive integer');
  if (headSha !== undefined && !/^[0-9a-f]{40}$/.test(headSha)) throw Error('headSha must be 40 hex');
  if (prState !== undefined && !['open', 'closed'].includes(prState)) throw Error('state must be open|closed');
  let x = prs.get(number);
  if (!x) { if (!headSha) throw Error('a new PR needs headSha'); x = { number, head: headSha, state: 'open', title: `Fixture PR ${number}`, files: null }; prs.set(number, x); }
  if (headSha !== undefined) x.head = headSha;
  if (prState !== undefined) x.state = prState;
  if (title !== undefined) x.title = String(title);
  if (fileList !== undefined) x.files = Array.isArray(fileList) ? fileList : null;
  if (baseSha !== undefined) { if (!/^[0-9a-f]{40}$/.test(baseSha)) throw Error('baseSha must be 40 hex'); x.base = baseSha; }
  return { number: x.number, head: x.head, base: x.base ?? BASE, state: x.state, url: prUrl(x.number) };
}
export function seedComment(kind, fields) {
  const id = fields.id ?? nextId();
  const n = Number(fields.pr ?? PR);
  const c = { id, node_id: (kind === 'issue' ? 'IC_' : 'PRRC_') + id, body: '', user: PERSON, created_at: now(), updated_at: now(),
    html_url: kind === 'issue' ? `${prUrl(n)}#issuecomment-${id}` : `${prUrl(n)}#discussion_r${id}`,
    issue_url: `https://api.github.com/repos/${REPO.full_name}/issues/${n}`,
    pull_request_url: `https://api.github.com/repos/${REPO.full_name}/pulls/${n}`, author_association: 'MEMBER', ...fields, pr: n, kind };
  comments.set(id, c);
  return c;
}

// ---------------------------------------------------------------- default GitHub behaviour
const json = (status, value) => ({ status, body: value });
function mintGrant(body) {
  // GitHub narrows to the requested repositories/permissions within the installation's grant.
  const requested = body?.permissions;
  const permissions = requested ? Object.fromEntries(Object.entries(requested).filter(([k]) => k in PERMS)
    .map(([k, v]) => [k, PERMS[k] === 'write' || v === 'read' ? v : PERMS[k]])) : { ...PERMS };
  const ids = Array.isArray(body?.repository_ids) ? body.repository_ids.map(Number) : [REPO.id];
  return { permissions, repository_selection: 'selected', repositories: ids.filter(id => id === REPO.id) };
}
function defaultResponse(method, p, q, body, ctx) {
  const R = `/repos/${REPO.full_name}`;
  const m = re => re.exec(p);
  let r;
  if (method === 'GET' && p === '/app') return json(200, { id: APP_ID, slug: SLUG, name: 'Paperclip Review fixture', owner: OWNER, permissions: PERMS, events: EVENTS });
  if (p === '/app/hook/config' && (method === 'GET' || method === 'PATCH')) {
    if (method === 'PATCH') for (const k of ['url', 'content_type', 'insecure_ssl']) if (body?.[k] !== undefined) hookConfig[k] = body[k];
    return json(200, { ...hookConfig });
  }
  if (method === 'GET' && p === '/app/installations') return json(200, [{ id: INSTALL, account: OWNER, permissions: PERMS, suspended_at: null, app_id: APP_ID, repository_selection: 'selected', events: EVENTS }]);
  if (method === 'GET' && p === `/app/installations/${INSTALL}`) return json(200, { id: INSTALL, account: OWNER, permissions: PERMS, suspended_at: null, app_id: APP_ID, repository_selection: 'selected', events: EVENTS });
  if (method === 'POST' && p === `/app/installations/${INSTALL}/access_tokens`) {
    const grant = ctx.grant ?? mintGrant(body);
    ctx.granted = grant;
    const token = 'ghs_fixture' + nextId();
    const h = v => createHash('sha256').update(v).digest('hex').slice(0, 16);
    for (const v of ['token ' + token, 'Bearer ' + token, 'bearer ' + token]) tokens.set(h(v), grant);
    ctx.issuedTokenHash = h('Bearer ' + token);           // matches tokenHash of later "Bearer <token>" requests
    ctx.issuedTokenHashes = { bearer: h('Bearer ' + token), token: h('token ' + token) };
    return json(201, { token, expires_at: new Date(Date.now() + 3600e3).toISOString(),
      permissions: grant.permissions, repository_selection: grant.repository_selection,
      ...(grant.repositories ? { repositories: grant.repositories.map(id => (id === REPO.id ? REPO : { id, full_name: `other/${id}`, name: String(id), owner: OWNER })) } : {}) });
  }
  if (method === 'GET' && p === '/installation/repositories') return json(200, { total_count: 1, repositories: Number(q.get('page') ?? 1) === 1 ? [REPO] : [] });
  if (method === 'GET' && p === R) return json(200, REPO);
  // GitHub answers GET /user only for user tokens; App JWTs and installation tokens get 403
  // "Resource not accessible by integration" (REST docs, "Get the authenticated user").
  if (method === 'GET' && p === '/user') return json(403, { message: 'Resource not accessible by integration', documentation_url: 'https://docs.github.com/rest/users/users#get-the-authenticated-user', status: '403' });
  if (method === 'GET' && (r = m(/^\/users\/([^/]+)$/))) return json(200, r[1] === PERSON.login ? PERSON : r[1] === AUTHOR.login ? AUTHOR : BOT);
  const page1 = () => Number(q.get('page') ?? 1) === 1;
  const list = (kind, n) => json(200, page1() ? [...comments.values()].filter(c => c.kind === kind && c.pr === n) : []);
  const create = (kind, n, extra = {}) => json(201, seedComment(kind, { pr: n, body: body?.body ?? '', user: BOT, author_association: 'NONE', ...extra }));
  if ((r = m(new RegExp(`^${R}/(pulls|issues)/(\\d+)(?:/(files|commits|reviews|comments|reactions))?$`)))) {
    const n = Number(r[2]);
    if (!prs.has(n)) return json(404, { message: 'Not Found' });
    const [, kind, , sub] = r;
    if (method === 'GET' && !sub) return json(200, kind === 'pulls' ? pull(n) : issueOfPull(n));
    if (method === 'GET' && kind === 'pulls' && sub === 'files') return json(200, page1() ? files(n) : []);
    if (method === 'GET' && kind === 'pulls' && sub === 'commits') return json(200, [{ sha: head(n), commit: { message: 'fixture' } }]);
    if (method === 'GET' && kind === 'pulls' && sub === 'reviews') return json(200, []);
    if (method === 'GET' && sub === 'comments') return list(kind === 'issues' ? 'issue' : 'review', n);
    if (method === 'POST' && kind === 'issues' && sub === 'comments') return create('issue', n);
    if (method === 'POST' && kind === 'pulls' && sub === 'comments') return create('review', n, { path: body?.path, line: body?.line, side: body?.side, commit_id: body?.commit_id });
    if (method === 'POST' && kind === 'issues' && sub === 'reactions') return json(201, { id: nextId(), content: body?.content, user: BOT });
  }
  if (method === 'POST' && (r = m(new RegExp(`^${R}/pulls/(\\d+)/comments/(\\d+)/replies$`)))) return create('review', Number(r[1]), { in_reply_to_id: Number(r[2]) });
  if ((r = m(new RegExp(`^${R}/(issues|pulls)/comments/(\\d+)$`)))) {
    const c = comments.get(Number(r[2]));
    if (!c) return json(404, { message: 'Not Found' });
    if (method === 'PATCH') { c.body = body?.body ?? c.body; c.updated_at = now(); }
    if (method === 'DELETE') { comments.delete(c.id); return json(204); }
    return json(200, c);
  }
  if ((r = m(new RegExp(`^${R}/(issues|pulls)/comments/(\\d+)/reactions(?:/(\\d+))?$`)))) {
    if (method === 'GET') return json(200, [...reactions.values()].filter(x => x.comment === Number(r[2])));
    if (method === 'POST') { const id = nextId(); const x = { id, comment: Number(r[2]), content: body?.content, user: BOT }; reactions.set(id, x); return json(201, x); }
    if (method === 'DELETE') { reactions.delete(Number(r[3])); return json(204); }
  }
  if (method === 'GET' && (r = m(new RegExp(`^${R}/commits/([0-9a-f]{40})/check-runs$`)))) {
    const runs = [...checks.values()].filter(c => c.head_sha === r[1] && (!q.get('check_name') || c.name === q.get('check_name')));
    return json(200, { total_count: runs.length, check_runs: runs });
  }
  if (method === 'POST' && p === `${R}/check-runs`) {
    const id = nextId();
    const c = { id, app: { id: APP_ID, slug: SLUG }, html_url: `https://github.com/${REPO.full_name}/runs/${id}`, ...body };
    checks.set(id, c);
    return json(201, c);
  }
  if ((r = m(new RegExp(`^${R}/check-runs/(\\d+)$`)))) {
    const c = checks.get(Number(r[1]));
    if (!c) return json(404, { message: 'Not Found' });
    if (method === 'PATCH') Object.assign(c, body ?? {});
    return json(200, c);
  }
  if (method === 'GET' && m(new RegExp(`^${R}/contents/`))) return json(404, { message: 'Not Found' });
  ctx.unexpected = true;
  return method === 'GET' ? json(404, { message: 'Not Found (fixture)' }) : json(201, { id: nextId(), html_url: `${PR_URL}#fixture-${state.nextId}` });
}

// ---------------------------------------------------------------- scripting
const isReadOnly = grant => !!grant && !Object.values(grant.permissions ?? {}).some(v => v === 'write' || v === 'admin');
const canon = o => JSON.stringify(Object.keys(o ?? {}).sort().map(k => [k, o[k]]));
function takeRule(method, p, tokenGrant, body) {
  const i = rules.findIndex(r => (!r.method || r.method === method) && (!r.path || r.path === p) && (!r.pathRegex || new RegExp(r.pathRegex).test(p))
    && ((r.tokenReadOnly ?? r.readOnlyToken) === undefined || (tokenGrant !== undefined && isReadOnly(tokenGrant) === (r.tokenReadOnly ?? r.readOnlyToken)))
    && (r.bodyPermissions === undefined || (body?.permissions !== undefined && canon(body.permissions) === canon(r.bodyPermissions)))
    && (r.tokenPermissions === undefined || (tokenGrant !== undefined && canon(tokenGrant.permissions) === canon(r.tokenPermissions))));
  if (i < 0) return null;
  const rule = rules[i];
  if (--rule.remaining <= 0) rules.splice(i, 1);
  return rule;
}
const redact = b => {
  if (!b || typeof b !== 'object') return b;
  const out = Array.isArray(b) ? [] : {};
  for (const [k, v] of Object.entries(b)) out[k] = /private_?key|secret|token|password/i.test(k) ? '[redacted]' : (v && typeof v === 'object' ? redact(v) : v);
  return out;
};
function record(entry) {
  entry.seq = ++state.seq;
  log.push(entry);
  if (LOG_FILE) try { appendFileSync(LOG_FILE, JSON.stringify(entry) + '\n'); } catch { /* log dir may not exist yet */ }
  return entry;
}
export const requestLog = () => log.slice();

export async function handle(method, url, rawBody, authorization) {
  let body; try { body = rawBody ? JSON.parse(rawBody) : undefined; } catch { body = undefined; }
  const p = url.pathname.replace(`/repositories/${REPO.id}`, `/repos/${REPO.full_name}`);
  const tokenHash = authorization ? createHash('sha256').update(authorization).digest('hex').slice(0, 16) : null;
  const tokenGrant = tokenHash ? tokens.get(tokenHash) : undefined;
  const rule = takeRule(method, p, tokenGrant, body);
  const ctx = { grant: rule?.grant };
  const entry = { at: now(), method, path: url.pathname, query: url.search || undefined, tokenHash,
    ...(tokenGrant ? { tokenGrant: tokenGrant.permissions, permissions: tokenGrant.permissions, readOnly: isReadOnly(tokenGrant) } : {}),
    ...(method !== 'GET' ? { requestBody: redact(body) } : {}), ...(rule ? { ruleId: rule.id } : {}) };
  if (rule?.hold) {
    entry.held = true;
    await new Promise(resolve => { const list = holds.get(rule.id) ?? []; list.push(resolve); holds.set(rule.id, list); });
  }
  if (rule?.delayMs) { entry.delayedMs = rule.delayMs; await new Promise(r => setTimeout(r, rule.delayMs)); }
  let res;
  try {
  if (rule && rule.status !== undefined) res = { status: rule.status, body: rule.body ?? (rule.status >= 400 ? { message: `fixture ${rule.status}` } : {}) };
  else res = defaultResponse(method, p, url.searchParams, body, ctx);
  } catch (e) { if (!e.notFound) throw e; res = { status: 404, body: { message: 'Not Found' } }; }
  entry.status = res.status;
  if (ctx.granted) entry.granted = ctx.granted;
  if (ctx.issuedTokenHash) { entry.issuedTokenHash = ctx.issuedTokenHash; entry.issuedTokenHashes = ctx.issuedTokenHashes; }
  if (ctx.unexpected) entry.unexpected = true;
  record(entry);
  return new Response(res.status === 204 || res.body === undefined ? null : JSON.stringify(res.body),
    { status: res.status, headers: { 'content-type': 'application/json' } });
}

// ---------------------------------------------------------------- install into this process
export const realFetch = globalThis.fetch;
globalThis.fetch = async function githubFixtureFetch(input, init = {}) {
  const request = input instanceof Request ? input : null;
  const url = new URL(request ? request.url : String(input));
  if (url.hostname === 'github.com' && url.pathname.startsWith('/login/')) {
    record({ at: now(), method: 'BLOCKED', path: url.pathname, status: 0 });
    throw Error('GitHub fixture: GitHub OAuth is not available');
  }
  if (url.hostname !== 'api.github.com') return realFetch(input, init);
  const method = String(init.method ?? request?.method ?? 'GET').toUpperCase();
  let raw = init.body ?? (request ? await request.clone().text() : undefined);
  if (raw && typeof raw !== 'string') raw = Buffer.from(raw instanceof ArrayBuffer ? new Uint8Array(raw) : raw).toString('utf8');
  const authorization = new Headers(init.headers ?? request?.headers).get('authorization');
  return handle(method, url, raw, authorization);
};
const realRequest = https.request;
https.request = function githubFixtureHttpsRequest(o, ...rest) {
  const host = typeof o === 'string' || o instanceof URL ? new URL(String(o)).hostname : (o?.hostname ?? o?.host ?? o?.servername);
  if (String(host).endsWith('github.com')) {
    record({ at: now(), method: 'BLOCKED', path: `https.request ${host}`, status: 0 });
    throw Error('GitHub fixture: https.request to GitHub is blocked');
  }
  return realRequest.call(this, o, ...rest);
};
syncBuiltinESMExports();

// ---------------------------------------------------------------- control endpoint
// The control endpoint must live in the SERVER process: rules and the log are per process. A preload via
// NODE_OPTIONS loads this module into every node process (launcher parents, the server, agent children), so
// nothing binds at load by default. It binds when the in-process harness calls setDatabaseUrl()/startControlServer(),
// or at load only with GH_FIXTURE_CONTROL_AUTOSTART=1 (use that only when the server process alone loads the module,
// e.g. `node --import ./github-fixture.mjs <server entry>`).
let controlServer = null;
export function startControlServer(port = Number(process.env.GH_FIXTURE_CONTROL_PORT ?? 3499)) {
  if (controlServer || !(port > 0)) return controlServer;
  const send = (res, status, value) => { res.writeHead(status, { 'content-type': 'application/json' }); res.end(JSON.stringify(value)); };
  const server = http.createServer(async (req, res) => {
    try {
      const u = new URL(req.url, 'http://127.0.0.1');
      let raw = ''; for await (const chunk of req) raw += chunk;
      const b = raw ? JSON.parse(raw) : {};
      if (req.method === 'GET' && u.pathname === '/__fixture/state')
        return send(res, 200, { appId: APP_ID, slug: SLUG, botLogin: BOT_LOGIN, install: INSTALL, repo: REPO, pr: PR, prUrl: PR_URL,
          head: head(PR), prState: prs.get(PR)?.state, prs: Object.fromEntries([...prs].map(([n, x]) => [n, { head: x.head, state: x.state, url: prUrl(n) }])),
          file: FILE, logSize: log.length,
          ...(u.searchParams.get('full') === '1' ? { log, checks: [...checks.values()], comments: [...comments.values()],
            tokens: Object.fromEntries(tokens) } : {}), pendingRules: rules.map(r => ({ id: r.id, remaining: r.remaining, hold: !!r.hold })),
          heldWaiting: Object.fromEntries([...holds].map(([id, list]) => [id, list.length])) });
      if (req.method === 'GET' && u.pathname === '/__fixture/log') return send(res, 200, log.filter(e => e.seq > Number(u.searchParams.get('since') ?? 0)));
      if (req.method === 'GET' && u.pathname === '/__fixture/database-url') {
        if (process.env.GH_FIXTURE_EXPOSE_DATABASE_URL !== '1') return send(res, 403, { error: 'set GH_FIXTURE_EXPOSE_DATABASE_URL=1 in the server process' });
        const url = process.env.DATABASE_URL ?? databaseUrl ?? null;
        return send(res, 200, { url, databaseUrl: url });
      }
      if (req.method === 'GET' && u.pathname === '/__fixture/checks') return send(res, 200, [...checks.values()]);
      if (req.method === 'GET' && u.pathname === '/__fixture/comments') return send(res, 200, [...comments.values()]);
      if (req.method === 'POST' && u.pathname === '/__fixture/script') {
        const ids = (b.rules ?? []).map(r => {
          if (r.pathRegex) new RegExp(r.pathRegex);
          const rule = { ...r, id: r.id ?? randomUUID(), remaining: Math.max(1, Number(r.times ?? 1)), method: r.method?.toUpperCase() };
          rules.push(rule); return rule.id;
        });
        return send(res, 200, { ids });
      }
      if (req.method === 'POST' && u.pathname === '/__fixture/release') {
        const waiting = holds.get(b.id) ?? []; holds.delete(b.id);
        // A held rule with remaining uses also stops holding once released.
        for (const r of rules) if (r.id === b.id) r.hold = false;
        waiting.forEach(resolve => resolve());
        return send(res, 200, { released: waiting.length });
      }
      if (req.method === 'POST' && u.pathname === '/__fixture/reset') { const n = rules.length; rules.length = 0; return send(res, 200, { dropped: n }); }
      if (req.method === 'POST' && u.pathname === '/__fixture/pr') return send(res, 200, setPull(b));
      if (req.method === 'POST' && u.pathname === '/__fixture/comment') return send(res, 200, seedComment(b.kind === 'review' ? 'review' : 'issue', b));
      return send(res, 404, { error: 'unknown fixture control route' });
    } catch (e) { return send(res, 400, { error: String(e.message ?? e) }); }
  });
  server.listen(port, '127.0.0.1');
  server.unref();
  server.on('error', e => { console.error('[github-fixture] control endpoint failed in pid', process.pid + ':', e.message); });
  server.on('listening', () => { process.env.GH_FIXTURE_CONTROL_PID = String(process.pid); });
  controlServer = server;
  return server;
}
if (process.env.GH_FIXTURE_CONTROL_AUTOSTART === '1') startControlServer();
