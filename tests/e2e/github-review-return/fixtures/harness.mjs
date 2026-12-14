// Review-return test harness: one in-process Paperclip stack plus seed helpers, shared by the
// review-return proofs. It sits next to github-fixture.mjs and imports it (the fixture must be in
// place before the server is imported; preloading it with `node --import` is recommended).
//
// Run from the checkout's server/ directory (or pass serverDir), e.g.
//   node --import ./github-fixture.mjs --import tsx my-proof.mjs
//
//   const stack = await startStack({ home });                       // fresh PAPERCLIP_HOME dir
//   const { companyId, reviewer, writer, planDir } = await seedCompanyAndAgents(stack, { reviewerMode: 'scripted' });
//   const gh = await configureGitHubEndpoint(stack, { companyId, reviewer });
//   const w = await seedWriterTask(stack, { companyId, writer, pr: 7 });
//   const review = await submitFailingReview(stack, { companyId, ...gh, planDir, pr: 7 });
//   await settle(stack, { companyId, endpointId: gh.endpointId });
//   await stack.stop();
//
// Seeded by SQL (as Paperclip's own GitHub test harness does): agents, the linked GitHub person,
// endpoint status `active`, the writer task. The PR registration goes through the real create route as the
// writer with a signed run JWT by default (seedWriterTask registration 'signed'); 'legacyUnsigned' inserts directly.
// Reviewer modes: 'scripted' (process-adapter agent; begin_review/submit_review through the real
// tool gateway with its run's own JWT, assessment from a plan file) and 'runner' (paperclip_runner
// with a real model through the existing gateway (OpenAI- or Anthropic-style); env HARNESS_GATEWAY_BASE_URL,
// HARNESS_GATEWAY_KEY_FILE, HARNESS_MODEL_ID [, HARNESS_GATEWAY_PROTOCOL=chat|responses|messages, HARNESS_THINKING=high,
// HARNESS_REVIEWER_ADAPTER_CONFIG=<json>]; the host must already run Paperclip's native Runner).

import { createHash, createHmac, generateKeyPairSync, randomUUID } from 'node:crypto';
import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import * as fx from './github-fixture.mjs';

export { fx };
const sha1 = s => createHash('sha1').update(s).digest('hex');
const nowIso = () => new Date().toISOString();

// ---------------------------------------------------------------- stack
export async function startStack({ home = process.env.PAPERCLIP_HOME, serverDir = process.cwd(), trace } = {}) {
  if (!home) throw Error('startStack needs home (PAPERCLIP_HOME)');
  if (globalThis.fetch !== fx.githubFixtureFetch && globalThis.fetch.name !== 'githubFixtureFetch')
    throw Error('github-fixture.mjs is not installed in this process');
  process.env.PAPERCLIP_HOME = home;
  process.env.PAPERCLIP_AGENT_JWT_SECRET ??= randomUUID() + randomUUID();
  const log = trace ?? ((action, data = {}) => appendFileSync(home + '/trace', JSON.stringify({ at: new Date(), action, ...data }) + '\n'));
  const from = rel => pathToFileURL(`${serverDir}/${rel}`).href;
  const { startServer } = await import(from('src/index.ts'));
  const instance = await startServer();
  fx.setDatabaseUrl(instance.databaseUrl);
  const { default: postgres } = await import(from('../packages/db/node_modules/postgres/src/index.js'));
  const sql = postgres(instance.databaseUrl, { max: 4 });
  let idle = null;
  try { ({ idleWorkSnapshot: idle } = await import(from('src/services/task-admission.ts'))); } catch (e) { log('idle-snapshot-unavailable', { error: String(e).slice(0, 200) }); }
  const origin = `http://127.0.0.1:${instance.listenPort}`;
  async function api(path, body, method = body === undefined ? 'GET' : 'POST', headers = {}) {
    const r = await fx.realFetch(origin + '/api' + path, { method, headers: { 'content-type': 'application/json', origin, ...headers },
      body: body === undefined ? undefined : (typeof body === 'string' ? body : JSON.stringify(body)) });
    const text = await r.text(); let value; try { value = JSON.parse(text); } catch { value = text; }
    if (!r.ok) { log('api-error', { method, path, status: r.status, error: JSON.stringify(value).slice(0, 600) }); throw Error(`API ${method} ${path} failed ${r.status}`); }
    return value;
  }
  async function signed(publicId, event, payload, secret, delivery = randomUUID()) {
    const raw = JSON.stringify(payload);
    const res = await fx.realFetch(`${origin}/api/chat-webhooks/${publicId}/github`, { method: 'POST', body: raw, headers: {
      'content-type': 'application/json', 'user-agent': 'GitHub-Hookshot/fixture', 'x-github-event': event, 'x-github-delivery': delivery,
      'x-github-hook-id': '1', 'x-github-hook-installation-target-type': 'integration', 'x-github-hook-installation-target-id': String(fx.APP_ID),
      'x-hub-signature-256': 'sha256=' + createHmac('sha256', secret).update(raw).digest('hex') } });
    const text = await res.text();
    log('webhook', { event, delivery, status: res.status, body: text.slice(0, 200) });
    return { status: res.status, delivery };
  }
  async function until(label, fn, ms = 60000, every = 250) {
    const end = Date.now() + ms; let last;
    do { last = await fn(); if (last) return last; await delay(every); } while (Date.now() < end);
    throw Error('Timed out: ' + label);
  }
  const quiet = () => { if (!idle) return true; try { return idle()?.active === 0; } catch { return true; } };
  async function stop() { await sql.end({ timeout: 5 }); await instance.shutdown(); }
  log('server', { port: instance.listenPort, health: (await api('/health')).status });
  return { instance, sql, origin, api, signed, until, trace: log, quiet, stop, home, serverDir, from, realFetch: fx.realFetch };
}

// ---------------------------------------------------------------- agents
const prelude = `
const {PAPERCLIP_API_URL:base,PAPERCLIP_RUN_ID:run,PAPERCLIP_API_KEY:key}=process.env;
if(!key||!run) throw Error('no run authorization');
const H={authorization:'Bearer '+key,'X-Paperclip-Run-Id':run,'content-type':'application/json'};
const j=async(path,opt={})=>{const r=await fetch(base+path,{...opt,headers:{...H,...(opt.headers||{})}});const t=await r.text();let v;try{v=JSON.parse(t)}catch{v=t}
  if(!r.ok) throw Error(path+' -> '+r.status+' '+String(t).slice(0,400)); return v;};
const info=await j('/api/heartbeat-runs/'+run);
const issueId=info.issueId??info.contextSnapshot?.issueId??null;
console.log('[harness-agent] run',run,'issue',issueId,'wakeReason',info.contextSnapshot?.wakeReason??null,'source',info.contextSnapshot?.source??null);`;

// The scripted reviewer reads <planDir>/review-plan.json at run time:
//   { byPr: { "<n>": Plan }, default: Plan }, Plan = { score, complete, summary, rationale, findings, headSha?, attempt? }
// It finds its PR number and head from read_pull_request (falling back to the plan's headSha), then calls
// begin_review and submit_review once per (task, attempt), recording <planDir>/submitted-<issueId>-<attempt>.json.
// Idempotency keys are per (task, attempt): the same attempt replays (the identical-retry case); a raised
// attempt plus a new mention makes a new real review on the same reviewer task.
const reviewerScript = planDir => `${prelude}
const fs=await import('node:fs');
const plans=JSON.parse(fs.readFileSync(${JSON.stringify(planDir)}+'/review-plan.json','utf8'));
const s=await j('/api/tool-gateway/sessions',{method:'POST',body:JSON.stringify({issueId})});
const G={'x-paperclip-tool-gateway-token':s.token,'content-type':'application/json'};
const listed=await (await fetch(base+'/api/tool-gateway/tools',{headers:G})).json();
const names=(Array.isArray(listed)?listed:(listed.tools??[])).map(t=>t.name??t.toolName).filter(Boolean);
console.log('[harness-reviewer] tools',JSON.stringify(names));
const pick=suffix=>{const n=names.find(x=>x===suffix||x.endsWith(':'+suffix)||x.endsWith('.'+suffix)||x.endsWith('__'+suffix)); if(!n) throw Error('tool missing: '+suffix); return n;};
const call=async(tool,parameters,idempotencyKey)=>{const r=await fetch(base+'/api/tool-gateway/tools/call',{method:'POST',headers:G,body:JSON.stringify({tool,parameters,idempotencyKey})});
  const t=await r.text(); console.log('[harness-reviewer]',tool,r.status,t.slice(0,1500)); if(!r.ok) throw Error(tool+' '+r.status); return JSON.parse(t);};
let number=null, headSha=null;
try {
  const pr=await call(pick('read_pull_request'),{section:'metadata'},'read-'+run);
  const seen=new Set();
  const walk=v=>{ if(!v||typeof v!=='object'||seen.has(v)) return; seen.add(v);
    if(number===null&&Number.isInteger(v.number)&&v.head&&typeof v.head.sha==='string'){number=v.number;headSha=v.head.sha;}
    if(headSha===null&&typeof v.headSha==='string'&&/^[0-9a-f]{40}$/.test(v.headSha)){headSha=v.headSha;if(Number.isInteger(v.number))number=v.number;}
    for(const x of Object.values(v)) walk(x); };
  walk(pr);
} catch(e){ console.log('[harness-reviewer] read_pull_request failed:',String(e).slice(0,300)); }
const plan=(number!==null&&plans.byPr?.[String(number)])||plans.default;
// One assessment per (task, plan attempt). A later wake with the same attempt is a no-op; the harness asks
// for another real review on the same task by raising the plan's attempt before a new mention.
const attempt=String(plan.attempt??'1');
const done=${JSON.stringify(planDir)}+'/submitted-'+issueId+'-'+attempt+'.json';
if(fs.existsSync(done)){console.log('[harness-reviewer] attempt',attempt,'already submitted; no tool call');process.exit(0);}
headSha=headSha??plan.headSha;
if(!headSha) throw Error('reviewer could not determine the PR head');
await call(pick('begin_review'),{reviewedCommit:headSha},'begin-'+issueId+'-'+attempt);
const assessment={reviewedCommit:headSha,score:plan.score,complete:plan.complete,summary:plan.summary,rationale:plan.rationale,
  coverage:plan.coverage??{reviewedPaths:[${JSON.stringify(fx.FILE)}],omittedPaths:[],limitations:[]},findings:plan.findings??[]};
const submitted=await call(pick('submit_review'),assessment,'submit-'+issueId+'-'+attempt);
fs.writeFileSync(done,JSON.stringify({run,number,headSha,attempt,at:new Date(),submitted}).slice(0,4000));
console.log('[harness-reviewer] submitted for PR',number,headSha);`;
// The scripted writer, when woken, records the wake and ends with a recorded disposition using its run's own
// authorization: writerOnWake 'in_review' (default: the PR awaits review; the task stays an eligible open owner
// and Paperclip's legacy disposition repair skips it), 'done' (terminal), or 'none' (no change). A run that ends
// with its task todo|in_progress makes Paperclip schedule disposition-repair wakes (recovery/legacy-continuation).
const writerScript = onWake => `${prelude}
console.log('[harness-writer] woke');
if(${JSON.stringify(onWake)}!=='none'&&issueId){await j('/api/issues/'+issueId,{method:'PATCH',body:JSON.stringify({status:${JSON.stringify(onWake)}})});console.log('[harness-writer] task',${JSON.stringify(onWake)});}`;

export const FAILING_PLAN = Object.freeze({
  score: 2, complete: true,
  summary: 'Fixture review: the change divides by zero on the added line.',
  rationale: 'One error-severity defect on the only changed line; the change cannot pass at threshold 5.',
  findings: [{ key: 'div-zero', path: fx.FILE, line: 2, side: 'RIGHT', severity: 'error', category: 'correctness',
    body: 'FINDING-7f3a: `a / 0` always yields Infinity; guard the divisor.' }],
});
export function writeReviewPlan(planDir, { byPr = {}, default: dflt = FAILING_PLAN } = {}) {
  mkdirSync(planDir, { recursive: true });
  writeFileSync(planDir + '/review-plan.json', JSON.stringify({ byPr, default: dflt }, null, 2));
}

export async function seedCompanyAndAgents(stack, { reviewerMode = 'scripted', planDir = stack.home + '/plans', name = 'Review return fixture', writerOnWake = 'in_review' } = {}) {
  const { api, sql, trace } = stack;
  const { id: companyId } = await api('/companies', { name });
  writeReviewPlan(planDir);
  const addProcessAgent = async (agentName, script) => (await sql`insert into agents (company_id,name,adapter_type,adapter_config,runtime_config)
    values (${companyId},${agentName},'process',${sql.json({ command: process.execPath, args: ['--input-type=module', '-e', script] })},
    ${sql.json({ heartbeat: { enabled: false, wakeOnDemand: true } })}) returning id`)[0].id;
  let reviewer;
  if (reviewerMode === 'scripted') reviewer = await addProcessAgent('Reviewer (scripted)', reviewerScript(planDir));
  else if (reviewerMode === 'runner') {
    const env = k => process.env['HARNESS_' + k];
    const need = ['GATEWAY_BASE_URL', 'GATEWAY_KEY_FILE', 'MODEL_ID'].filter(k => !env(k));
    if (need.length) throw Error('runner mode needs HARNESS_' + need.join(', HARNESS_'));
    const apiKey = readFileSync(env('GATEWAY_KEY_FILE'), 'utf8').trim(); // never logged
    const model = env('MODEL_ID');
    await api('/instance/settings/experimental', { enableNativeRunner: true }, 'PATCH');
    // Paperclip requires the connection's provider to match the endpoint's API format:
    // protocol 'messages' -> provider anthropic; 'responses' | 'chat' -> provider openai.
    const protocol = env('GATEWAY_PROTOCOL') ?? 'chat';
    if (!['messages', 'responses', 'chat'].includes(protocol)) throw Error('HARNESS_GATEWAY_PROTOCOL must be messages|responses|chat');
    const provider = protocol === 'messages' ? 'anthropic' : 'openai';
    const connection = await api(`/companies/${companyId}/ai-connections`, { provider, method: 'api_key', name: 'Existing gateway',
      ownership: 'shared', allAgents: true, apiKey, routing: { kind: 'gateway', protocol,
        baseUrl: env('GATEWAY_BASE_URL'), auth: 'bearer', models: [{ id: model }] } });
    trace('ai-connection', { id: connection?.id ?? connection?.connection?.id ?? null, keySha: sha1(apiKey).slice(0, 12), model, provider, protocol });
    const adapterConfig = env('REVIEWER_ADAPTER_CONFIG') ? JSON.parse(env('REVIEWER_ADAPTER_CONFIG'))
      : { provider: 'pi_rpc', model: `${provider}/${model}`, piRpcThinkingLevel: env('THINKING') ?? 'high' };
    reviewer = (await sql`insert into agents (company_id,name,adapter_type,adapter_config,runtime_config)
      values (${companyId},'Reviewer (runner, real model)','paperclip_runner',${sql.json(adapterConfig)},
      ${sql.json({ heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } })}) returning id`)[0].id;
    trace('runner-reviewer', { reviewer, adapterConfig });
  } else throw Error('reviewerMode must be scripted|runner');
  if (!['in_review', 'done', 'none'].includes(writerOnWake)) throw Error('writerOnWake must be in_review|done|none');
  const writer = await addProcessAgent('Writer', writerScript(writerOnWake));
  trace('agents', { companyId, reviewer, writer, reviewerMode });
  return { companyId, reviewer, writer, planDir, reviewerMode };
}

// ---------------------------------------------------------------- GitHub endpoint
export async function configureGitHubEndpoint(stack, { companyId, reviewer, name = 'Review fixture' }) {
  const { api, sql, signed, until, trace } = stack;
  const endpoint = await api(`/companies/${companyId}/chat-endpoints`, { provider: 'github', assignedAgentId: reviewer, name });
  const { webhookSecret } = await api(`/chat-endpoints/${endpoint.id}/setup-secret`, {});
  if (!webhookSecret) throw Error('setup-secret returned no webhookSecret');
  await signed(endpoint.publicId, 'ping', { zen: 'fixture', hook_id: 1 }, webhookSecret);
  await until('webhook verified', async () => (await sql`select setup->>'webhookVerifiedAt' as v from chat_endpoints where id=${endpoint.id}`)[0]?.v, 30000);
  const privateKey = generateKeyPairSync('rsa', { modulusLength: 2048 }).privateKey.export({ type: 'pkcs8', format: 'pem' }).toString();
  await api(`/chat-endpoints/${endpoint.id}/setup`, { action: 'configure', credentials: { appId: String(fx.APP_ID), privateKey } });
  const resources = await api(`/chat-endpoints/${endpoint.id}/resources`);
  await api(`/chat-endpoints/${endpoint.id}/resources`, { resources: resources.map(r => ({ id: r.id, enabled: true })) }, 'PUT');
  await api(`/chat-endpoints/${endpoint.id}`, { allowGroupChats: true }, 'PATCH');
  const cfg = await api(`/chat-endpoints/${endpoint.id}/github/configuration`);
  await api(`/chat-endpoints/${endpoint.id}/github/configuration`, { expectedRevision: cfg.revision, configuration: { ...cfg.configuration, toolsEnabled: true } }, 'PUT');
  const [ep] = await sql`select status, bot_username, bot_external_id, provider_account_id, setup->>'runtimeGeneration' as gen from chat_endpoints where id=${endpoint.id}`;
  trace('endpoint-configured', { endpointId: endpoint.id, status: ep.status, botUsername: ep.bot_username, botExternalId: ep.bot_external_id, gen: ep.gen,
    resources: resources.map(r => ({ id: r.id, providerResourceId: r.providerResourceId })) });
  if (ep.status !== 'active') { await sql`update chat_endpoints set status='active' where id=${endpoint.id}`; trace('seeded', { what: 'endpoint status active', was: ep.status }); }
  const [principal] = await sql`insert into chat_external_principals (company_id,provider,provider_account_id,external_id,kind,display_name,handle,is_bot)
    values (${companyId},'github',${ep.provider_account_id},${String(fx.PERSON.id)},'user','Octocat',${fx.PERSON.login},false) returning id`;
  await sql`insert into chat_identity_links (company_id,endpoint_id,principal_id,paperclip_user_id,status,confirmed_at)
    values (${companyId},${endpoint.id},${principal.id},'local-board','linked',now())`;
  trace('seeded', { what: 'linked GitHub person', githubUserId: fx.PERSON.id, paperclipUserId: 'local-board' });
  const resource = resources.find(r => String(r.providerResourceId ?? r.metadata?.providerRepositoryId ?? '') === String(fx.REPO.id)) ?? resources[0];
  return { endpointId: endpoint.id, publicId: endpoint.publicId, webhookSecret, resourceId: resource?.id ?? null,
    resourceIds: resources.map(r => r.id), providerAccountId: ep.provider_account_id };
}

// ---------------------------------------------------------------- real git repo and project workspace
const FIXTURE_GIT_ENV = { GIT_AUTHOR_NAME: 'Fixture Writer', GIT_AUTHOR_EMAIL: 'writer@fixture.invalid', GIT_AUTHOR_DATE: '2026-01-01T00:00:00Z',
  GIT_COMMITTER_NAME: 'Fixture Writer', GIT_COMMITTER_EMAIL: 'writer@fixture.invalid', GIT_COMMITTER_DATE: '2026-01-01T00:00:00Z' };
/** A real local git repo for one PR: main = base commit (src/app.js without the change), branch fix-<pr> =
 *  one commit adding line 2, exactly the fixture's PATCH. The fix-<pr> branch is checked out. The fixture's PR
 *  head/base become these real shas. Identity and dates are fixed per command for the two seed commits; shas are
 *  reproducible unless a host commit hook rewrites the message. Afterwards the repo gets a repo-local fixture
 *  identity (its own .git/config only) so the simulated writer can commit from its runner, and an `origin`: a
 *  local bare repo at <dir>/.git/fixture-origin.git with main, fix-<pr> and refs/pull/<pr>/head, so the writer
 *  can verify the live PR head (`git ls-remote origin refs/pull/<pr>/head`, `git fetch origin`) from inside the
 *  runner sandbox. No network remote. */
const gitIn = cwd => (...args) => execFileSync('git', ['-c', 'commit.gpgsign=false', ...args],
  { cwd, env: { ...process.env, ...FIXTURE_GIT_ENV }, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
// The PR's "GitHub side" lives INSIDE the workspace repo's git dir: Paperclip's native runner sandbox grants the
// writer its repo's git metadata roots (--git-dir/--git-common-dir) but nothing else outside the workspace.
const remoteDir = dir => `${dir}/.git/fixture-origin.git`;

export async function seedGitRepo(stack, { pr = fx.PR, dir = `${stack.home}/repos/pr-${pr}` } = {}) {
  const git = gitIn(dir);
  if (existsSync(dir)) throw Error(`seedGitRepo: ${dir} already exists`);
  mkdirSync(`${dir}/src`, { recursive: true });
  git('init', '-q', '-b', 'main');
  writeFileSync(`${dir}/src/app.js`, 'const a = 1;\nmodule.exports = a;\n');
  git('add', 'src/app.js');
  git('commit', '-q', '-m', 'Fixture base');
  const baseSha = git('rev-parse', 'HEAD');
  git('checkout', '-q', '-b', `fix-${pr}`);
  writeFileSync(`${dir}/src/app.js`, 'const a = 1;\nconst b = a / 0;\nmodule.exports = a;\n');
  git('add', 'src/app.js');
  git('commit', '-q', '-m', `Fixture change for PR ${pr}`);
  const headSha = git('rev-parse', 'HEAD');
  const diff = git('diff', '--unified=3', baseSha, headSha, '--', 'src/app.js');
  if (!diff.includes(fx.PATCH.split('\n')[0])) throw Error('seedGitRepo: diff does not match the fixture PATCH hunk');
  // The simulated writer commits here from inside its runner (own HOME, none of this env). Give THIS throwaway
  // fixture repo a repo-local fixture identity in its own .git/config; no host, global or real repository config.
  git('config', '--local', 'user.name', FIXTURE_GIT_ENV.GIT_AUTHOR_NAME);
  git('config', '--local', 'user.email', FIXTURE_GIT_ENV.GIT_AUTHOR_EMAIL);
  git('config', '--local', 'commit.gpgsign', 'false');
  // The PR's "GitHub side", readable by the writer: a local bare repo as `origin` (inside .git, so it is neither in
  // the working tree nor outside the sandbox's git roots), carrying main, fix-<pr> and GitHub's pull ref
  // refs/pull/<pr>/head. It tracks the fixture's PR head (advancePrHead moves both).
  const remote = remoteDir(dir);
  mkdirSync(remote, { recursive: true });
  gitIn(remote)('init', '-q', '--bare', '-b', 'main');
  git('remote', 'add', 'origin', remote);
  git('push', '-q', 'origin', 'main:refs/heads/main', `fix-${pr}:refs/heads/fix-${pr}`, `fix-${pr}:refs/pull/${pr}/head`);
  git('branch', '-q', `--set-upstream-to=origin/fix-${pr}`, `fix-${pr}`);
  fx.setPull({ number: pr, headSha, baseSha });
  stack.trace('seeded', { what: 'git repo', pr, dir, remote, baseSha, headSha, branch: `fix-${pr}` });
  return { dir, remote, baseSha, headSha, branch: `fix-${pr}` };
}

/** Move the PR head on the "GitHub side" only (e.g. a push the writer has not seen): a new commit on top of the
 *  current head in origin (same tree), refs/heads/fix-<pr> and refs/pull/<pr>/head updated, fixture head moved.
 *  The writer's working tree is untouched, so its local head becomes stale. */
export async function advancePrHead(stack, { pr = fx.PR, dir = `${stack.home}/repos/pr-${pr}`, message = `Fixture head advance for PR ${pr}` } = {}) {
  const bare = gitIn(remoteDir(dir));
  const old = bare('rev-parse', `refs/pull/${pr}/head`);
  if (old !== fx.head(pr)) throw Error('advancePrHead: origin and fixture heads differ');
  const tree = bare('rev-parse', `${old}^{tree}`);
  const next = bare('commit-tree', tree, '-p', old, '-m', message);
  bare('update-ref', `refs/heads/fix-${pr}`, next, old);
  bare('update-ref', `refs/pull/${pr}/head`, next, old);
  fx.setPull({ number: pr, headSha: next });
  stack.trace('seeded', { what: 'PR head advanced on origin', pr, from: old, to: next });
  return { headSha: next, previous: old };
}

/** A project whose primary workspace is a local path (e.g. seedGitRepo's dir), via the real create route. */
export async function seedProject(stack, { companyId, cwd, name = 'Fixture project' }) {
  const { api, sql, trace } = stack;
  const project = await api(`/companies/${companyId}/projects`, { name, status: 'in_progress',
    workspace: { name: 'Fixture repo', sourceType: 'local_path', cwd, isPrimary: true } });
  const [workspace] = await sql`select id, cwd, is_primary from project_workspaces where project_id=${project.id} and is_primary order by created_at limit 1`;
  if (!workspace || workspace.cwd !== cwd) throw Error('seedProject: primary local_path workspace not created');
  trace('seeded', { what: 'project', projectId: project.id, workspaceId: workspace.id, cwd });
  return { projectId: project.id, workspaceId: workspace.id };
}

// ---------------------------------------------------------------- writer task + registered PR
// registration:
//   'signed' (default): the writer registers the PR through the real create route
//     (POST /api/issues/:id/work-products) authenticated as itself with a signed agent JWT for an
//     issue-scope run of W on T_w (createLocalAgentJwt with this instance's secret), createdByRunId =
//     that run. The run is seeded `running` for the request, then set `succeeded`.
//   'legacyUnsigned': a direct SQL insert (no route, no signed actor), for the unsigned/legacy case.
// status defaults to 'in_review' (the writer opened the PR and awaits review): an eligible owner status that
// Paperclip's legacy disposition repair skips, so the finished registering run causes no repair wake on T_w.
export async function seedWriterTask(stack, { companyId, writer, pr = fx.PR, identifier = `WRT-${pr}`, status = 'in_review',
  registration = 'signed', projectId = null }) {
  const { api, sql, trace } = stack;
  if (!['signed', 'legacyUnsigned'].includes(registration)) throw Error('registration must be signed|legacyUnsigned');
  if (!fx.head(pr)) fx.setPull({ number: pr, headSha: sha1(`head-${pr}-1`) });
  const url = fx.prUrl(pr);
  // What a real registration carries: the PR's repo/number and its head, base and branch at registration time.
  const metadata = { repo: fx.REPO.full_name, number: pr, headSha: fx.head(pr), baseSha: fx.pull(pr).base.sha, branch: `fix-${pr}` };
  const [tw] = await sql`insert into issues (company_id,project_id,title,identifier,status,assignee_agent_id)
    values (${companyId},${projectId},${'Writer task for PR ' + pr},${identifier},${status},${writer}) returning id`;
  let run, productId;
  if (registration === 'signed') {
    [run] = await sql`insert into heartbeat_runs (company_id,agent_id,issue_id,scope_kind,status,started_at,context_snapshot)
      values (${companyId},${writer},${tw.id},'issue','running',now(),${sql.json({ issueId: tw.id, taskId: tw.id, wakeReason: 'fixture_registration' })}) returning id`;
    const { createLocalAgentJwt } = await import(stack.from('src/agent-auth-jwt.ts'));
    const [agent] = await sql`select adapter_type from agents where id=${writer}`;
    const token = createLocalAgentJwt(writer, companyId, agent.adapter_type, run.id);
    if (!token) throw Error('agent JWT unavailable (PAPERCLIP_AGENT_JWT_SECRET not configured)');
    try {
      const product = await api(`/issues/${tw.id}/work-products`, { type: 'pull_request', provider: 'github', title: `Fixture PR ${pr}`,
        url, status: 'active', createdByRunId: run.id, metadata }, 'POST', { authorization: `Bearer ${token}`, 'x-paperclip-run-id': run.id });
      productId = product.id;
    } finally {
      await sql`update heartbeat_runs set status='succeeded', finished_at=now() where id=${run.id} and status='running'`;
    }
  } else {
    [run] = await sql`insert into heartbeat_runs (company_id,agent_id,issue_id,scope_kind,status,started_at,finished_at)
      values (${companyId},${writer},${tw.id},'issue','succeeded',now(),now()) returning id`;
    [{ id: productId }] = await sql`insert into issue_work_products (company_id,issue_id,type,provider,title,url,status,created_by_run_id,metadata)
      values (${companyId},${tw.id},'pull_request','github',${'Fixture PR ' + pr},${url},'active',${run.id},${sql.json(metadata)}) returning id`;
  }
  const products = await api(`/issues/${tw.id}/work-products`);
  if (products.filter(p => p.url === url && p.createdByRunId === run.id).length !== 1) throw Error('registered work product not readable');
  trace('writer-registered', { pr, tw: tw.id, registeringRun: run.id, workProductId: productId, url, registration, metadata });
  return { tw: tw.id, registeringRun: run.id, workProductId: productId, prUrl: url, pr, registration, metadata };
}

/** Seeded busy writer: a `running` run of W on T_w (no process) until release(). Paperclip sees T_w as busy. */
export async function holdWriterRun(stack, { companyId, writer, tw }) {
  const { sql, trace } = stack;
  const [run] = await sql`insert into heartbeat_runs (company_id,agent_id,issue_id,scope_kind,status,started_at)
    values (${companyId},${writer},${tw},'issue','running',now()) returning id`;
  trace('seeded', { what: 'busy writer run', tw, runId: run.id });
  return { runId: run.id, async release() {
    await sql`update heartbeat_runs set status='succeeded', finished_at=now() where id=${run.id} and status='running'`;
    trace('released', { what: 'busy writer run', tw, runId: run.id });
  } };
}

// ---------------------------------------------------------------- review request and publication
export async function requestReview(stack, { endpointId, publicId, webhookSecret, pr = fx.PR, planDir, plan, attempt }) {
  const { sql, signed, until, trace } = stack;
  // The scripted reviewer reads the head from read_pull_request(metadata); the plan's headSha for this PR
  // is its fallback. Record the current head for this PR (keeping any plan already set for it).
  if (planDir) {
    const current = JSON.parse(readFileSync(planDir + '/review-plan.json', 'utf8'));
    const prPlan = plan ?? current.byPr?.[String(pr)] ?? current.default;
    writeReviewPlan(planDir, { byPr: { ...current.byPr, [String(pr)]: { ...prPlan, headSha: fx.head(pr),
      ...(attempt !== undefined ? { attempt: String(attempt) } : {}) } }, default: current.default });
  }
  const mention = fx.seedComment('issue', { pr, body: `@${fx.SLUG} please review this pull request`, user: fx.PERSON });
  const { status, delivery } = await signed(publicId, 'issue_comment', { action: 'created', issue: fx.issueOfPull(pr), comment: mention,
    repository: fx.REPO, installation: { id: fx.INSTALL }, sender: fx.PERSON, organization: fx.OWNER }, webhookSecret);
  if (![200, 202].includes(status)) throw Error('mention webhook returned ' + status);
  const tr = await until(`reviewer task for PR ${pr}`, async () => (await sql`select issue_id from chat_conversations
    where endpoint_id=${endpointId} and issue_id is not null and external_thread_id ~ ${`^github:[^:]+:(issue:)?${pr}$`}
    order by created_at limit 1`)[0]?.issue_id, 60000);
  trace('reviewer-task', { pr, tr, mentionId: mention.id, delivery });
  return { tr, mentionId: mention.id, delivery };
}

export async function awaitPublishedAssessment(stack, { companyId, endpointId, pr = fx.PR, timeoutMs = 180000, after = new Date(0) }) {
  const { sql, until, trace } = stack;
  const action = await until(`assessment processed for PR ${pr}`, async () => (await sql`select a.id, a.payload->>'reviewId' as review_id
    from chat_actions a join chat_github_reviews r on r.id::text = a.payload->>'reviewId'
    where a.endpoint_id=${endpointId} and a.kind='github_review_publication' and a.payload->>'operation'='assessment'
      and a.status='processed' and r.pull_number=${pr} and a.updated_at >= ${after} order by a.updated_at desc limit 1`)[0], timeoutMs, 1000);
  const [review] = await sql`select id, issue_id, run_id, head_sha, state, conclusion, check_id, check_url,
    assessment->>'score' as score, assessment->>'complete' as complete from chat_github_reviews where id=${action.review_id}`;
  const [published] = await sql`select id, entity_id, created_at from activity_log where company_id=${companyId}
    and action='chat_github.published' and details->>'actionId'=${action.id}`;
  const check = fx.checks.get(Number(review.check_id));
  const out = { assessmentActionId: action.id, reviewId: review.id, tr: review.issue_id, reviewerRun: review.run_id, headSha: review.head_sha,
    reviewState: review.state, complete: review.complete === 'true', score: review.score === null ? null : Number(review.score),
    conclusion: review.conclusion, checkId: review.check_id, checkUrl: review.check_url, checkConclusion: check?.conclusion ?? null,
    publishedActivityId: published?.id ?? null, publishedOn: published?.entity_id ?? null, publishedAt: published?.created_at ?? null };
  trace('published', out);
  return out;
}

/** Scripted path: write a failing plan for this PR, request the review, wait for its publication. */
/** Scripted path: plan this PR's review (attempt raises it for a further real review on the same task), request it,
 *  and wait for its publication. submitReview is the same with any plan (success, incomplete, other findings). */
export async function submitReview(stack, { companyId, endpointId, publicId, webhookSecret, planDir, pr = fx.PR, plan = FAILING_PLAN, attempt, timeoutMs }) {
  const after = new Date();
  const { tr } = await requestReview(stack, { endpointId, publicId, webhookSecret, pr, planDir, plan, attempt });
  const published = await awaitPublishedAssessment(stack, { companyId, endpointId, pr, timeoutMs, after });
  if (published.tr !== tr) throw Error('published assessment belongs to another reviewer task');
  return published;
}
export const submitFailingReview = (stack, opts) => submitReview(stack, { ...opts, plan: opts.plan ?? FAILING_PLAN });

// ---------------------------------------------------------------- observation
export async function settle(stack, { companyId, endpointId, timeoutMs = 120000 }) {
  const { sql, until, trace, quiet } = stack;
  await until('settled', async () => {
    const live = await sql`select id from heartbeat_runs where company_id=${companyId} and status in ('queued','running')`;
    const open = await sql`select id from chat_actions where endpoint_id=${endpointId} and (status in ('received','processing')
      or (status='failed' and result->>'retryable'='true'))`;
    return live.length === 0 && open.length === 0;
  }, timeoutMs, 500);
  try { await until('delivery idle', async () => quiet(), 30000, 250); } catch { trace('not-quiet', { note: 'idleWorkSnapshot().active stayed > 0 for 30 s' }); }
}

export async function snapshot(stack, { companyId, endpointId }, label = 'snapshot') {
  const { sql, trace } = stack;
  const s = {
    wakes: await sql`select w.id, w.agent_id, w.payload->>'issueId' as issue, w.reason, w.source, w.status, w.run_id, w.idempotency_key, w.created_at
      from agent_wakeup_requests w where w.company_id=${companyId} order by w.created_at`,
    runs: await sql`select r.id, r.agent_id, coalesce(r.issue_id, r.native_issue_id,
        case when r.context_snapshot->>'issueId' ~ '^[0-9a-fA-F-]{36}$' then (r.context_snapshot->>'issueId')::uuid end) as issue,
      r.status, r.context_snapshot->>'wakeReason' as wake_reason, r.context_snapshot->>'source' as source, r.created_at, r.finished_at
      from heartbeat_runs r where r.company_id=${companyId} order by r.created_at`,
    actions: (await sql`select id, kind, status, payload->>'operation' as operation, payload->>'reviewId' as review_id, left(result::text,300) as result, created_at
      from chat_actions where endpoint_id=${endpointId} order by created_at`),
    published: await sql`select id, entity_id, run_id, details, created_at from activity_log where company_id=${companyId} and action='chat_github.published' order by created_at`,
    githubRequests: fx.requestLog().length,
  };
  trace('snapshot', { label, ...s });
  return s;
}

/** Paperclip's own recovery wakes/runs are reported separately, never hidden. Named reasons seen on the writer task:
 *  issue_disposition_repair (legacy disposition repair of a todo|in_progress task) and issue_review_path_lost
 *  (an in_review task with no live review path, e.g. right after a comment); plus recovery/watchdog/stranded sources. */
export const RECOVERY_REASONS = Object.freeze(['issue_disposition_repair', 'issue_review_path_lost']);
export const isIndependentRecovery = x => RECOVERY_REASONS.includes(x.reason ?? x.wake_reason)
  || /disposition_repair|review_path_lost|recovery|watchdog|stranded/i.test(`${x.reason ?? x.wake_reason ?? ''} ${x.source ?? ''} ${x.idempotency_key ?? ''}`);
export { nowIso };
