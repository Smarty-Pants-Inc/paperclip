#!/usr/bin/env node
// Real-server proof: a primary agent reads the primary agent list and messages a person's primary agent by person.
//
// It drives a running Paperclip server through its HTTP API only, with real agent API keys and a real running run.
// Use a throwaway instance: it creates a TEST company with made-up people and writes only there. The people are
// inserted straight into the instance's database, as the fork's browser tests do (tests/e2e/admin-sets-primary.fork.spec.ts).
//
// Start a throwaway local server from this checkout, then run the proof from the repository root:
//   PAPERCLIP_LOCAL_OPERATOR_CREDENTIAL=off PAPERCLIP_HOME=$(mktemp -d) PAPERCLIP_INSTANCE_ID=proof PORT=3199 \
//     SERVE_UI=false PAPERCLIP_MIGRATION_AUTO_APPLY=true pnpm --filter @paperclipai/server dev
//   node scripts/prove-primary-agent-peer-directory.mjs http://127.0.0.1:3199 postgres://paperclip:paperclip@127.0.0.1:<pg port>/paperclip <label>
// The embedded database port is printed at startup ("Database ... (pg:<port>)").
// Each step prints one JSON line. The process exits 1 when a step does not answer as the change expects; on a
// commit without the change the same steps show the old answers (403 for the list, 404 for the message route).
import { createRequire } from "node:module";
import path from "node:path";

const [baseUrl, pgUrl, label = "run"] = process.argv.slice(2);
if (!baseUrl || !pgUrl) {
  console.error("usage: node scripts/prove-primary-agent-peer-directory.mjs <baseUrl> <postgresUrl> [label]");
  process.exit(2);
}
const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
const sql = postgres(pgUrl, { max: 1 });
const failures = [];
const log = (step, value) => console.log(JSON.stringify({ step, ...value }));
const expectStatus = (step, actual, expected) => { if (actual !== expected) failures.push(`${step}: ${actual}, expected ${expected}`); };

async function api(method, route, { body, token, runId } = {}) {
  const headers = { "content-type": "application/json" };
  if (token) headers.authorization = `Bearer ${token}`;
  if (runId) headers["x-paperclip-run-id"] = runId;
  const res = await fetch(`${baseUrl}/api${route}`, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });
  const text = await res.text();
  let json; try { json = JSON.parse(text); } catch { json = text.slice(0, 300); }
  return { status: res.status, body: json };
}
const must = (r, what) => { if (r.status >= 300) throw new Error(`${what}: ${r.status} ${JSON.stringify(r.body).slice(0, 400)}`); return r.body; };
// Error bodies are shortened to their message: no remediation text, ids or keys.
const short = (r) => (r.body && typeof r.body === "object" && !Array.isArray(r.body) && "error" in r.body ? { error: r.body.error } : r.body);

async function person(companyId, id, name) {
  await sql`insert into "user" (id, name, email, email_verified, created_at, updated_at)
    values (${id}, ${name}, ${`${id}@example.test`}, true, now(), now()) on conflict do nothing`;
  await sql`insert into company_memberships (company_id, principal_type, principal_id, status, membership_role)
    values (${companyId}, 'user', ${id}, 'active', 'member')`;
}

try {
  const health = must(await api("GET", "/health"), "health");
  log("server", { label, commit: health.commit, deploymentMode: health.deploymentMode });

  const company = must(await api("POST", "/companies", { body: { name: `TEST Directory Co ${label}` } }), "create company");
  const companyId = company.id;
  for (const [id, name] of [["test-ann", "Ann Test"], ["test-bea", "Bea Test"], ["test-cy", "Cy Test"]]) await person(companyId, id, name);

  // Ann's primary agent runs a real process (it sleeps) so that it has a running run; the others never start one.
  const quiet = { heartbeat: { enabled: false, wakeOnDemand: false } };
  const hire = async (inCompany, name, runtimeConfig, seconds) => must(await api("POST", `/companies/${inCompany}/agents`, { body: {
    name, adapterType: "process", adapterConfig: { command: "sleep", args: [seconds] }, runtimeConfig } }), `create ${name}`);
  // The signed-in board's own first agent becomes its primary agent; the made-up people get the next ones.
  await hire(companyId, "Board-main", quiet, "1");
  const ann = await hire(companyId, "Ann-main", { heartbeat: { enabled: false, wakeOnDemand: true } }, "300");
  const bea = await hire(companyId, "Bea-main", quiet, "1");
  const beaNew = await hire(companyId, "Bea-new", quiet, "1");
  const worker = await hire(companyId, "Ann-worker", quiet, "1");
  const names = new Map([[ann.id, "Ann-main"], [bea.id, "Bea-main"], [beaNew.id, "Bea-new"], [worker.id, "Ann-worker"]]);
  const named = (id) => names.get(id) ?? id;
  for (const [userId, agent] of [["test-ann", ann], ["test-bea", bea]]) {
    const set = await api("PUT", `/companies/${companyId}/primary-agents/${userId}`, { body: { primaryAgentId: agent.id } });
    log("set primary agent", { userId, agent: agent.name, status: set.status });
  }

  // A real run of Ann's primary agent: give it a task and wait for the run to be running (one deadline).
  must(await api("POST", `/companies/${companyId}/issues`, { body: { title: "Plan the launch review", assigneeAgentId: ann.id, status: "todo" } }), "create task");
  let run = null;
  const deadline = Date.now() + 120_000;
  while (!run && Date.now() < deadline) {
    [run] = await sql`select id from heartbeat_runs where agent_id = ${ann.id} and status = 'running' limit 1`;
    if (!run) await new Promise((resolve) => setTimeout(resolve, 1000));
  }
  if (!run) throw new Error("Ann-main's run did not start");
  log("run", { agent: "Ann-main", status: "running" });

  const key = async (agent) => must(await api("POST", `/agents/${agent.id}/keys`, { body: { name: "proof" } }), `key ${agent.name}`).token;
  const annKey = await key(ann), workerKey = await key(worker);
  const list = (token, runId, inCompany = companyId) => api("GET", `/companies/${inCompany}/primary-agents`, { token, runId });
  const send = (token, runId, userId, idempotencyKey, text, inCompany = companyId) =>
    api("POST", `/companies/${inCompany}/primary-agents/${userId}/messages`, { token, runId, body: { body: text, idempotencyKey } });
  const message = "The launch review moved to Thursday. Please tell Bea before her planning session.";

  const a = await list(annKey, run.id);
  log("A primary agent reads the list", { status: a.status,
    body: Array.isArray(a.body) ? a.body.map((e) => ({ userId: e.userId, userName: e.userName, agent: named(e.agentId) })) : short(a) });
  expectStatus("list as a primary agent", a.status, 200);
  const b = await list(workerKey);
  log("A worker reads the list", { status: b.status, body: short(b) });
  expectStatus("list as a worker", b.status, 403);

  const c = await send(annKey, run.id, "test-bea", "review-moved", message);
  log("A primary agent messages Bea by person", { status: c.status, body: short(c), namesAgentOrChat: JSON.stringify(c.body).includes(bea.id) });
  expectStatus("message", c.status, 201);
  const d = await send(workerKey, undefined, "test-bea", "worker-try", message);
  log("A worker messages Bea by person", { status: d.status, body: short(d) });
  expectStatus("message as a worker", d.status, 403);
  const e = await send(annKey, run.id, "test-cy", "no-primary", message);
  log("A message to a person with no primary agent", { status: e.status, body: short(e) });
  expectStatus("message to a person with none", e.status, 404);
  const f = await send(annKey, run.id, "test-bea", "review-moved", message);
  log("The same message sent again", { status: f.status, body: short(f), sameComment: f.body?.commentId === c.body?.commentId });
  expectStatus("retry", f.status, 200);

  // Bea gets a new primary agent; a retry of the first message is still the first message.
  const moved = await api("PUT", `/companies/${companyId}/primary-agents/test-bea`, { body: { primaryAgentId: beaNew.id } });
  log("Bea's primary agent is changed", { status: moved.status });
  const g = await send(annKey, run.id, "test-bea", "review-moved", message);
  log("The first message sent again after the change", { status: g.status, body: short(g), sameComment: g.body?.commentId === c.body?.commentId });
  expectStatus("retry after the change", g.status, 200);
  // Two keys with the same text are two messages; a retry of the second wakes nothing.
  const h1 = await send(annKey, run.id, "test-bea", "room-one", "The room is booked.");
  const h2 = await send(annKey, run.id, "test-bea", "room-two", "The room is booked.");
  const h3 = await send(annKey, run.id, "test-bea", "room-two", "The room is booked.");
  log("Two keys with the same text, then the second again", { statuses: [h1.status, h2.status, h3.status],
    distinct: h1.body?.commentId !== h2.body?.commentId, retrySame: h3.body?.commentId === h2.body?.commentId });
  expectStatus("first key", h1.status, 201); expectStatus("second key", h2.status, 201); expectStatus("second key again", h3.status, 200);

  // Another company's primary agent is refused this company's list and messages.
  const other = must(await api("POST", "/companies", { body: { name: `TEST Other Co ${label}` } }), "create other company");
  await hire(other.id, "Other-board-main", quiet, "1");
  await person(other.id, "test-cy", "Cy Test");
  const oz = await hire(other.id, "Oz-main", quiet, "1");
  must(await api("PUT", `/companies/${other.id}/primary-agents/test-cy`, { body: { primaryAgentId: oz.id } }), "set Oz-main");
  const ozKey = await key(oz);
  const i = await list(ozKey);
  const j = await send(ozKey, undefined, "test-bea", "from-outside", message);
  log("Another company's primary agent", { list: i.status, message: j.status, body: short(i) });
  expectStatus("other company's list", i.status, 403); expectStatus("other company's message", j.status, 403);

  // What the receiving agents have, read back from the database.
  const received = async (agentId) => {
    const chats = await sql`select id from issues where company_id = ${companyId} and conversation_agent_id = ${agentId} and conversation_user_id = 'test-bea'`;
    const comments = chats.length ? await sql`select author_agent_id, body from issue_comments where issue_id = ${chats[0].id} order by created_at` : [];
    const wakes = await sql`select reason, requested_by_actor_id from agent_wakeup_requests where company_id = ${companyId} and agent_id = ${agentId}`;
    return { chats: chats.length, repliesNamedChat: chats.some((chat) => [c, f, g, h1, h2, h3].some((r) => JSON.stringify(r.body).includes(chat.id))),
      messages: comments.map((row) => ({ from: named(row.author_agent_id), body: row.body })),
      wakes: wakes.map((row) => ({ reason: row.reason, by: named(row.requested_by_actor_id) })) };
  };
  const beaMain = await received(bea.id), beaNewGot = await received(beaNew.id);
  log("Bea-main received", beaMain);
  log("Bea-new received", beaNewGot);
  if (c.status === 201 && (beaMain.messages.length !== 1 || beaMain.wakes.length !== 1)) failures.push("Bea-main: expected 1 message and 1 wake");
  if (c.status === 201 && (beaNewGot.messages.length !== 2 || beaNewGot.wakes.length !== 2)) failures.push("Bea-new: expected 2 messages and 2 wakes");
  if (beaMain.repliesNamedChat || beaNewGot.repliesNamedChat) failures.push("a reply named a chat");
} catch (error) {
  failures.push(error instanceof Error ? error.message : String(error));
} finally {
  await sql.end();
}
log("result", { label, pass: failures.length === 0, failures });
process.exitCode = failures.length === 0 ? 0 : 1;
