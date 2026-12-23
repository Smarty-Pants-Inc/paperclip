#!/usr/bin/env node
// Real-server proof: a primary agent reads the primary agent list and messages a person's primary agent by person.
//
// It drives a running Paperclip server through its HTTP API only, with real agent API keys and a real running run.
// Use a throwaway instance: it creates a TEST company with made-up people and writes only there. The people are
// inserted straight into the instance's database, as the fork's browser tests do (tests/e2e/admin-sets-primary.fork.journey.ts).
//
// Start a throwaway local server from this checkout, then run the proof from the repository root:
//   PAPERCLIP_LOCAL_OPERATOR_CREDENTIAL=off PAPERCLIP_HOME=$(mktemp -d) PAPERCLIP_INSTANCE_ID=proof PORT=3199 \
//     SERVE_UI=false PAPERCLIP_MIGRATION_AUTO_APPLY=true pnpm --filter @paperclipai/server dev
//   node scripts/prove-primary-agent-peer-directory.mjs http://127.0.0.1:3199 postgres://paperclip:paperclip@127.0.0.1:<pg port>/paperclip <label>
// The embedded database port is printed at startup ("Database ... (pg:<port>)").
// Each step prints one JSON line. The process exits 1 when a step does not answer as the change expects; on a
// commit without the change the same steps show the old answers (403 for the list, 404 for the message route).
// No answer that the sender gets may name a receiving agent or a chat: every answer is checked for both.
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
// A setup step that fails names the step and the HTTP status only: no response body, id or key reaches the output.
const must = (r, what) => { if (r.status >= 300) throw new Error(`${what}: HTTP ${r.status}`); return r.body; };
const check = (ok, what) => { if (!ok) failures.push(what); };
// The output holds only this script's own words, HTTP statuses, counts and yes/no checks: no field of a response
// or of a database row is printed, apart from the server's commit when it is a commit hash.

async function person(companyId, id, name) {
  await sql`insert into "user" (id, name, email, email_verified, created_at, updated_at)
    values (${id}, ${name}, ${`${id}@example.test`}, true, now(), now()) on conflict do nothing`;
  await sql`insert into company_memberships (company_id, principal_type, principal_id, status, membership_role)
    values (${companyId}, 'user', ${id}, 'active', 'member')`;
}

try {
  const health = must(await api("GET", "/health"), "health");
  log("server", { label, commit: /^[0-9a-f]{7,40}$/.test(String(health.commit)) ? health.commit : "unknown" });

  const company = must(await api("POST", "/companies", { body: { name: `TEST Directory Co ${label}` } }), "create company");
  const companyId = company.id;
  for (const [id, name] of [["test-ann", "Ann Test"], ["test-bea", "Bea Test"], ["test-cy", "Cy Test"]]) await person(companyId, id, name);

  // Ann's primary agent runs a real process (it sleeps) so that it has a running run; the others never start one.
  const quiet = { heartbeat: { enabled: false, wakeOnDemand: false } };
  const hire = async (inCompany, name, runtimeConfig, seconds) => must(await api("POST", `/companies/${inCompany}/agents`, { body: {
    name, adapterType: "process", adapterConfig: { command: "sleep", args: [seconds] }, runtimeConfig } }), `create ${name}`);
  // The signed-in board's own first agent becomes its primary agent; the made-up people get the next ones.
  await hire(companyId, "Board-main", quiet, "1");
  // Bea's primary agents run too (a short process), so a message's wake is shown to start a run.
  const awake = { heartbeat: { enabled: false, wakeOnDemand: true } };
  const ann = await hire(companyId, "Ann-main", awake, "300");
  const bea = await hire(companyId, "Bea-main", awake, "1");
  const beaNew = await hire(companyId, "Bea-new", awake, "1");
  const worker = await hire(companyId, "Ann-worker", quiet, "1");
  const names = new Map([[ann.id, "Ann-main"], [bea.id, "Bea-main"], [beaNew.id, "Bea-new"], [worker.id, "Ann-worker"]]);
  const named = (id) => names.get(id) ?? "another";
  for (const [userId, agent] of [["test-ann", ann], ["test-bea", bea]]) {
    const set = await api("PUT", `/companies/${companyId}/primary-agents/${userId}`, { body: { primaryAgentId: agent.id } });
    log("set primary agent", { userId, agent: named(agent.id), status: set.status });
  }

  // A real run of Ann's primary agent: give it a task and wait for the run to be running (one deadline).
  must(await api("POST", `/companies/${companyId}/issues`, { body: { title: "Plan the launch review", assigneeAgentId: ann.id, status: "todo" } }), "create task");
  let run = null;
  const deadline = Date.now() + 120_000;
  while (!run && Date.now() < deadline) {
    [run] = await sql`select id from heartbeat_runs where company_id = ${companyId} and agent_id = ${ann.id} and status = 'running' limit 1`;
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
  const exactList = a.status === 200 && JSON.stringify(a.body) === JSON.stringify([{ userId: "test-bea", userName: "Bea Test", agentId: bea.id, conversationIssueId: null }]);
  log("A primary agent reads the list", { status: a.status, entries: Array.isArray(a.body) ? a.body.length : null,
    exactlyBeaAndHerPrimaryAgentWithNoChatId: exactList });
  expectStatus("list as a primary agent", a.status, 200);
  if (a.status === 200) check(exactList, "the list is exactly Bea and her primary agent, with no chat id while she has no chat");
  const b = await list(workerKey);
  log("A worker reads the list", { status: b.status });
  expectStatus("list as a worker", b.status, 403);

  const c = await send(annKey, run.id, "test-bea", "review-moved", message);
  log("A primary agent messages Bea by person", { status: c.status, namesAgent: JSON.stringify(c.body).includes(bea.id) });
  expectStatus("message", c.status, 201);
  if (c.status === 201) check(!JSON.stringify(c.body).includes(bea.id), "the answer names no agent");
  const d = await send(workerKey, undefined, "test-bea", "worker-try", message);
  log("A worker messages Bea by person", { status: d.status });
  expectStatus("message as a worker", d.status, 403);
  const e = await send(annKey, run.id, "test-cy", "no-primary", message);
  log("A message to a person with no primary agent", { status: e.status });
  expectStatus("message to a person with none", e.status, 404);
  const f = await send(annKey, run.id, "test-bea", "review-moved", message);
  const same = (r) => Boolean(c.body?.commentId) && r.body?.commentId === c.body.commentId;
  log("The same message sent again", { status: f.status, sameComment: same(f), replayed: f.body?.replayed === true });
  expectStatus("retry", f.status, 200);
  if (f.status === 200) check(same(f) && f.body.replayed === true, "a retry returns the first receipt");

  // Bea gets a new primary agent; a retry of the first message is still the first message.
  const moved = await api("PUT", `/companies/${companyId}/primary-agents/test-bea`, { body: { primaryAgentId: beaNew.id } });
  log("Bea's primary agent is changed", { status: moved.status });
  const g = await send(annKey, run.id, "test-bea", "review-moved", message);
  log("The first message sent again after the change", { status: g.status, sameComment: same(g), replayed: g.body?.replayed === true });
  expectStatus("retry after the change", g.status, 200);
  if (g.status === 200) check(same(g) && g.body.replayed === true, "a retry after the change returns the first receipt");
  // Two keys with the same text are two messages; a retry of the second wakes nothing.
  const h1 = await send(annKey, run.id, "test-bea", "room-one", "The room is booked.");
  const h2 = await send(annKey, run.id, "test-bea", "room-two", "The room is booked.");
  const h3 = await send(annKey, run.id, "test-bea", "room-two", "The room is booked.");
  const distinct = Boolean(h1.body?.commentId && h2.body?.commentId) && h1.body.commentId !== h2.body.commentId;
  const retrySame = Boolean(h2.body?.commentId) && h3.body?.commentId === h2.body.commentId && h3.body?.replayed === true;
  log("Two keys with the same text, then the second again", { statuses: [h1.status, h2.status, h3.status], distinct, retrySame });
  expectStatus("first key", h1.status, 201); expectStatus("second key", h2.status, 201); expectStatus("second key again", h3.status, 200);
  if (h3.status === 200) { check(distinct, "two keys are two messages"); check(retrySame, "the second key's retry returns its own receipt"); }

  // Another company's primary agent is refused this company's list and messages.
  const other = must(await api("POST", "/companies", { body: { name: `TEST Other Co ${label}` } }), "create other company");
  await hire(other.id, "Other-board-main", quiet, "1");
  await person(other.id, "test-cy", "Cy Test");
  const oz = await hire(other.id, "Oz-main", quiet, "1");
  must(await api("PUT", `/companies/${other.id}/primary-agents/test-cy`, { body: { primaryAgentId: oz.id } }), "set Oz-main");
  const ozKey = await key(oz);
  const i = await list(ozKey);
  const j = await send(ozKey, undefined, "test-bea", "from-outside", message);
  log("Another company's primary agent", { list: i.status, message: j.status });
  expectStatus("other company's list", i.status, 403); expectStatus("other company's message", j.status, 403);

  // What the receiving agents have, read back from the database. Only counts and yes/no checks are printed.
  const received = async (agentId, texts) => {
    const chats = await sql`select id from issues where company_id = ${companyId} and conversation_agent_id = ${agentId} and conversation_user_id = 'test-bea'`;
    const comments = chats.length ? await sql`select id, author_agent_id, body from issue_comments where company_id = ${companyId} and issue_id = ${chats[0].id} order by created_at` : [];
    const wakes = await sql`select requested_by_actor_id from agent_wakeup_requests where company_id = ${companyId} and agent_id = ${agentId}`;
    // The receiving agent's runs for its person's chat that have started (a start time is set): a queued run does
    // not count. One deadline.
    let started = [];
    const runsDeadline = Date.now() + 60_000;
    while (chats.length && wakes.length && started.length === 0 && Date.now() < runsDeadline) {
      started = await sql`select id from heartbeat_runs where company_id = ${companyId} and agent_id = ${agentId}
        and context_snapshot->>'issueId' = ${chats[0].id} and started_at is not null`;
      if (started.length === 0) await new Promise((resolve) => setTimeout(resolve, 1000));
    }
    return { chats: chats.length, repliesNamedChat: chats.some((chat) => [a, c, f, g, h1, h2, h3].some((r) => JSON.stringify(r.body).includes(chat.id))),
      commentIds: comments.map((row) => row.id),
      messages: comments.length, fromAnnWithTheSentText: comments.length === texts.length && comments.every((row, n) => row.author_agent_id === ann.id && row.body === texts[n]),
      wakes: wakes.length, wakesByAnn: wakes.every((row) => row.requested_by_actor_id === ann.id), startedRuns: started.length };
  };
  const beaMain = await received(bea.id, [message]), beaNewGot = await received(beaNew.id, ["The room is booked.", "The room is booked."]);
  // The receipts name the comments that hold the messages: the first message's in Bea-main's chat, the two keys' in Bea-new's.
  const mainReceipt = Boolean(c.body?.commentId) && beaMain.commentIds.length === 1 && c.body.commentId === beaMain.commentIds[0];
  const newReceipts = beaNewGot.commentIds.length === 2 && h1.body?.commentId === beaNewGot.commentIds[0] && h2.body?.commentId === beaNewGot.commentIds[1];
  const shown = ({ commentIds, ...rest }) => rest;
  log("Bea-main received", { ...shown(beaMain), receiptNamesThisComment: mainReceipt });
  log("Bea-new received", { ...shown(beaNewGot), receiptsNameTheseComments: newReceipts });
  if (c.status === 201) {
    check(beaMain.chats === 1 && beaMain.messages === 1 && beaMain.fromAnnWithTheSentText, "Bea-main: 1 chat with Ann-main's message");
    check(mainReceipt, "the first receipt names the comment in Bea-main's chat");
    check(beaMain.wakes === 1 && beaMain.wakesByAnn && beaMain.startedRuns >= 1, "Bea-main: 1 wake by Ann-main that started a run");
    check(beaNewGot.chats === 1 && beaNewGot.messages === 2 && beaNewGot.fromAnnWithTheSentText, "Bea-new: 1 chat with Ann-main's 2 messages");
    check(newReceipts, "the two keys' receipts name the two comments in Bea-new's chat");
    check(beaNewGot.wakes === 2 && beaNewGot.wakesByAnn && beaNewGot.startedRuns >= 1, "Bea-new: 2 wakes by Ann-main that started a run");
  }
  check(!beaMain.repliesNamedChat && !beaNewGot.repliesNamedChat, "no answer names a chat");
  check([c, f, g, h1, h2, h3].every((r) => ![bea.id, beaNew.id].some((id) => JSON.stringify(r.body ?? null).includes(id))), "no answer names a receiving agent");
} catch (error) {
  // Only this script's own step messages are printed; any other error by its kind alone.
  failures.push(error instanceof Error && /^[A-Za-z ',-]+(: HTTP \d{3})?$/.test(error.message) ? error.message : `error: ${error?.name ?? "unknown"}`);
} finally {
  await sql.end();
}
log("result", { label, pass: failures.length === 0, failures });
process.exitCode = failures.length === 0 ? 0 : 1;
