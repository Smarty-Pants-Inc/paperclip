import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect } from "@playwright/test";
import { BASE, PROXY, Person, approve, at, call, openRequest, request, targets, type Json } from "./own-computer-people";
import { OwnComputerWorker } from "./own-computer-worker";

// Who counts as the person who started a piece of work on their own computer. Each case has both halves:
// what somebody else does starts nothing there, and what its owner does still arrives.
let admin: Person;
test.beforeAll(async () => {
  // A failed case starts a new worker process. The server and its admin are still the same.
  const kept = path.join(process.env.PAPERCLIP_E2E_OWN_COMPUTER_HOME!, "admin-session");
  if (fs.existsSync(kept)) { admin = new Person(fs.readFileSync(kept, "utf8")); return; }
  admin = await Person.signUp("Admin");
  await admin.ok("POST", "/bootstrap/claim", {});
  await admin.ok("PATCH", "/instance/settings/experimental", { enableNativeRunner: true, enableOwnComputer: true, enableManagedSandboxOnly: false });
  fs.writeFileSync(kept, admin.cookie, { mode: 0o600 });
});

const joins = async (name: string, company: Json, humanRole = "admin") => {
  const person = await Person.signUp(name), invite = await admin.ok("POST", `/companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole });
  await person.ok("POST", `/invites/${new URL(invite.inviteUrl, BASE).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  return person;
};
const idOf = async (person: Person) => (await person.ok("GET", "/auth/get-session")).user.id as string;

/** An organization with Anna, whose own computer is connected and works, and her teammate Bob. */
async function bakery() {
  const company = await admin.ok("POST", "/companies", { name: "Bakery" }), anna = await joins("Anna", company), bob = await joins("Bob", company);
  const challenge = await request("Anna's MacBook", company.id);
  expect((await approve(anna, challenge, (await targets(anna, challenge))[0]!)).status).toBe(200);
  const { agentId, bindingId } = (await call(at(challenge))).json;
  const worker = new OwnComputerWorker(BASE, PROXY, challenge.boardApiToken, bindingId).start();
  await expect.poll(async () => (await anna.ok("GET", `/companies/${company.id}/agents/${agentId}/muse-binding`)).binding?.status, { timeout: 60_000 }).toBe("ready");
  const task = async (who: Person, over: Json = {}) => (await who.ok("POST", `/companies/${company.id}/issues`, { title: `Bread ${randomUUID().slice(0, 6)}`, description: "Bake",
    assigneeAgentId: agentId, status: "todo", ...over })).id as string;
  const times = (id: string) => worker.facts.filter(fact => fact.taskId === id).length;
  const done = (id: string) => expect.poll(async () => (await anna.ok("GET", `/issues/${id}`)).status, { timeout: 90_000 }).toBe("done");
  /** The server has had enough time for all it does by itself, and the computer still works: Anna's next task arrives. */
  const stillNothing = async (id: string, before: number, why: string) => {
    for (const end = Date.now() + 75_000; Date.now() < end && times(id) === before;) await new Promise(resolve => setTimeout(resolve, 1_000));
    expect(times(id), why).toBe(before);
    await done(await task(anna));
    expect(times(id), why).toBe(before);
  };
  return { company, anna, bob, agentId, worker, task, times, done, stillNothing };
}

/** An agent that runs on the server. In each of its turns it makes these requests with its own key, as an AI does with its tools. */
const asks = (...steps: Array<{ method: string; path: string; body: Json }>) => ({ adapterType: "process", adapterConfig: { command: process.execPath, graceSec: 1, args: ["-e", `(async () => {
  for (const { method, path, body } of ${JSON.stringify(steps)}) {
    const answer = await fetch(${JSON.stringify(BASE)} + "/api" + path, { method,
      headers: { ...${JSON.stringify(PROXY)}, authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json", "x-paperclip-run-id": process.env.PAPERCLIP_RUN_ID },
      body: JSON.stringify(body).replaceAll("MYSELF", process.env.PAPERCLIP_AGENT_ID) });
    console.log(answer.status, (await answer.text()).slice(0, 300));
  } })()`] } });
const handsOn = (companyId: string, to: string) => asks({ method: "POST", path: `/companies/${companyId}/issues`, body: { title: "Handed on by MYSELF", description: "Bake", assigneeAgentId: to, status: "todo" } });
const handedOn = async (who: Person, companyId: string, by: string) => ((await who.ok("GET", `/companies/${companyId}/issues`)) as unknown as Json[])
  .filter(issue => issue.title === `Handed on by ${by}`).map(issue => issue.id as string);

// "The server itself asks for nobody. It may only carry on what the owner last started." Whoever moved the task since then
// was the last to ask for it, a person or an agent, also when that step was refused.
for (const who of ["a teammate", "a teammate's agent"] as const) test(`a task that she put aside doesn't start because ${who} made it wait for another one that got done`, async () => {
  const { company, anna, bob, worker, task, times, done, stillNothing } = await bakery();
  try {
    const aside = await task(anna);
    await done(aside);
    await anna.ok("PATCH", `/issues/${aside}`, { status: "backlog" });
    const his = (await bob.ok("POST", `/companies/${company.id}/issues`, { title: "Bob's own", status: "backlog" })).id as string;
    const step = { status: "blocked", blockedByIssueIds: [his] };
    if (who === "a teammate") await bob.ok("PATCH", `/issues/${aside}`, step);
    else {
      // Everybody's first agent is their main one. The second one here is an ordinary agent, and Bob gives it something to do.
      await bob.ok("POST", `/companies/${company.id}/agents`, { name: "Bob's first", role: "general", adapterType: "process", adapterConfig: { command: "true" } });
      const agent = (await bob.ok("POST", `/companies/${company.id}/agents`, { name: "Bob's second", role: "general", ...asks({ method: "PATCH", path: `/issues/${aside}`, body: step }, { method: "PATCH", path: `/issues/${his}`, body: { status: "done" } }) })).id as string;
      await expect.poll(async () => (await admin.ok("GET", `/agents/${agent}`)).status, { timeout: 60_000 }).toBe("idle");
      await task(bob, { assigneeAgentId: agent });
    }
    if (who === "a teammate") await bob.ok("PATCH", `/issues/${his}`, { status: "done" });
    await expect.poll(async () => (await bob.ok("GET", `/issues/${his}`)).status, { timeout: 90_000 }).toBe("done");
    await stillNothing(aside, 1, "it wasn't Anna who moved it");

    await anna.ok("PATCH", `/issues/${aside}`, { status: "backlog", blockedByIssueIds: [] });
    await anna.ok("PATCH", `/issues/${aside}`, { status: "todo" });
    await expect.poll(() => times(aside), { timeout: 90_000 }).toBe(2);
  } finally { await worker.stop(); }
});

test("a timer that a teammate sets on her task starts nothing; her own does", async () => {
  const { anna, bob, worker, task, times, done, stillNothing } = await bakery();
  try {
    const waiting = await task(anna);
    await done(waiting);
    await anna.ok("PATCH", `/issues/${waiting}`, { status: "in_review" });
    const timer = async (who: Person, notes: string) => {
      const set = await who.ok("PATCH", `/issues/${waiting}`, { executionPolicy: { stages: [], monitor: { nextCheckAt: new Date(Date.now() + 5_000).toISOString(), notes, scheduledBy: "board" } } });
      expect(set.monitorNextCheckAt ?? set.executionPolicy?.monitor?.nextCheckAt).toBeTruthy();
    };
    const before = times(waiting);
    await timer(bob, "Bake rye instead");
    await stillNothing(waiting, before, "it's Bob's timer");
    await timer(anna, "Is the bread done?");
    await expect.poll(() => times(waiting), { timeout: 90_000 }).toBe(before + 1);
  } finally { await worker.stop(); }
});

test("only she answers a question that her agent asks in the middle of its work", async () => {
  const { anna, bob, worker, task, done } = await bakery();
  const got: string[] = [];
  let asked = 0;
  worker.during = async assignmentId => {
    const nativeRequestId = `flour-${++asked}`;
    await worker.command({ command: "request_user_input", assignmentId, nativeRequestId, questionSet: { schema: "paperclip.question_set.v1", title: "Which flour?",
      questions: [{ id: "flour", prompt: "Which flour?", required: true, answerMode: "text" }] } });
    for (const end = Date.now() + 60_000; Date.now() < end;) {
      const answer = await worker.query({ query: "input.pending", assignmentId, nativeRequestId });
      if (answer.response) {
        got.push(JSON.stringify(answer.response));
        await worker.command({ command: "consume_input", assignmentId, nativeRequestId, inputDigest: answer.inputDigest, continuationReceiptId: randomUUID(), continuationPersisted: true });
        return;
      }
      await new Promise(resolve => setTimeout(resolve, 500));
    }
  };
  try {
    const ask = async () => {
      const id = await task(anna), open = async () => ((await anna.ok("GET", `/issues/${id}/interactions`)) as unknown as Json[]).find(entry => entry.status === "pending");
      await expect.poll(async () => Boolean(await open()), { timeout: 90_000 }).toBe(true);
      const question = (await open())!, field = question.payload.questions[0];
      return { id, open, question, says: (who: Person, words: string) => who.send("POST", `/issues/${id}/interactions/${question.id}/respond`, { answers: [{ questionId: field.id, optionIds: [], otherText: words }] }) };
    };
    const first = await ask();
    expect((await first.says(anna, "Anna says wheat")).status).toBeLessThan(300);
    await expect.poll(() => got.join(), { timeout: 30_000 }).toContain("Anna says wheat");
    await done(first.id);

    const second = await ask();
    const refused = await second.says(bob, "Bob says rye");
    await new Promise(resolve => setTimeout(resolve, 10_000)); // test-budget:allow-sleep: shows that his answer does not arrive, and nothing announces that
    expect(got.join(), "his answer reaches her computer").not.toContain("Bob says rye");
    expect(refused.status).toBe(403);
    expect((await second.open())?.id, "the question is still open for her").toBe(second.question.id);
    expect((await second.says(anna, "Anna says spelt")).status).toBeLessThan(300);
    await expect.poll(() => got.join(), { timeout: 30_000 }).toContain("Anna says spelt");
    await done(second.id);
  } finally { await worker.stop(); }
});

test("a teammate with a key of her other agent starts nothing, also while that agent works for her; what the agent itself asks for arrives", async () => {
  const { company, anna, bob, agentId, worker, task, times, done, stillNothing } = await bakery();
  try {
    const finished = await task(anna), busyWith = { adapterType: "process", adapterConfig: { command: process.execPath, graceSec: 1, args: ["-e", "setTimeout(() => {}, 45_000)"] } }; // test-budget:allow-sleep: the other agent is at work this long, as one on the server would be
    await done(finished);
    const helper = (await anna.ok("POST", `/companies/${company.id}/agents`, { name: "Anna's helper", role: "general", ...busyWith })).id as string;
    const key = (await bob.ok("POST", `/agents/${helper}/keys`, { name: "Bob's program" })).token as string, before = times(finished);
    const busy = await task(anna, { assigneeAgentId: helper });
    // Every teammate can read which run is at work. With the key he can name it as his own.
    let run: Json | undefined;
    await expect.poll(async () => run = ((await bob.ok("GET", `/issues/${busy}/runs`)) as unknown as Json[]).find(run => run.status === "running"), { timeout: 60_000 }).toBeTruthy();
    const answer = await call(`/issues/${finished}`, { method: "PATCH", headers: { authorization: `Bearer ${key}`, "x-paperclip-run-id": run!.runId ?? run!.id }, body: { status: "todo" } });
    expect(answer.status, String(answer.json.code ?? answer.json.error ?? "")).toBeLessThan(300);
    await stillNothing(finished, before, "Bob reopened her task as her helper, while that worked for her");

    // Nobody else holds a key of this one. What it asks for in her turn arrives.
    const alone = (await anna.ok("POST", `/companies/${company.id}/agents`, { name: "Anna's second helper", role: "general", ...handsOn(company.id, agentId) })).id as string;
    await task(anna, { assigneeAgentId: alone });
    await expect.poll(async () => (await handedOn(anna, company.id, alone)).length, { timeout: 90_000 }).toBeGreaterThan(0);
    const handed = (await handedOn(anna, company.id, alone))[0]!;
    await expect.poll(() => times(handed), { timeout: 90_000 }).toBe(1);

    // Later turns rely on it that these rules let her work through. So each offer names them.
    const offers = ((await worker.query({ query: "mailbox", after: 0 })).items as Json[]).filter(item => item.kind === "assignment");
    expect(offers.length).toBe(worker.facts.length);
    expect(offers.map(offer => offer.references.ownerRules)).toEqual(offers.map(() => 1));
  } finally { await worker.stop(); }
});

test("a turn that nobody started doesn't count as hers, although she is the one the organization names for such turns", async () => {
  const { company, anna, worker, task, times, stillNothing } = await bakery();
  try {
    await admin.ok("PATCH", `/companies/${company.id}`, { defaultResponsibleUserId: await idOf(anna) });
    const waiting = await task(anna, { status: "backlog" });
    const clock = (await admin.ok("POST", `/companies/${company.id}/agents`, { name: "Night agent", role: "general", ...asks({ method: "PATCH", path: `/issues/${waiting}`, body: { status: "todo" } }),
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 30, wakeOnDemand: true } } })).id as string;
    await expect.poll(async () => (await anna.ok("GET", `/issues/${waiting}`)).status, { timeout: 150_000 }).not.toBe("backlog");
    await admin.ok("PATCH", `/agents/${clock}`, { runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } });
    await stillNothing(waiting, 0, "nobody started that turn");

    await anna.ok("PATCH", `/issues/${waiting}`, { status: "backlog" });
    await anna.ok("PATCH", `/issues/${waiting}`, { status: "todo" });
    await expect.poll(() => times(waiting), { timeout: 90_000 }).toBe(1);
  } finally { await worker.stop(); }
});

test("what a teammate's agent asks for isn't hers, also while it works on something for her; what her own second agent asks for is", async () => {
  const { company, anna, bob, agentId, worker, task, times, stillNothing } = await bakery();
  try {
    // Everybody's first agent is their main one. Only its person may give it work.
    await bob.ok("POST", `/companies/${company.id}/agents`, { name: "Bob's first", role: "general", adapterType: "process", adapterConfig: { command: "true" } });
    const his = (await bob.ok("POST", `/companies/${company.id}/agents`, { name: "Bob's second", role: "general", ...handsOn(company.id, agentId) })).id as string;
    const hers = (await anna.ok("POST", `/companies/${company.id}/agents`, { name: "Anna's second", role: "general", ...handsOn(company.id, agentId) })).id as string;
    for (const agent of [his, hers]) await expect.poll(async () => (await admin.ok("GET", `/agents/${agent}`)).status, { timeout: 60_000 }).toBe("idle");
    await task(anna, { assigneeAgentId: his });
    await expect.poll(async () => (await handedOn(anna, company.id, his)).length, { timeout: 90_000 }).toBeGreaterThan(0);
    await stillNothing((await handedOn(anna, company.id, his))[0]!, 0, "his agent decides what it asks for");

    await task(anna, { assigneeAgentId: hers });
    await expect.poll(async () => (await handedOn(anna, company.id, hers)).length, { timeout: 90_000 }).toBeGreaterThan(0);
    const handed = (await handedOn(anna, company.id, hers))[0]!;
    await expect.poll(() => times(handed), { timeout: 90_000 }).toBe(1);
  } finally { await worker.stop(); }
});

test("the page says that her routines don't start by the clock on her computer, and that is so; by hand they start", async ({ browser }) => {
  const { company, anna, agentId, worker, task, done } = await bakery();
  try {
    const page = await anna.page(browser), again = await request("Anna's MacBook", company.id);
    await openRequest(page, again);
    await expect(page.getByRole("button", { name: "Allow", exact: true })).toBeEnabled();
    const title = `Morning bread ${randomUUID().slice(0, 6)}`, made = await anna.ok("POST", `/companies/${company.id}/routines`, { title, description: "Bake", assigneeAgentId: agentId });
    const id = (made.id ?? made.routine?.id) as string;
    const tasks = async () => ((await anna.ok("GET", `/companies/${company.id}/issues?includeRoutineExecutions=true`)) as unknown as Json[]).filter(issue => issue.title === title).map(issue => issue.id as string);
    const arrived = async () => { const ids = await tasks(); return worker.facts.filter(fact => ids.includes(String(fact.taskId))).length; };
    await anna.ok("POST", `/routines/${id}/run`, {});
    await expect.poll(arrived, { timeout: 90_000 }).toBe(1);
    await anna.ok("POST", `/routines/${id}/triggers`, { kind: "schedule", cronExpression: "* * * * *", timezone: "UTC" });
    await new Promise(resolve => setTimeout(resolve, 130_000)); // test-budget:allow-sleep: two turns of a real schedule have to pass without a start
    await done(await task(anna));
    expect(await arrived(), "by the clock").toBe(1);
    await expect(page.getByText(/routines? .*(schedule|clock|by themselves)/i)).toBeVisible();
    await expect(page.getByText(/routines?.*when you start them/i)).toBeVisible();
  } finally { await worker.stop(); }
});

test("the server names the new agent and gives it an ordinary role, whatever the computer asks for", async () => {
  const company = await admin.ok("POST", "/companies", { name: "Bakery" }), anna = await joins("Anna", company);
  const challenge = await request("Anna's MacBook", company.id, { agentName: "Head of everything", agentRole: "ceo", requestedAgentRole: "ceo" });
  expect(challenge.id, String(challenge.error ?? "")).toBeTruthy();
  expect((await approve(anna, challenge, (await targets(anna, challenge))[0]!)).status).toBe(200);
  const agent = await anna.ok("GET", `/agents/${(await call(at(challenge))).json.agentId}`);
  expect({ name: agent.name, role: agent.role }).toEqual({ name: "Anna's Smarty", role: "general" });
});

test("an agent that moves to a computer keeps the skills it was given", async ({ browser }) => {
  const company = await admin.ok("POST", "/companies", { name: "Bakery" }), anna = await joins("Anna", company);
  const agentId = (await anna.ok("POST", `/companies/${company.id}/agents`, { name: "Anna's Smarty", role: "general", adapterType: "codex_local", adapterConfig: {} })).id as string;
  const slug = `baking-${randomUUID().slice(0, 6)}`;
  await anna.ok("POST", `/companies/${company.id}/skills`, { name: slug, slug, markdown: `---\nname: ${slug}\ndescription: How to bake\n---\n# Bake\n` });
  const key = ((await anna.ok("GET", `/companies/${company.id}/skills`)) as unknown as Json[]).find(skill => skill.slug === slug)!.key as string;
  await anna.ok("POST", `/agents/${agentId}/skills/sync`, { mode: "add", desiredSkills: [key] });
  const kept = async () => JSON.stringify((await anna.ok("GET", `/agents/${agentId}`)).adapterConfig.paperclipSkillSync?.desiredSkills ?? null);
  const before = await kept();
  expect(before).toContain(key);
  const challenge = await request("Anna's MacBook", company.id), [target] = await targets(anna, challenge);
  expect(target!.agentId).toBe(agentId);
  const page = await anna.page(browser);
  await page.setViewportSize({ width: 390, height: 844 });
  await openRequest(page, challenge);
  await expect(page.getByText(/keeps its skills.*model.*AI account.*environment settings/i)).toBeVisible();
  expect((await approve(anna, challenge, target!)).status).toBe(200);
  expect(await kept()).toBe(before);
});

test("moving leaves the pool, fixed account or trial behind without resetting other runtime settings", async () => {
  // Seed saved configurations directly in this test server. No outside account or router plugin is needed.
  const pidFile = path.join(process.env.PAPERCLIP_E2E_OWN_COMPUTER_HOME!, "instances/default/db/postmaster.pid");
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")({ host: "127.0.0.1",
    port: Number(fs.readFileSync(pidFile, "utf8").split("\n")[3]), user: "paperclip", password: "paperclip", database: "paperclip", max: 1 });
  try {
    for (const saved of [
      { aiConnection: { mode: "router", connectionId: randomUUID() } },
      { aiConnection: { mode: "shared", provider: "anthropic", method: "api_key", connectionId: randomUUID(), grantId: randomUUID() } },
      { cloudTrialInference: true },
    ]) {
      const company = await admin.ok("POST", "/companies", { name: "Bakery" }), anna = await joins("Anna", company);
      const agent = await anna.ok("POST", `/companies/${company.id}/agents`, {
        name: "Baker", role: "general", adapterType: "claude_local", adapterConfig: { model: "claude-sonnet-4-5" },
      });
      const keep = { heartbeat: { enabled: false, wakeOnDemand: true } };
      await sql`update agents set runtime_config = ${sql.json({ ...saved, ...keep })} where company_id = ${company.id} and id = ${agent.id}`;
      const runtime = async () => (await anna.ok("GET", `/agents/${agent.id}`)).runtimeConfig;
      expect(await runtime()).toMatchObject(saved);
      const challenge = await request("Anna's MacBook", company.id), [target] = await targets(anna, challenge);
      expect(target!.agentId).toBe(agent.id);
      expect((await approve(anna, challenge, target!)).status).toBe(200);
      expect(await runtime()).toEqual(keep);
    }
  } finally { await sql.end(); }
});

test("an agent that worked with an AI account of the organization's works with hers after the move, on her computer", async () => {
  const company = await admin.ok("POST", "/companies", { name: "Bakery" }), anna = await joins("Anna", company);
  const agentId = (await anna.ok("POST", `/companies/${company.id}/agents`, { name: "Anna's Smarty", role: "general", adapterType: "claude_local", adapterConfig: { model: "claude-sonnet-4-5" },
    runtimeConfig: { aiConnection: { provider: "anthropic", method: "api_key", mode: "responsible_user" } } })).id as string;
  expect((await anna.ok("GET", `/agents/${agentId}`)).runtimeConfig.aiConnection).toBeTruthy();
  const challenge = await request("Anna's MacBook", company.id), [target] = await targets(anna, challenge);
  expect(target!.agentId).toBe(agentId);
  expect((await approve(anna, challenge, target!)).status).toBe(200);
  const worker = new OwnComputerWorker(BASE, PROXY, challenge.boardApiToken, (await call(at(challenge))).json.bindingId).start();
  try {
    await expect.poll(async () => (await anna.ok("GET", `/companies/${company.id}/agents/${agentId}/muse-binding`)).binding?.status, { timeout: 60_000 }).toBe("ready");
    const { id } = await anna.ok("POST", `/companies/${company.id}/issues`, { title: "Bread", description: "Bake", assigneeAgentId: agentId, status: "todo" });
    await expect.poll(() => worker.facts.filter(fact => fact.taskId === id).length, { timeout: 60_000 }).toBe(1);
    expect((await anna.ok("GET", `/agents/${agentId}`)).runtimeConfig.aiConnection ?? null).toBeNull();
  } finally { await worker.stop(); }
});
