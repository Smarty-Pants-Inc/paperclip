import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect } from "@playwright/test";
import { BASE, PROXY, Person, approve, at, call, openRequest, request, targets, type Answer, type Json } from "./own-computer-people";
import { OwnComputerWorker } from "./own-computer-worker";

test.describe.configure({ mode: "serial" });
let admin: Person;
test.beforeAll(async () => {
  admin = await Person.signUp("Admin");
  await admin.ok("POST", "/bootstrap/claim", {});
  // No agent may run on this server itself, and Muse stays off: this kind of agent has its own switch.
  await admin.ok("PATCH", "/instance/settings/experimental", { enableNativeRunner: true, enableOwnComputer: true, enableManagedSandboxOnly: true, enableAgentChat: true });
});
const newCompany = (name: string) => admin.ok("POST", "/companies", { name });
async function joins(person: Person, company: Json, humanRole: string) {
  const invite = await admin.ok("POST", `/companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole });
  await person.ok("POST", `/invites/${new URL(invite.inviteUrl, BASE).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  return person;
}

/** The server's own database. */
const database = (max = 1) => createRequire(path.resolve("packages/db/package.json"))("postgres")({ host: "127.0.0.1", user: "paperclip", password: "paperclip", database: "paperclip", max,
  port: Number(fs.readFileSync(path.join(process.env.PAPERCLIP_E2E_OWN_COMPUTER_HOME!, "instances/default/db/postmaster.pid"), "utf8").split("\n")[3]) });
/** What the database holds of an organization's ended runs, their events and its messages: one checksum for each row. */
async function saved(sql: any, companyId: string) {
  const rows: Json[] = await sql`select 'run ' || id as name, md5(concat_ws('|', status, started_at, finished_at, result_json)) as sum from heartbeat_runs where company_id = ${companyId} and finished_at is not null
    union all select 'event ' || e.id, md5(e::text) from heartbeat_run_events e join heartbeat_runs r on r.id = e.run_id where r.company_id = ${companyId} and r.finished_at is not null
    union all select 'message ' || id, md5(body) from issue_comments where company_id = ${companyId}`;
  return new Map(rows.map(({ name, sum }) => [name as string, sum as string]));
}

test("a person connects their own computer, and only work that this person started reaches it", async ({ browser }) => {
  const company = await newCompany("Own computer");
  const anna = await joins(await Person.signUp("Anna"), company, "admin"), bob = await joins(await Person.signUp("Bob"), company, "operator");

  // The program on the computer asks; Anna answers in her browser.
  const challenge = await request("Anna's MacBook", company.id);
  const asked = () => call(at(challenge));
  const page = await anna.page(browser);
  await openRequest(page, challenge);
  await expect(page.getByRole("heading", { name: "Let Anna's MacBook work for Own computer?" })).toBeVisible();
  await expect(page.getByText("full user access")).toHaveCount(0);
  await page.getByRole("button", { name: "Allow", exact: true }).click();
  await expect(page.getByRole("heading", { name: "Anna's MacBook is allowed" })).toBeVisible();
  const connected = (await asked()).json;
  expect(connected).toMatchObject({ status: "approved", isPersonsOwnAgent: true });
  expect(JSON.stringify(connected).includes(challenge.boardApiToken), "the answer repeats the key").toBe(false);
  const agentId = connected.agentId as string;
  expect((await anna.ok("GET", `/companies/${company.id}/primary-agent/me`)).primaryAgentId).toBe(agentId);

  const worker = new OwnComputerWorker(BASE, PROXY, challenge.boardApiToken, connected.bindingId).start(), sql = database();
  try {
    await expect.poll(async () => (await anna.ok("GET", `/agents/${agentId}`)).status, { timeout: 60_000 }).toBe("idle");
    const task = (who: Person, over: Json = {}) => who.send("POST", `/companies/${company.id}/issues`, { title: `Task ${randomUUID()}`,
      description: `Do ${randomUUID()}`, assigneeAgentId: agentId, status: "todo", ...over });
    const runs = async (id: string) => ((await admin.ok("GET", `/issues/${id}/runs`)) as unknown as Json[]).map(run => (run.runId ?? run.id) as string);
    const reached = async (id: string) => (await runs(id)).filter(run => worker.offered.has(run)).length;
    const annasTaskIsDone = async (over: Json = {}) => {
      const created = await task(anna, over);
      expect(created.status).toBe(201);
      await expect.poll(async () => (await anna.ok("GET", `/issues/${created.json.id}`)).status, { timeout: 90_000 }).toBe("done");
      expect(await reached(created.json.id)).toBe(1);
      return created.json.id as string;
    };

    const done = await annasTaskIsDone(), reopened = await annasTaskIsDone();
    const waiting = (await task(anna, { status: "backlog" })).json.id as string;

    // What a teammate and an admin can do to the agent and to its owner's tasks.
    expect((await bob.send("POST", `/issues/${done}/comments`, { body: "Please go on." })).status).toBe(201);
    expect((await bob.send("PATCH", `/issues/${reopened}`, { status: "todo" })).status).toBe(200);
    expect((await bob.send("PATCH", `/issues/${waiting}`, { status: "todo" })).status).toBe(200);
    const bobs = await task(bob), admins = await task(admin);

    // The agent does one piece of work at a time, in order. When Anna's next task is done, theirs had their turn.
    await annasTaskIsDone();
    expect(await reached(done)).toBe(1);
    expect(await reached(reopened)).toBe(1);
    expect(await reached(waiting)).toBe(0);
    for (const other of [bobs, admins]) if (other.status < 300) expect(await reached(other.json.id)).toBe(0);

    // The computer can check the rule itself: each offer names the person who started the turn.
    const owner = (await worker.query({ query: "identify" })).authorizingUserId;
    expect(worker.facts).toEqual(worker.facts.map(({ taskId }) => ({ taskId, startedByUserId: owner, messagesLeftOut: 0 })));
    expect(worker.facts.map(({ taskId }) => taskId)).toEqual(expect.arrayContaining([done, reopened]));

    // Their words stay, and Anna can take up the same tasks herself.
    expect(JSON.stringify(await anna.ok("GET", `/issues/${done}/comments`))).toContain("Please go on.");
    await anna.ok("PATCH", `/issues/${waiting}`, { status: "backlog" });
    await anna.ok("PATCH", `/issues/${waiting}`, { status: "todo" });
    await expect.poll(() => reached(waiting), { timeout: 90_000 }).toBe(1);

    // What the page says about Pause: nothing new starts, and the work waits for her.
    await expect.poll(async () => (await anna.ok("GET", `/issues/${waiting}`)).status, { timeout: 90_000 }).toBe("done");
    await expect.poll(async () => (await anna.ok("GET", `/agents/${agentId}`)).status, { timeout: 60_000 }).toBe("idle");
    const before = await saved(sql, company.id);
    expect([...before.keys()].filter(name => name.startsWith("run ")).length).toBeGreaterThanOrEqual(4);
    expect([...before.keys()].filter(name => name.startsWith("event ")).length).toBeGreaterThan(20);
    await page.goto(`/${company.issuePrefix}/agents/${agentId}`);
    await page.getByRole("button", { name: /^Open actions for / }).first().click();
    await page.getByRole("button", { name: "Pause", exact: true }).click();
    await expect.poll(async () => (await anna.ok("GET", `/agents/${agentId}`)).status).toBe("paused");
    const submitted = await task(anna);
    expect(submitted.status).toBe(201);
    const paused = submitted.json.id as string;
    expect((await anna.ok("GET", `/issues/${paused}`)).assigneeAgentId).toBe(agentId);
    expect(await runs(paused), "no run was admitted for the paused agent").toEqual([]);
    expect(await reached(paused), "a paused agent starts no work").toBe(0);
    await anna.ok("POST", `/agents/${agentId}/resume`, {});

    // Another computer takes over: the older one's key ends in the same step.
    const second = await request("Anna's new MacBook", company.id);
    await expect.poll(async () => (await anna.ok("GET", `/issues/${waiting}`)).status, { timeout: 90_000 }).toBe("done");
    await openRequest(page, second);
    await expect(page.getByText("Anna's MacBook will be disconnected from Own computer.")).toBeVisible();
    await page.getByRole("button", { name: "Allow", exact: true }).click();
    await expect(page.getByRole("heading", { name: "Anna's new MacBook is allowed" })).toBeVisible();
    await expect(worker.query({ query: "mailbox", after: 0 })).rejects.toMatchObject({ status: 401 });
    const again = (await call(at(second))).json;
    expect(again.agentId, "the same person keeps the same agent").toBe(agentId);

    // The page names the other way to end the connection: the computer's key.
    const newer = new OwnComputerWorker(BASE, PROXY, second.boardApiToken, again.bindingId);
    await newer.query({ query: "mailbox", after: 0 });
    await page.goto(`/${company.issuePrefix}/agents/${agentId}/api-keys`);
    await page.getByText("Anna's new MacBook").first().locator("xpath=ancestor::div[.//button][1]").getByRole("button", { name: "Revoke" }).click();
    await expect.poll(() => newer.query({ query: "mailbox", after: 0 }).then(() => "works", ({ status }) => status)).toBe(401);

    // Another computer, a cancelled key and the switch turned off: what the earlier runs saved is still there, as it was.
    await admin.ok("PATCH", "/instance/settings/experimental", { enableOwnComputer: false });
    const after = await saved(sql, company.id);
    expect([...before].filter(([name, sum]) => after.get(name) !== sum).map(([name]) => name), "gone or changed").toEqual([]);
  } finally {
    await admin.ok("PATCH", "/instance/settings/experimental", { enableOwnComputer: true });
    await sql.end();
    await worker.stop();
  }
});

test("an approval changes only what the page showed, where the person may change it", async ({ browser }) => {
  const bakery = await newCompany("Bakery"), cafe = await newCompany("Cafe");
  const anna = await joins(await joins(await Person.signUp("Anna"), bakery, "admin"), cafe, "admin");
  const state = async (company: Json) => {
    const { primaryAgentId } = await anna.ok("GET", `/companies/${company.id}/primary-agent/me`);
    return { primaryAgentId, config: primaryAgentId ? (await admin.ok("GET", `/agents/${primaryAgentId}`)).adapterConfig : null };
  };

  // Nobody picks the organization for her: not the page, and not the server.
  const unnamed = await request("Anna's MacBook"), page = await anna.page(browser);
  expect(await anna.send("POST", `/cli-auth/challenges/${unnamed.id}/approve`, { token: unnamed.token })).toMatchObject({ status: 422, json: { code: "own_computer_organization_required" } });
  await openRequest(page, unnamed);
  await expect(page.getByRole("heading", { name: "Let Anna's MacBook work for an organization?" })).toBeVisible();
  await expect(page.getByRole("button", { name: "Allow", exact: true })).toBeDisabled();
  await page.getByLabel("Cafe").check();
  await expect(page.getByText("You get a Smarty of your own in Cafe.")).toBeVisible();
  await page.getByRole("button", { name: "Allow", exact: true }).click();
  await expect(page.getByRole("heading", { name: "Anna's MacBook is allowed" })).toBeVisible();
  expect((await call(at(unnamed))).json).toMatchObject({ companyId: cafe.id, isPersonsOwnAgent: true });
  expect((await state(bakery)).primaryAgentId, "the older organization is left alone").toBeNull();

  // The page is open, and another computer is connected in the meantime.
  const slow = await request("Anna's old Mac", cafe.id), quick = await request("Anna's Mac mini", cafe.id);
  await openRequest(page, slow);
  await expect(page.getByText("Anna's MacBook will be disconnected from Cafe.")).toBeVisible();
  expect((await approve(anna, quick, (await targets(anna, quick))[0]!)).status).toBe(200);
  const now = await state(cafe);
  await page.getByRole("button", { name: "Allow", exact: true }).click();
  await expect(page.getByText("Something changed since this page was opened")).toBeVisible();
  await expect(page.getByText("Anna's Mac mini will be disconnected from Cafe."), "the page shows how it is now").toBeVisible();
  expect(await state(cafe)).toEqual(now);

  // An answer that leaves out which version of the connection she saw, or names another one, changes nothing either.
  const seen = (await targets(anna, slow))[0]!, allow = (replacesRevision?: number) => anna.send("POST", `/cli-auth/challenges/${slow.id}/approve`, { token: slow.token,
    ownComputer: { companyId: cafe.id, agentId: seen.agentId, replacesBindingId: seen.connected.bindingId, replacesRevision } });
  for (const version of [undefined, seen.connected.revision + 1]) {
    expect(await allow(version)).toMatchObject({ status: 409, json: { code: "own_computer_target_changed" } });
    expect(await state(cafe)).toEqual(now);
  }

  // She may still make agents, but no longer change their settings. Her agent stays as it is.
  const members = await admin.ok("GET", `/companies/${cafe.id}/members`);
  const member = ((members.members ?? members) as Json[]).find(row => row.user?.name === "Anna" || row.name === "Anna")!;
  await admin.ok("PATCH", `/companies/${cafe.id}/members/${member.id}/permissions`, { grants: [{ permissionKey: "agents:create", scope: null }] });
  expect((await approve(anna, slow, (await targets(anna, slow))[0]!)).status).toBe(403);
  expect(await state(cafe)).toEqual(now);
  expect((await call(at(slow))).json.status).toBe("pending");

  // Someone else's request, and an organization that she is not in.
  const stranger = await Person.signUp("Stranger"), foreign = await request("A Mac", bakery.id);
  expect(await targets(stranger, foreign)).toEqual([]);
  expect((await approve(stranger, foreign, { companyId: bakery.id, agentId: null })).status).toBe(403);
  expect((await approve(anna, foreign, { companyId: cafe.id, agentId: now.primaryAgentId })).status, "the request names the other organization").toBe(409);

  // Her agent there has ended, and she connects again: she gets one that is hers.
  expect((await approve(anna, foreign, (await targets(anna, foreign))[0]!)).status).toBe(200);
  const first = (await state(bakery)).primaryAgentId as string;
  await admin.ok("POST", `/agents/${first}/terminate`, {});
  const afresh = await request("Anna's MacBook", bakery.id);
  expect((await approve(anna, afresh, (await targets(anna, afresh))[0]!)).status).toBe(200);
  const next = (await call(at(afresh))).json;
  expect(next).toMatchObject({ status: "approved", isPersonsOwnAgent: true });
  expect(next.agentId).not.toBe(first);

  // A closed organization takes no computer.
  const late = await request("Anna's MacBook", bakery.id), before = (await targets(anna, late))[0]!;
  await admin.ok("POST", `/companies/${bakery.id}/archive`, {});
  expect(await approve(anna, late, before)).toMatchObject({ status: 409, json: { code: "organization_closed" } });
});

test("another computer is allowed while a turn of the agent runs and reports", async () => {
  // What a running turn reports is saved like this: its run or its task is locked first, and then the agent is needed.
  // An approval has the agent first and then needs the run and the task. When the two meet, PostgreSQL ends one of them.
  // Here they meet each time: this test locks the same rows in the same way, on the server's own database.
  const sql = database(2);
  const seen: Json = {};
  try {
    // PostgreSQL looks for a deadlock once, this long after a wait begins. The approval looks first, so it is the one that ends.
    await sql`alter system set deadlock_timeout = '5s'`;
    await sql`select pg_reload_conf()`;
    for (const table of ["heartbeat_runs", "issues"]) {
      const company = await newCompany(`Shop ${table}`), anna = await joins(await Person.signUp("Anna"), company, "admin");
      const old = await request("Anna's MacBook", company.id), other = await request("Anna's Mac mini", company.id);
      expect((await approve(anna, old, (await targets(anna, old))[0]!)).status).toBe(200);
      const { agentId, bindingId } = (await call(at(old))).json;
      const worker = new OwnComputerWorker(BASE, PROXY, old.boardApiToken, bindingId).start();
      await expect.poll(async () => (await anna.ok("GET", `/agents/${agentId}`)).status, { timeout: 60_000 }).toBe("idle");
      // The computer takes no more work, so the next turn stays open.
      await worker.stop();
      const task = await anna.ok("POST", `/companies/${company.id}/issues`, { title: "Bread", description: "Please.", assigneeAgentId: agentId, status: "todo" });
      const offer = async () => ((await worker.query({ query: "mailbox", after: 0 })).items as Json[]).find(item => item.kind === "assignment");
      await expect.poll(async () => Boolean(await offer()), { timeout: 90_000 }).toBe(true);
      const row = table === "issues" ? task.id : (await offer())!.references.runId, shown = (await targets(anna, other))[0]!;

      let approval: Promise<Answer> | undefined, answered = false;
      await sql.begin(async (tx: any) => {
        await tx`set local deadlock_timeout = '60s'`;
        const [{ me }] = await tx`select pg_backend_pid() as me`;
        await tx`select id from ${tx(table)} where company_id = ${company.id} and id = ${row} for no key update`;
        approval = approve(anna, other, shown).finally(() => { answered = true; });
        // The turn itself may wait for this row first. Then the approval waits behind it, and only in the end for this test.
        const approvalWaits = async () => (await sql`with recursive waiting(pid) as (select ${me}::int
            union select a.pid from pg_stat_activity a join waiting w on w.pid = any(pg_blocking_pids(a.pid)))
          select 1 from waiting join pg_locks l on l.pid = waiting.pid where l.relation = 'cli_auth_challenges'::regclass`).length > 0;
        await expect.poll(async () => answered || await approvalWaits(), { timeout: 60_000, intervals: [50] }).toBe(true);
        await tx`select id from agents where company_id = ${company.id} and id = ${agentId} for key share`;
      });
      seen[table] = [(await approval!).status, (await targets(anna, await request("A Mac", company.id)))[0]!.connected?.name];
    }
  } finally {
    await sql`alter system reset deadlock_timeout`;
    await sql.end();
  }
  expect(seen).toEqual({ heartbeat_runs: [200, "Anna's Mac mini"], issues: [200, "Anna's Mac mini"] });
});

test("the page asks about paid extra usage in a box of its own, and it is not ticked", async ({ browser }) => {
  const company = await newCompany("Library"), anna = await joins(await Person.signUp("Anna"), company, "admin"), page = await anna.page(browser);
  for (const [command, words] of [
    ["claude", "Let your Smarty use your usage credits. If they're turned on at Claude, work goes on after your plan's limit, and you pay Anthropic for it. We set no limit on that. You can set a monthly limit at Claude."],
    ["codex", "Let your Smarty use your ChatGPT credits. After your plan's limit, Codex can use paid credits of your own ChatGPT account. If you've turned on automatic reload there, it buys new ones. We can't see beforehand whether that will happen, and we set no limit on it. You can set a monthly limit for automatic reload at ChatGPT."],
  ] as const) {
    await openRequest(page, await request("Anna's MacBook", company.id, {}, command));
    const box = page.getByRole("checkbox");
    await expect(box).toHaveCount(1);
    await expect(box).toHaveAccessibleName(words);
    await expect(box).not.toBeChecked();
    await expect(page.getByText("Paid extra usage may apply")).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Allow", exact: true }), "it can be connected without it").toBeEnabled();
  }
});

test("the computer hears the person's own yes to paid extra usage, and only on the connection it was given for", async ({ browser }) => {
  const company = await newCompany("Garden"), anna = await joins(await Person.signUp("Anna"), company, "admin"), page = await anna.page(browser), sql = database();
  /** Anna answers on the page, her computer does one task, and this is what it heard and what is saved. */
  const connects = async (command: string, tick: boolean) => {
    const challenge = await request("Anna's MacBook", company.id, {}, command), before = Date.now();
    await openRequest(page, challenge);
    await expect(page.getByRole("checkbox"), "the last answer is not carried over").not.toBeChecked();
    if (tick) await page.getByRole("checkbox").check();
    await page.getByRole("button", { name: "Allow", exact: true }).click();
    await expect(page.getByRole("heading", { name: "Anna's MacBook is allowed" })).toBeVisible();
    const { agentId, bindingId } = (await call(at(challenge))).json;
    const worker = new OwnComputerWorker(BASE, PROXY, challenge.boardApiToken, bindingId).start();
    try {
      await expect.poll(async () => (await sql`select status from muse_agent_bindings where company_id = ${company.id} and id = ${bindingId}`)[0].status, { timeout: 60_000 }).toBe("ready");
      const task = await anna.ok("POST", `/companies/${company.id}/issues`, { title: "Water", description: "Please.", assigneeAgentId: agentId, status: "todo" });
      await expect.poll(async () => (await anna.ok("GET", `/issues/${task.id}`)).status, { timeout: 90_000 }).toBe("done");
      await expect.poll(async () => (await anna.ok("GET", `/agents/${agentId}`)).status, { timeout: 60_000 }).toBe("idle");
      const { authorizingUserId: person, paidUsageAllowed } = await worker.query({ query: "identify" });
      const [row] = await sql`select paid_usage_allowed_by_user_id as who, paid_usage_allowed_at as at from muse_agent_bindings where company_id = ${company.id} and id = ${bindingId}`;
      const entry = (await anna.ok("GET", `/companies/${company.id}/activity?entityType=agent&entityId=${agentId}`) as unknown as Json[])
        .find(item => item.action === "own_computer.connected" && item.details.bindingId === bindingId)!;
      return { agentId, worker, identify: paidUsageAllowed, offers: worker.paidUsage, savedBy: row.who === null ? null : row.who === person ? "Anna" : row.who,
        savedNow: row.at === null ? null : row.at.getTime() >= before - 1000 && row.at.getTime() <= Date.now() + 1000,
        entry: [entry.actorId === person, entry.details.paidUsageAllowed] };
    } finally {
      await worker.stop();
    }
  };
  const no = { identify: false, offers: [false], savedBy: null, savedNow: null, entry: [true, false] };
  try {
    const first = await connects("claude", false);
    expect(first).toMatchObject(no);

    // The setting that other providers need is not this yes. The approval does not set it, and setting it changes nothing.
    const { adapterConfig } = await admin.ok("GET", `/agents/${first.agentId}`);
    expect(adapterConfig).not.toHaveProperty("allowUnmeteredProvider");
    await admin.ok("PATCH", `/agents/${first.agentId}`, { adapterConfig: { ...adapterConfig, allowUnmeteredProvider: true } });
    expect((await first.worker.query({ query: "identify" })).paidUsageAllowed).toBe(false);

    expect(await connects("codex", true)).toMatchObject({ identify: true, offers: [true], savedBy: "Anna", savedNow: true, entry: [true, true] });
    // The same computer again, without the tick.
    expect(await connects("codex", false)).toMatchObject(no);

    // Only `true` is a yes, and a request that does not say it is a no.
    const loose = await request("Anna's MacBook", company.id), target = (await targets(anna, loose))[0]!;
    const answer = { companyId: target.companyId, agentId: target.agentId, replacesBindingId: target.connected.bindingId, replacesRevision: target.connected.revision };
    expect((await anna.send("POST", `/cli-auth/challenges/${loose.id}/approve`, { token: loose.token, ownComputer: { ...answer, paidUsageAllowed: "true" } })).status).toBe(400);
    expect((await approve(anna, loose, target)).status).toBe(200);
    const last = new OwnComputerWorker(BASE, PROXY, loose.boardApiToken, (await call(at(loose))).json.bindingId);
    expect((await last.query({ query: "identify" })).paidUsageAllowed).toBe(false);
  } finally {
    await sql.end();
  }
});
