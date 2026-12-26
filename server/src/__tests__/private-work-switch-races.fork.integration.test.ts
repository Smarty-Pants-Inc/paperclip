import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql, type SQL } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, channels, companyMemberships, createDb, instanceUserRoles,
  issuePlanDecompositions, issues, projectAccessMembers, projects as projectRows,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import {
  acceptPlan, expectRefused, freePort, hold, installReporter, installWriter, requestLog, signUp, startServerProcess,
  STARTUP_DEADLINE_MS, untilDatabase, waitForBlocker, withFailures, type Api, type ServerProcess,
} from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

type Reply = Awaited<ReturnType<Api>>;
type Draft = { title: string; status: string; visibility?: string; projectId?: string; assigneeAgentId?: string; channel?: string;
  blockedByIssueIds?: string[]; executionPolicy?: object; assigneeUserId?: string; createdByUserId?: string; unblockDescriptor?: object };
type Plan = { endpoint: string; revisionId: string; id: string; children: Draft[] };
const privateMark = { visibility: "private" };
const publish = { visibility: "open" };
const advisory = (name: string) => sql`select pg_advisory_xact_lock(hashtextextended(${name}, 0))`;
const ok = (reply: Reply, status?: number) => {
  const check = expect(reply.status, JSON.stringify(reply.body));
  if (status) check.toBe(status);
  else check.toBeLessThan(300);
  return reply.body;
};

// Each invocation reads its assignment and reports only the result. The run's key stays in the child process.
const submitPlan = `(async () => {
  const { endpoint, body } = await (await fetch(process.env.PLAN_DESK)).json();
  const res = await fetch(process.env.PAPERCLIP_API_URL + '/api' + endpoint, {
    method: 'POST', headers: { authorization: 'Bearer ' + process.env.PAPERCLIP_API_KEY, 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  await fetch(process.env.PLAN_DESK, { method: 'POST', body: JSON.stringify({ status: res.status, body: await res.json() }) });
})();`;

describe("private work across concurrent requests and restarts", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let server: ServerProcess;
  let home: string;
  let port: number;
  let owner: Awaited<ReturnType<typeof signUp>>;
  let reader: typeof owner;
  let editor: typeof owner;
  let outsider: typeof owner;
  const password = randomUUID();
  let company: string;
  let agent: string;
  let other: string;
  let messenger: string;
  let open: string;
  let closed: string;
  let privateTask: string;
  const projects: Record<string, string> = {};
  const tasks: Record<string, string> = {};
  const partial: Record<string, Plan> = {};
  const followUps: Record<string, string> = {};
  // Each edited field has a non-default value in a real saved claim. Never write those children:
  // the first insert fails, and the server must reject each changed request before any insert.
  const fields = (): Record<string, [unknown, unknown]> => ({
    title: ["Prepare the change", "Another title"], description: ["Original text", "New text"],
    projectId: [open, closed], projectWorkspaceId: [randomUUID(), randomUUID()], goalId: [randomUUID(), randomUUID()],
    blockedByIssueIds: [[tasks.publish], [tasks.edit]], status: ["blocked", "backlog"],
    scope: ["board", "agent"], workMode: ["skill_test", "standard"], harnessKind: ["skill_test", null],
    priority: ["high", "low"], reviewPolicy: ["not_creator", "human_only"],
    assigneeAgentId: [agent, other], requestDepth: [1, 2], responsibleUserId: [owner.id, editor.id],
    billingCode: ["design", "print"], assigneeAdapterOverrides: [{ useProjectWorkspace: true }, { useProjectWorkspace: false }],
    executionPolicy: [reviewBy(randomUUID()), { maxReviewRounds: 2 }],
    executionWorkspaceId: [randomUUID(), randomUUID()], executionWorkspacePreference: ["reuse_existing", "inherit"],
    workspaceSelection: [{ kind: "task_directory" }, { kind: "existing", workspaceId: randomUUID() }],
    executionWorkspaceSettings: [{ sharedWorkspaceConcurrency: "serialize" }, { sharedWorkspaceConcurrency: "auto" }],
    labelIds: [[randomUUID()], [randomUUID()]], kvLabels: [{ topic: "release" }, { topic: "test" }],
    resultSchemaRef: ["report@1", "report@2"], channel: ["source", "ancestor"],
    schemaBlocks: [[{ schema: "report", version: 1, data: { id: "one" } }], [{ schema: "report", version: 1, data: { id: "two" } }]],
    watchdog: [{ agentId: agent }, { agentId: other }], acceptanceCriteria: [["Reviewed"], ["Posted"]],
    blockParentUntilDone: [true, false],
  });
  const reviewBy = (id: string) => ({ stages: [{ id, type: "review", participants: [{ type: "user", userId: owner.id }] }] });
  // One more change next to the marks left out, for a plan with its first child made. `unrelated` is refused already.
  const planChanges: Record<string, (first: Draft, last: Draft, ids: { made: string; elsewhere: string }) => Draft[]> = {
    waiting: (first, last, { made }) => [first, { ...last, blockedByIssueIds: [made] }],
    unrelated: (first, last, { elsewhere }) => [first, { ...last, blockedByIssueIds: [elsewhere] }],
    dependency: (first, last, { elsewhere }) => [{ ...first, blockedByIssueIds: [elsewhere] }, last],
    status: (first, last) => [{ ...first, status: "todo" }, last],
    stage: (first, last) => [{ ...first, executionPolicy: reviewBy(randomUUID()) }, last],
  };
  const api: Api = (...args) => server.api(owner.cookie, ...args);
  const companyPath = () => `/companies/${company}`;
  const row = (table: "issues" | "projects" | "channels", id: string) => sql`select id from ${sql.identifier(table)} where company_id = ${company} and id = ${id} for update`;
  const create = async (kind: string, body: object) => ok(await api("POST", `${companyPath()}/${kind}`, body));
  const task = async (title: string, body = {}) => (await create("issues", { title, ...body })).id as string;
  const read = async (id: string) => ok(await api("GET", `/issues/${id}`), 200);
  const nonMember = async (path: string) => (await server.api(reader.cookie, "GET", path)).status;
  const plan = async (title: string, children: Draft[], id?: string): Promise<Plan> => {
    const source = id ?? await task(title, { projectId: open });
    return { id: source, children, ...await acceptPlan(api, source) };
  };
  const request = (p: Plan, children = p.children) => ({ acceptedPlanRevisionId: p.revisionId, children });
  const send = (p: Plan, children = p.children, by = api) => by("POST", p.endpoint, request(p, children));
  const unmarked = (p: Plan) => p.children.map(({ visibility: _mark, ...child }) => child);
  const claim = async (p: Plan) => (await db.select().from(issuePlanDecompositions)
    .where(and(eq(issuePlanDecompositions.companyId, company), eq(issuePlanDecompositions.sourceIssueId, p.id))))[0];
  const childrenOf = (p: Plan) => db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, company), eq(issues.parentId, p.id)));
  let job: object;
  let report: (answer: Reply) => void;
  const desk = createServer(async (req, res) => {
    if (req.method === "GET") return res.end(JSON.stringify(job));
    let text = "";
    for await (const chunk of req) text += chunk;
    res.writeHead(204).end();
    report(JSON.parse(text));
  });
  const agentSend: Api = async (_, endpoint, body) => {
    job = { endpoint, body };
    const result = new Promise<Reply>(resolve => { report = resolve; });
    ok(await api("POST", `/agents/${messenger}/heartbeat/invoke`, {}));
    return result;
  };

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "private-work-races-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-private-races-");
    db = createDb(database.connectionString);
    // How long a session waits before it looks for a deadlock: time for a case to close the circle, also on a slow machine.
    await db.execute(sql`alter system set deadlock_timeout = '3s'`);
    await db.execute(sql`select pg_reload_conf()`);
    port = await freePort();
    server = await startServerProcess(database.connectionString, home, port, undefined, { PAPERCLIP_MAX_CHILD_TASKS_PER_PARENT: "1" });
    owner = await signUp(server, "author", password);
    reader = await signUp(server, "reader");
    outsider = await signUp(server, "outsider");
    await db.insert(instanceUserRoles).values({ userId: owner.id, role: "instance_admin" });
    company = ok(await api("POST", "/companies", { name: "Race tests" }), 201).id;
    editor = await signUp(server, "editor");
    ok(await api("POST", `/admin/users/${editor.id}/promote-instance-admin`, {}));
    // The second administrator belongs to the company, not to the private project.
    await db.insert(companyMemberships).values([reader, editor].map(person => ({
      companyId: company, principalType: "user" as const, principalId: person.id,
      status: "active" as const, membershipRole: "member" as const,
    })));
    await new Promise<void>(resolve => desk.listen(0, "127.0.0.1", resolve));
    ok(await api("PATCH", companyPath(), { requireBoardApprovalForNewAgents: false }));
    const worker = async (name: string, adapterConfig: object) => (await create("agents", { name, role: "general", adapterType: "process", adapterConfig })).id;
    agent = await worker("Editor", { command: process.execPath, args: ["-e", "process.exit(0)"] });
    other = await worker("Publisher", { command: process.execPath, args: ["-e", "process.exit(0)"] });
    messenger = await worker("Planner", { command: process.execPath, args: ["-e", submitPlan],
      env: { PLAN_DESK: `http://127.0.0.1:${(desk.address() as AddressInfo).port}/` } });
    open = (await create("projects", { name: "Public work" })).id;
    for (const name of ["closed", "create", "ordinary-first", "ordinary-last", "ordinary-private", "labels-first", "labels-last", "labels-private", "edit", "plan"]) {
      projects[name] = (await create("projects", { name: `Project ${name}`, ...privateMark })).id;
    }
    closed = projects.closed!;
    for (const name of ["logs", "edit", "publish", "ordinary", "labels", "rename"]) tasks[name] = await task(`Private ${name}`, privateMark);
    privateTask = tasks.logs!;
    for (const path of ["source", "opening", "ancestor"]) await create("channels", { path, ...privateMark });

    // Let the product make real watchdog review issues, the sources whose follow-ups it serializes.
    const watched: Record<string, string> = {};
    for (const key of ["watchdog", "chain", "after", "single", "prerequisite"]) {
      watched[key] = await task(`Check the release (${key})`, { status: "done" });
      ok(await api("PUT", `/issues/${watched[key]}/watchdog`, { agentId: agent }));
    }
    const watchdog = async (key: string) => (await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, company),
      eq(issues.originKind, "task_watchdog"), eq(issues.originId, watched[key]!))))[0]?.id;
    const source = async (key: string) => {
      await untilDatabase("watchdog issue", async () => Boolean(await watchdog(key)), 60_000);
      const id = (await watchdog(key))!;
      // An open follow-up of the watchdog's task: the server makes the plan's first child wait for it.
      if (key === "after" || key === "single") {
        followUps[key] = ok(await api("POST", `/issues/${id}/children`, { title: `Earlier ${key}`, status: "todo" }), 201).id;
      }
      return id;
    };
    for (const key of ["correction", "failure", "session", "agent", "outside", "original", "finished", "handover", ...Object.keys(planChanges), "foreign",
      "watchdog", "chain", "after", "plain-session", "plain-run", "plain-person", "plain-channel"]) {
      const status = key === "chain" || key === "after" ? "todo" : "backlog";
      const drafts: Draft[] = [1, 2].map(n => ({ title: `${key} part ${n}`, status, ...(key.startsWith("plain") ? {} : privateMark) }));
      if (key === "plain-channel") drafts[1]!.channel = "source/later";
      if (key === "failure") drafts.push({ title: "Final part", status: "backlog", ...privateMark, assigneeAgentId: other });
      if (key === "handover") Object.assign(drafts[1]!, { status: "in_progress", assigneeAgentId: messenger,
        executionPolicy: { monitor: { nextCheckAt: "2040-01-01T00:00:00.000Z" } } });
      if (key === "stage") drafts[0]!.executionPolicy = reviewBy(randomUUID());
      const p = await plan(`Prepare ${key}`, drafts, watched[key] ? await source(key) : undefined);
      const first = await send(p, drafts, ["agent", "handover", "plain-run", "plain-person"].includes(key) ? agentSend : api);
      ok(first, 422);
      expect((await claim(p))?.childIssueIds, `${key}: ${JSON.stringify(first.body)}`).toHaveLength(1);
      partial[key] = p;
    }
    // A plan of one child is half made when that child fails: it is claimed, and has none.
    await withFailures(db, async failure => {
      const p = await plan("Prepare single", [{ title: failure, status: "todo", ...privateMark }], await source("single"));
      ok(await send(p), 500);
      expect((await claim(p))?.childIssueIds).toEqual([]);
      partial.single = p;

      const blocker = await task("Required before release", { status: "todo" });
      partial.prerequisite = await plan("Wait for release", [
        { title: failure + " prepare", status: "blocked", blockedByIssueIds: [blocker], ...privateMark },
        { title: "Deliver after preparation", status: "todo", ...privateMark },
        { title: "Archive after delivery", status: "backlog", ...privateMark },
      ], await source("prerequisite"));
      partial.review = await plan("Check before release", [
        { title: failure + " check", status: "backlog", executionPolicy: reviewBy(randomUUID()), ...privateMark },
      ]);
      const choices = Object.fromEntries(Object.entries(fields()).map(([key, [value]]) => [key, value])) as Draft;
      partial.fields = await plan("Compare the saved choices", [
        { title: failure + " first", status: "backlog", ...privateMark },
        { ...choices, ...privateMark },
        { title: "Check the change", status: "blocked", ...privateMark,
          assigneeUserId: owner.id, unblockDescriptor: { owner: "board", action: "Review" } },
      ]);
      for (const kind of ["omit", "change"]) {
        partial[kind] = await plan("Compare authors " + kind, [
          { title: failure + kind, status: "backlog", ...privateMark, createdByUserId: editor.id },
          { title: "Open " + kind, status: "backlog" },
        ]);
      }
      for (const retry of [partial.prerequisite, partial.review, partial.fields, partial.omit!, partial.change!]) {
        ok(await send(retry), 500);
        expect((await claim(retry))?.childIssueIds).toEqual([]);
      }
    });
    await server.stop();
    server = await startServerProcess(database.connectionString, home, port, "tasks.privacy");
  }, 4 * STARTUP_DEADLINE_MS);
  afterAll(async () => {
    await server?.stop();
    desk.close();
    await database?.cleanup();
    if (home) removeTestHome(home); // Skill folders in it are sealed read-only.
  }, 60_000);

  // Send in the specified order and wait for both requests to reach the contested write, not for elapsed time.
  async function race(lock: SQL, first: () => Promise<Reply>, second: () => Promise<Reply>) {
    const gate = await hold(db, lock);
    let finished = false;
    const a = first().finally(() => { finished = true; });
    let b: Promise<Reply>;
    try {
      const waiting = await waitForBlocker(db, gate.pid, 0, () => finished) || gate.pid;
      let answered = false;
      b = second().finally(() => { answered = true; });
      await untilDatabase("second request waits or returns", async () => answered || (await db.execute(sql`
        select pid from pg_stat_activity where pid <> ${waiting} and
          (${gate.pid} = any(pg_blocking_pids(pid)) or ${waiting} = any(pg_blocking_pids(pid)))`)).length > 0);
    } finally { await gate.release(); }
    return Promise.all([a, b]);
  }
  /** Ends the server's transaction by a real deadlock: it waits for `lock`, and then this session asks for a table it holds. */
  async function deadlocked(lock: SQL, table: string, start: () => Promise<Reply>) {
    const { answer } = await db.transaction(async tx => {
      const [session] = await tx.execute(sql`select pg_backend_pid() as pid`);
      // This session never looks for a deadlock, so PostgreSQL ends the server's transaction.
      await tx.execute(sql`set local deadlock_timeout = '1h'`);
      await tx.execute(lock);
      const answer = start();
      await waitForBlocker(db, Number((session as { pid: number }).pid));
      await tx.execute(sql`lock table ${sql.identifier(table)} in exclusive mode`);
      return { answer };
    });
    return answer;
  }
  const opening = (id: string) => () => api("PATCH", `/projects/${id}`, publish);
  const work = (id: string) => advisory(`agent-work:${id}`);
  async function retireDuring(sendRequest: () => Promise<Reply>) {
    const target = and(eq(agents.companyId, company), eq(agents.id, other));
    const [was] = await db.select({ status: agents.status }).from(agents).where(target);
    const gate = await hold(db, work(other));
    const result = sendRequest();
    let answered = false;
    result.then(() => { answered = true; });
    try {
      try {
        const waiting = await waitForBlocker(db, gate.pid, 0, () => answered);
        expect(waiting, "request reached the later agent's lock").toBeGreaterThan(0);
        await db.update(agents).set({ status: "terminated" }).where(target);
      } finally { await gate.release(); }
      ok(await result, 409);
    } finally { await db.update(agents).set({ status: was!.status }).where(target); }
  }

  it("N1 a marked create and a batch share one new channel", async () => {
    const channel = "morning-news";
    const [single, batch] = await race(work(agent),
      () => api("POST", `${companyPath()}/issues`, { title: "Private story", assigneeAgentId: agent, status: "backlog", channel, projectId: closed, ...privateMark }),
      () => api("POST", `${companyPath()}/issues/batch`, { channel, tasks: [{ title: "Open story" }] }));
    const first = ok(single, 201);
    ok(batch);
    expect(first.visibility).toBe("private");
    const rows = await db.select({ title: issues.title, visibility: issues.visibility }).from(issues).where(and(eq(issues.companyId, company), eq(issues.channelId, first.channelId)));
    expect(rows).toHaveLength(2);
    expect(rows).toContainEqual({ title: "Open story", visibility: "open" });
    expect(await db.select().from(activityLog).where(and(eq(activityLog.companyId, company), eq(activityLog.action, "channel.created"),
      sql`${activityLog.details}->>'path' = ${channel}`))).toHaveLength(1);
  });

  it("N2 creation gets the project before publication", async () => {
    const title = "early edition";
    const [made, opened] = await race(advisory(`issue-create:title:${company}:root:${title}`),
      () => api("POST", `${companyPath()}/issues`, { title, projectId: projects.create }), opening(projects.create!));
    expect(ok(made, 201).visibility).toBe("private");
    expect(ok(opened, 200).visibility).toBe("open");
  }, 60_000);

  it("N3 both edit forms inherit at the locked move, in either order; a private task stays private", async () => {
    for (const form of ["labels", "ordinary"]) {
      for (const order of ["first", "last", "private"]) {
        const key = `${form}-${order}`;
        const id = order === "private" ? tasks[form]! : await task(`Move ${key}`);
        const projectId = projects[key]!;
        const move = () => api("PATCH", `/issues/${id}`, { projectId, ...(form === "labels" ? { labels: { topic: "move" } } : {}) });
        const requests = order === "last" ? [move, opening(projectId)] as const : [opening(projectId), move] as const;
        const results = await race(advisory(`issue-privacy-tree:${company}`), requests[0], requests[1]);
        expect.soft(results.map(r => r.status), key).toEqual([200, 200]);
        const current = await read(id);
        const access = await nonMember(`/issues/${id}`);
        console.info("Move", key, current.visibility, access);
        expect.soft(current, key).toMatchObject({ projectId, visibility: order === "first" ? "open" : "private" });
        expect.soft(access, key).toBe(order === "first" ? 200 : 404);
      }
    }
  }, 150_000);

  it("N4 a marked move needs a private destination; a private task can be renamed", async () => {
    const toPrivate = await task("Move in");
    expect(ok(await api("PATCH", `/issues/${toPrivate}`, { ...privateMark, projectId: closed }), 200)).toMatchObject({ projectId: closed, ...privateMark });
    const second = await task("Do not move");
    expectRefused(await api("PATCH", `/issues/${second}`, { ...privateMark, projectId: open }));
    expect(await read(second)).toMatchObject({ projectId: null, ...publish });
    expect(ok(await api("PATCH", `/issues/${tasks.rename}`, { ...privateMark, title: "New name" }), 200)).toMatchObject({ title: "New name", ...privateMark });
  });

  it("N5 a marked edit cannot land after opening a task, project or channel", async () => {
    for (const editFirst of [false, true]) {
      const id = editFirst ? tasks.edit! : tasks.publish!;
      const path = `/issues/${id}`;
      const before = await read(id);
      const edit = () => api("PATCH", path, { ...privateMark, title: "Personal draft" });
      const release = () => api("PATCH", path, publish);
      const [first, last] = await race(row("issues", id), editFirst ? edit : release, editFirst ? release : edit);
      ok(first, 200);
      if (editFirst) ok(last, 200);
      else expect.soft(last).toMatchObject({ status: 403, body: { code: "settings_operator_managed" } });
      expect.soft(await read(id)).toMatchObject({ title: editFirst ? "Personal draft" : before.title, ...publish });
      expect.soft(await nonMember(path)).toBe(200);
    }
    const id = projects.edit!;
    const members = () => db.select().from(projectAccessMembers).where(and(eq(projectAccessMembers.companyId, company), eq(projectAccessMembers.projectId, id)));
    const before = await members();
    expect(before.some(member => member.subjectId === editor.id)).toBe(false);
    const path = `/projects/${id}`;
    ok(await server.api(editor.cookie, "GET", path), 200);
    const [opened, edit] = await race(row("projects", id), opening(id), () => server.api(editor.cookie, "PATCH", path, { ...privateMark, description: "Private description" }));
    ok(opened, 200);
    expect.soft(edit.status).toBe(403);
    expect.soft(ok(await api("GET", path))).toMatchObject({ description: null, ...publish });
    expect.soft(await members()).toEqual(before);
    expect.soft(await nonMember(path)).toBe(200);
    for (const name of ["opening", "ancestor"]) {
      const [channel] = await db.select().from(channels).where(and(eq(channels.companyId, company), eq(channels.path, name)));
      const target = name === "opening" ? name : `${name}/draft`;
      const url = `${companyPath()}/channels`;
      const [published, write] = await race(row("channels", channel!.id), () => api("POST", url, { path: name, ...publish }),
        () => api("POST", url, { path: target, ...privateMark, description: "Unpublished" }));
      ok(published, 201);
      expect.soft(write.status, name).toBe(403);
      const listed = ok(await server.api(reader.cookie, "GET", url));
      expect.soft(listed.items.find((item: any) => item.path === name)).toMatchObject({ ...publish, description: null });
      if (name !== target) expect.soft(await db.select().from(channels).where(and(eq(channels.companyId, company), eq(channels.path, target)))).toHaveLength(0);
    }
  }, 140_000);

  it("N6 a later agent retires; no claim, child or wake survives and a corrected plan works", async () => {
    const p = await plan("Write and publish", [
      { title: "Write", status: "todo", projectId: closed, ...privateMark, assigneeAgentId: agent },
      { title: "Publish", status: "backlog", assigneeAgentId: other },
    ]);
    const wakes = () => db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, company), eq(agentWakeupRequests.agentId, agent), sql`${agentWakeupRequests.payload}->>'mutation' = 'accepted_plan_decomposition'`));
    const before = await wakes();
    await retireDuring(() => send(p));
    expect.soft(await claim(p)).toBeUndefined();
    expect.soft(await childrenOf(p)).toHaveLength(0);
    expect.soft(await wakes()).toEqual(before);
    expect(ok(await send(p, [p.children[0]!, { ...p.children[1]!, assigneeAgentId: agent }]), 200).childIssueIds).toHaveLength(2);
  }, 60_000);

  it("N7 a project opens before the plan: reject the entire request, not the unmarked correction", async () => {
    const id = projects.plan!;
    const p = await plan("Opening before launch", [{ title: "First proof", status: "backlog" }, { title: "Second proof", status: "backlog", projectId: id, ...privateMark }]);
    const [opened, result] = await race(row("projects", id), opening(id), () => send(p));
    ok(opened, 200);
    expectRefused(result);
    expect(await claim(p)).toBeUndefined();
    expect(await childrenOf(p)).toHaveLength(0);
    expect(ok(await send(p, unmarked(p)), 200).childIssueIds).toHaveLength(2);
  }, 60_000);

  it("N8 a plan and a move of its source finish together", async () => {
    const p = await plan("Concurrent move", [{ title: "Check copy", status: "backlog", ...privateMark, projectId: closed, assigneeAgentId: agent }]);
    const [sent, move] = await race(work(agent), () => send(p), () => api("PATCH", `/issues/${p.id}`, { projectId: closed }));
    ok(sent, 200);
    ok(move, 200);
  }, 60_000);

  it("N9 corrects only marks in a half plan, keeps the first draft, and remembers the correction", async () => {
    const p = partial.correction!;
    const before = (await claim(p))!;
    expectRefused(await send(p));
    expect(await claim(p)).toEqual(before);
    ok(await send(p, unmarked(p).map(c => ({ ...c, title: c.title + " changed" }))), 409);
    const ids = ok(await send(p, unmarked(p)), 200).childIssueIds;
    expect(ids).toHaveLength(2);
    expect(ids[0]).toBe(before.childIssueIds[0]);
    expect((await read(ids[0])).visibility).toBe("private");
    expect((await read(ids[1])).visibility).toBe("open");
    expect((await claim(p))?.requestedChildren[0]).toEqual(before.requestedChildren[0]);
    expect(ok(await send(p, unmarked(p)), 200).childIssueIds).toEqual(ids);
    ok(await send(p), 409);
  });

  it("N10 a later failure leaves the first child and its entire claim untouched", async () => {
    const p = partial.failure!;
    const before = await claim(p);
    await retireDuring(() => send(p, unmarked(p)));
    expect(await claim(p)).toEqual(before);
    expect(await childrenOf(p)).toHaveLength(1);
    expect(ok(await send(p, unmarked(p)), 200).childIssueIds).toHaveLength(3);
  }, 60_000);

  it("N11 accepts another session or run and a real watchdog chain, not an outsider", async () => {
    const signedIn = await server.api(null, "POST", "/auth/sign-in/email", { email: owner.email, password });
    ok(signedIn, 200);
    const cookie = signedIn.setCookie.map(v => v.split(";")[0]).join("; ");
    expect(cookie === owner.cookie).toBe(false);
    const session: Api = (...args) => server.api(cookie, ...args);
    const stranger: Api = (...args) => server.api(outsider.cookie, ...args);
    const outside = partial.outside!;
    expect([403, 404]).toContain((await send(outside, unmarked(outside), stranger)).status);
    expect(await childrenOf(outside)).toHaveLength(1);
    for (const [key, by] of [["session", session], ["agent", agentSend], ["handover", api], ["watchdog", api]] as const) {
      const p = partial[key]!;
      const result = await send(p, unmarked(p), by);
      expect.soft(result.status, `${key}: ${JSON.stringify(result.body)}`).toBe(200);
      if (key === "watchdog" && result.status === 200) {
        const [first, last] = result.body.childIssueIds;
        expect((await read(last)).blockedBy).toContainEqual(expect.objectContaining({ id: first }));
      }
    }
  }, 60_000);

  it("N25 refuses a correction of a half plan that changes a dependency, a status or a review stage", async () => {
    const elsewhere = await task("Unrelated work");
    for (const [key, change] of Object.entries(planChanges)) {
      const p = partial[key]!;
      const before = (await claim(p))!;
      const [first, last] = unmarked(p);
      const changed = await send(p, change(first!, last!, { made: before.childIssueIds[0]!, elsewhere }));
      const made = await childrenOf(p);
      console.info("Changed plan", key, changed.status, "children:", made.length);
      expect.soft(changed.status, key).toBe(409);
      expect.soft(await claim(p), key).toEqual(before);
      expect.soft(made, key).toHaveLength(1);
      // Without the change, the same plan still finishes.
      const finished = await send(p, unmarked(p));
      expect.soft(finished.status, `${key}: ${JSON.stringify(finished.body)}`).toBe(200);
      expect.soft(finished.body.childIssueIds?.[0], key).toBe(before.childIssueIds[0]);
    }
  }, 60_000);

  it("N26 corrects a chained plan by what its caller sent, not by the server's chain", async () => {
    const p = partial.chain!;
    const before = (await claim(p))!;
    const [made] = before.childIssueIds;
    const [first, last] = unmarked(p);
    // The chain already makes the last child wait for the first, but its caller had not asked for that.
    const changed = await send(p, [first!, { ...last!, blockedByIssueIds: [made!] }]);
    console.info("Changed chained plan:", changed.status);
    expect.soft(changed.status).toBe(409);
    expect.soft(await claim(p)).toEqual(before);
    for (const key of ["chain", "after", "single"]) {
      const chained = partial[key]!;
      // The follow-up that the first child waits for is finished by now in one plan, and still open in the other.
      if (key === "after") ok(await api("PATCH", `/issues/${followUps.after}`, { status: "done" }), 200);
      const result = await send(chained, unmarked(chained));
      console.info("Corrected chained plan:", key, result.status);
      expect.soft(result.status, `${key}: ${JSON.stringify(result.body)}`).toBe(200);
      if (result.status !== 200) continue;
      const ids = result.body.childIssueIds as string[];
      expect.soft(ids).toHaveLength(chained.children.length);
      const waits = async (id: string) => (await read(id)).blockedBy.map((item: { id: string }) => item.id);
      if (key === "chain") expect.soft(ids[0]).toBe(made);
      if (key === "single") expect.soft(await waits(ids[0]!)).toEqual([followUps.single]);
      else expect.soft(await waits(ids[1]!), key).toEqual([ids[0]]);
    }
  }, 60_000);

  it("N30 a chain between drafts does not make the first child's own prerequisite optional", async () => {
    const p = partial.prerequisite!;
    const before = (await claim(p))!;
    const [first, second, third] = unmarked(p);
    const result = await send(p, [{ title: first!.title, status: "todo" }, second!, third!]);
    const saved = await claim(p);
    const written = await db.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.companyId, company), eq(issues.title, first!.title)));
    const child = written.length ? await read(written[0]!.id) : null;
    console.info("Dropped prerequisite", result.status, "children", saved?.childIssueIds.length,
      "first status", child?.status, "blockers", child?.blockedBy.length);
    expect(result.status).toBe(409);
    expect(saved).toEqual(before);
    expect(written).toHaveLength(0);
    for (const edit of [{ title: first!.title, status: "blocked" }, { ...first!, status: "todo" }]) {
      ok(await send(p, [edit, second!, third!]), 409);
      expect(await claim(p)).toEqual(before);
    }
    // The server overwrote both later statuses. Omit one and change one: neither can displace "blocked".
    const ids = ok(await api("POST", p.endpoint, { acceptedPlanRevisionId: p.revisionId,
      children: [first, { title: second!.title }, { ...third, status: "todo" }],
    }), 200).childIssueIds;
    const corrected = (await claim(p))!;
    for (const [i, blocker] of [first!.blockedByIssueIds![0], ids[0], ids[1]].entries()) {
      expect(corrected.requestedChildren[i]).toMatchObject({ status: "blocked", blockedByIssueIds: [blocker] });
      expect(await read(ids[i])).toMatchObject({ status: "blocked", blockedBy: [{ id: blocker }] });
    }
  });

  it("N31 a review without its stage id keeps the saved id in the claim and child", async () => {
    const p = partial.review!;
    const before = (await claim(p))!;
    const policy = before.requestedChildren[0]!.executionPolicy;
    const [first] = unmarked(p);
    const participant = { type: "user", userId: owner.id };
    for (const stage of [
      { id: randomUUID(), type: "review", participants: [participant] },
      { type: "review", participants: [{ ...participant, id: randomUUID() }] },
    ]) {
      ok(await send(p, [{ ...first!, executionPolicy: { stages: [stage] } }]), 409);
      expect(await claim(p)).toEqual(before);
    }
    const result = await send(p, [{ ...first!, executionPolicy: {
      stages: [{ type: "review", participants: [participant] }],
    } }]);
    const [id] = ok(result, 200).childIssueIds;
    const saved = (await claim(p))!.requestedChildren[0]!.executionPolicy;
    const child = await read(id);
    expect.soft(saved, "policy in claim").toEqual(policy);
    expect.soft(child.executionPolicy, "policy on child").toEqual(policy);
  });

  it("N32 refuses each omitted or changed choice, without changing the claim or creating any child", async () => {
    const p = partial.fields!;
    const before = (await claim(p))!;
    const rows = [fields(), {
      assigneeUserId: [owner.id, editor.id], unblockDescriptor: [{ owner: "board", action: "Review" }, { owner: "board", action: "Release" }],
    }];
    for (const [index, row] of rows.entries()) {
      for (const [field, [, changed]] of Object.entries(row)) {
        for (const value of [undefined, changed]) {
          const children = unmarked(p);
          children[index + 1] = { ...children[index + 1]!, [field]: value };
          const result = await send(p, children);
          const label = field + (value === undefined ? " omitted" : " changed");
          console.info(label, result.status);
          expect(result.status, label + ": " + JSON.stringify(result.body)).toBe(409);
          expect(await claim(p), label).toEqual(before);
        }
      }
    }
    expect(await childrenOf(p)).toHaveLength(0);
  }, 60_000);

  it("N33 permits only removing marks; the authenticated author, not an input field, identifies the new child", async () => {
    for (const kind of ["omit", "change"]) {
      const p = partial[kind]!;
      const before = (await claim(p))!;
      const [first, last] = unmarked(p);
      ok(await send(p, [first!, { ...last!, ...privateMark }]), 409);
      expect(await claim(p)).toEqual(before);
      const correction = { ...first!, createdByUserId: kind === "omit" ? undefined : reader.id,
        visibility: kind === "omit" ? undefined : "open" };
      const [id] = ok(await send(p, [correction, last!]), 200).childIssueIds;
      const expected = { createdByUserId: owner.id, visibility: "open" };
      expect((await claim(p))!.requestedChildren[0]).toMatchObject(expected);
      expect(await read(id)).toMatchObject(expected);
    }
  });

  it("N27 refuses another company's project edit and plan correction, and changes no row", async () => {
    // Not made by the author: a claim holds its sender's companies, so a later case could not send the same request again.
    const { id: elsewhere } = ok(await server.api(editor.cookie, "POST", "/companies", { name: "Another newsroom" }), 201);
    const stranger = await signUp(server, "stranger");
    await db.insert(companyMemberships).values({ companyId: elsewhere, principalType: "user", principalId: stranger.id, status: "active", membershipRole: "owner" });
    const theirs: Api = (...args) => server.api(stranger.cookie, ...args);
    ok(await theirs("POST", `/companies/${elsewhere}/projects`, { name: "Their project" }), 201);
    const p = partial.foreign!;
    const rows = async () => ({
      projects: await db.select().from(projectRows).where(eq(projectRows.companyId, company)).orderBy(projectRows.id),
      claim: await claim(p), children: await childrenOf(p),
    });
    const before = await rows();
    for (const id of [closed, open]) {
      for (const edit of [{ ...privateMark, description: "Taken over" }, { ...publish, name: "Taken over" }]) {
        const result = await theirs("PATCH", `/projects/${id}`, edit);
        console.info("Another company's project edit", JSON.stringify(edit), result.status);
        expect.soft([403, 404]).toContain(result.status);
      }
    }
    for (const children of [p.children, unmarked(p)]) {
      const result = await send(p, children, theirs);
      console.info("Another company's plan correction", result.status);
      expect.soft([403, 404]).toContain(result.status);
    }
    expect(await rows()).toEqual(before);
    // The same two requests work for the company's own editor and author.
    ok(await api("PATCH", `/projects/${closed}`, { ...privateMark, description: "Our own words" }), 200);
    ok(await send(p, unmarked(p)), 200);
  }, 60_000);

  it("N28 a deadlock logs its code and no text, in the request and in the work after a task's run", async () => {
    const title = `text-${randomUUID()}`;
    const path = `${companyPath()}/issues`;
    const from = server.log.length;
    const body = { title, description: `About ${title}`, projectId: closed, ...privateMark };
    const refused = await deadlocked(row("projects", closed), "issues", () => api("POST", path, body));
    expect(refused.status).toBe(500);
    expect.soft((await requestLog(server, from, "POST", path, 500)).errorContext.code).toBe("40P01");
    // The server writes a summary of the task when its run ends. End that write by a deadlock too.
    // Only this task's summary waits for the case, not one that another task's run writes meanwhile.
    await db.transaction(async tx => {
      await tx.execute(sql.raw(`create function hold_summary() returns trigger language plpgsql as $$
        begin
          if position('${title}' in new.body) > 0 then perform pg_advisory_xact_lock(hashtextextended('${title}', 0)); end if;
          return new;
        end $$`));
      await tx.execute(sql`create trigger hold_summary before insert on document_revisions for each row execute function hold_summary()`);
    });
    try {
      const made = await deadlocked(advisory(title), "documents", () => api("POST", path, { ...body, status: "todo", assigneeAgentId: agent }));
      const { id } = ok(made, 201);
      const line = await server.readLog(from, text => text.includes("failed to refresh issue continuation summary") && text.includes(id));
      console.info("Text in the summary's log line:", line.includes(title));
      expect.soft(JSON.parse(line).err.code).toBe("40P01");
      expect(server.log.slice(from).filter(text => text.includes(title)).length, "lines with the task's text").toBe(0);
    } finally { await db.execute(sql`drop function hold_summary() cascade`); }
  }, 60_000);

  it("N29 a plan without a private mark is whole too, and one half made before the key is finished by anyone who may send it", async () => {
    const fresh = await plan("Two steps", [{ title: "First step", status: "backlog" }, { title: "Second step", status: "backlog", projectId: closed }]);
    expect((await deadlocked(row("projects", closed), "issues", () => send(fresh))).status).toBe(500);
    console.info("Plan without a mark after a deadlock:", (await claim(fresh))?.status ?? "no claim", (await childrenOf(fresh)).length, "children");
    expect.soft(await claim(fresh)).toBeUndefined();
    expect.soft(await childrenOf(fresh)).toHaveLength(0);

    const signedIn = await server.api(null, "POST", "/auth/sign-in/email", { email: owner.email, password });
    ok(signedIn, 200);
    const cookie = signedIn.setCookie.map(v => v.split(";")[0]).join("; ");
    const session: Api = (...args) => server.api(cookie, ...args);
    const half = partial["plain-session"]!;
    const before = await claim(half);
    ok(await send(half, half.children.map(c => ({ ...c, title: c.title + " changed" })), session), 409);
    expect(await claim(half)).toEqual(before);
    for (const [name, p, by] of [["a new sign-in, fresh", fresh, session], ["a new sign-in", half, session],
      ["the agent's next run", partial["plain-run"]!, agentSend], ["a person, after an agent's run", partial["plain-person"]!, api]] as const) {
      const first = (await claim(p))?.childIssueIds[0];
      const result = await send(p, p.children, by);
      console.info("Plan without a mark, sent again by", name, result.status);
      expect.soft(result.status, `${name}: ${JSON.stringify(result.body)}`).toBe(200);
      expect.soft(result.body.childIssueIds ?? [], name).toHaveLength(2);
      if (first) expect.soft(result.body.childIssueIds?.[0], name).toBe(first);
    }
    // Its second child names a channel that is still to be made under a private one: make it, then send the same plan.
    const filed = partial["plain-channel"]!;
    ok(await send(filed, filed.children, session), 422);
    await create("channels", { path: "source/later" });
    const result = await send(filed, filed.children, session);
    expect.soft(result.status, JSON.stringify(result.body)).toBe(200);
    if (result.status === 200) expect((await read(result.body.childIssueIds[1])).visibility).toBe("private");
  }, 90_000);

  // The agent waits on a local HTTP response so the session is opened against a live run.
  async function gatewayWrites(name: string, failure: string) {
    const gate = createServer();
    await new Promise<void>(resolve => gate.listen(0, "127.0.0.1", resolve));
    let release: (() => void) | undefined;
    const arrival = new Promise<string>(resolve => gate.once("request", (req, res) => {
      release = () => res.writeHead(204).end();
      resolve(req.url!.slice(1));
    }));
    try {
      const { id: agentId } = await create("agents", {
        name: "Correspondent", role: "general", adapterType: "process",
        adapterConfig: { command: process.execPath, args: ["-e",
          `fetch("http://127.0.0.1:${(gate.address() as AddressInfo).port}/" + process.env.PAPERCLIP_RUN_ID)`] },
      });
      const { connectionId } = await create("tools/apps/connect", {
        galleryKey: `plugin-${Buffer.from(name).toString("hex")}-default`, connectionMethodKey: "default",
      });
      const { catalog } = ok(await api("GET", `/tool-connections/${connectionId}/catalog`));
      expect(catalog).toHaveLength(1);
      await create(`tools/apps/${connectionId}/finish`, { enabledCatalogEntryIds: [catalog[0].id], access: { agentIds: [agentId] } });
      const issueId = await task("Write the column", { status: "todo", assigneeAgentId: agentId });
      const session = await api("POST", "/tool-gateway/sessions", { companyId: company, agentId, issueId, runId: await arrival });
      expect(session.status).toBe(201);
      const write = (title: string, visibility?: string) => server.api(null, "POST", "/tool-gateway/tools/call", {
        tool: `${name}:file`, parameters: { companyId: company, actorUserId: owner.id, title, visibility },
      }, { "x-paperclip-tool-gateway-token": session.body.token });
      ok(await write("Public column"), 200);
      const title = "Personal column";
      const refused = await write(title, "private");
      expect.soft(refused.status, "agent gateway refusal").toBe(403);
      expect.soft(refused.body.code).toBe("settings_operator_managed");
      expect.soft(await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, company), eq(issues.title, title)))).toHaveLength(0);
      const from = server.log.length;
      expect((await write(failure)).status).toBe(500);
      const logged = await server.readLog(from, line => line.includes("Tool gateway request failed"));
      expect.soft(logged.includes(failure), "gateway error log").toBe(false);
    } finally {
      release?.();
      gate.close();
    }
  }

  async function backgroundWrites(failure: string) {
    const name = "example.background";
    await installReporter(api, home, name, company, closed, owner.id, other, failure);
    const path = `/plugins/${name}`;
    ok(await api("POST", `${path}/config`, { companyId: company, configJson: {} }));
    const jobs = ok(await api("GET", `${path}/jobs`)) as unknown as { id: string; jobKey: string }[];
    const trigger = async (key: string, message: string) => {
      const job = jobs.find(entry => entry.jobKey === key);
      expect(job, key).toBeDefined();
      const start = server.log.length;
      ok(await api("POST", `${path}/jobs/${job!.id}/trigger`, {}));
      const logged = await server.readLog(start, line => line.includes(message));
      expect.soft(logged.includes(failure), message).toBe(false);
    };
    const start = server.log.length;
    await trigger("report", "plugin job failed");
    const report = await server.readLog(start, line => line.includes("Report write failed"));
    expect.soft(JSON.parse(report).receivedTitle, "the worker received the original error").toBe(true);
    expect.soft(report.includes(failure), "nested warning metadata").toBe(false);
    expect.soft(server.log.slice(start).some(line => line.includes("Mailbox is full") && line.includes("orders")),
      "the plugin's own words survive").toBe(true);
    await trigger("background", "Unhandled rejection");
    await trigger("session", "Failed to handle session event notification");
    const from = server.log.length;
    await task("Request a report");
    const eventLog = await server.readLog(from, line => line.includes("Event handler") && line.includes("issue.created"));
    expect.soft(eventLog.includes(failure), "event error log").toBe(false);
  }

  it("N16 failed writes keep the route and status, never the request text", async () => {
    const c = companyPath();
    const name = "example.scribe";
    await installWriter(api, home, name, "create");
    const start = server.log.length;
    const markers: string[] = [];
    const marker = () => { const word = `text-${randomUUID()}`; markers.push(word); return word; };
    const write = async (method: string, path: string, body: object, expected: number) => {
      const from = server.log.length;
      const result = await api(method, path, body);
      const line = await requestLog(server, from, method, path, result.status);
      const label = `${method} ${path} (${expected})`;
      expect.soft(result.status, label).toBe(expected);
      if (expected === 403) expect.soft(result.body.code, label).toBe("settings_operator_managed");
      expect.soft(line.reqBody === "[REDACTED]", label).toBe(true);
    };
    const submit = (path: string, body: object, expected: number) => write("POST", path, body, expected);
    const patch = (path: string, body: object, expected: number) => write("PATCH", path, body, expected);
    const childPath = `/issues/${await task("Parent for logging")}/children`;
    const editPath = `/issues/${await task("Edit for logging")}`;
    const plans = await Promise.all(["refused", "wrong revision", "database error"].map(label => plan(`Log ${label}`, [])));
    const decompose = (index: number, title: string, status: number, projectId?: string) => {
      const p = plans[index]!;
      return submit(p.endpoint, { acceptedPlanRevisionId: index === 1 ? randomUUID() : p.revisionId,
        children: [{ title, projectId, status: "backlog", ...privateMark }] }, status);
    };
    const action = (title: string, visibility: string, status: number) => submit(`/plugins/${name}/actions/file`,
      { companyId: company, params: { companyId: company, actorUserId: owner.id, title, visibility } }, status);
    await submit(`${c}/issues`, { title: marker(), ...privateMark }, 403);
    await submit(childPath, { title: marker(), ...privateMark }, 403);
    await decompose(0, marker(), 403);
    await patch(editPath, { title: marker(), ...privateMark }, 403);
    await patch(`/projects/${open}`, { description: marker(), ...privateMark }, 403);
    await submit(`${c}/channels`, { path: marker(), ...privateMark }, 403);
    await action(marker(), "private", 403);
    await submit(`${c}/issues`, { title: marker(), projectId: randomUUID() }, 404);
    await submit(childPath, { title: marker(), projectId: randomUUID() }, 404);
    await decompose(1, marker(), 422);
    await patch(editPath, { title: marker(), parentId: randomUUID() }, 404);
    await patch(`/projects/${closed}`, { description: marker(), visibility: "invalid" }, 400);
    await submit(`${c}/channels`, { description: marker(), path: ".." }, 400);
    for (const idempotencyKey of [undefined, randomUUID()]) {
      await submit(`${c}/projects`, { name: marker(), idempotencyKey, ...privateMark }, 403);
      await submit(`${c}/projects`, { description: marker(), idempotencyKey }, 400);
    }
    await withFailures(db, async failure => {
      markers.push(failure);
      await submit(`${c}/issues`, { title: failure, ...privateMark, projectId: closed }, 500);
      await submit(`/issues/${privateTask}/children`, { title: failure, ...privateMark }, 500);
      await decompose(2, failure, 500, closed);
      await patch(`/issues/${privateTask}`, { title: failure, ...privateMark }, 500);
      for (const idempotencyKey of [undefined, randomUUID()]) await submit(`${c}/projects`, { name: failure, idempotencyKey }, 500);
      await patch(`/projects/${closed}`, { description: failure, ...privateMark }, 500);
      await submit(`${c}/channels`, { path: `source/${failure}` }, 500);
      const from = server.log.length;
      await action(failure, "open", 502);
      const host = await server.readLog(from, line => line.includes("host handler error") && line.includes("issues.create"));
      expect.soft(host.includes("P0707")).toBe(true);
      await backgroundWrites(failure);
      await gatewayWrites(name, failure);
    });
    const written = server.log.slice(start).join("\n");
    expect(markers.filter(word => written.includes(word))).toEqual([]);
  }, 120_000);

  it("N12 after removing the key a partial plan finishes and the corrected one replays", async () => {
    const finished = partial.finished!;
    const ids = ok(await send(finished, unmarked(finished)), 200).childIssueIds;
    await server.stop();
    server = await startServerProcess(database.connectionString, home, port);
    const original = ok(await send(partial.original!), 200);
    expect((await read(original.childIssueIds[1])).visibility).toBe("private");
    expect(ok(await send(finished, unmarked(finished)), 200).childIssueIds).toEqual(ids);
    expect((await read(await task("Private again", privateMark))).visibility).toBe("private");
  }, 2 * STARTUP_DEADLINE_MS);
});
