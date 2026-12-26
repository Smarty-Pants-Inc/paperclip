import { randomBytes, randomUUID } from "node:crypto";
import { cp, mkdir, mkdtemp, readFile, realpath, symlink, writeFile } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, agentWakeupRequests, companyMemberships, createDb, instanceUserRoles, issues, scheduledBoardPosts, heartbeatRuns, recordRequirements,
  companySkills, companySkillSources, projectSkillSources, companySkillVersions, companySkillTestRuns, projects } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import {
  acceptPlan, expectRefused, freePort, hold, installWriter, REFUSED, requestLog, signUp, startServerProcess,
  STARTUP_DEADLINE_MS, untilDatabase, waitForBlocker, withFailures, type ServerProcess,
} from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// An operator who sets `tasks.privacy` in PAPERCLIP_HIDDEN_SETTINGS turns new private work off: no request may start a
// task, project or channel that is private by its own mark, whoever sends it. Work that inherits privacy, private work
// that already stands, its readers and "Make public" do not change, and a server without the key behaves as before.
// The real server runs as its own process in authenticated mode, first without the key, then restarted on the same database.
// The last restart takes the key out again. See the companion file for concurrent writes.

// The command a process agent runs: in its own run, it asks the server for the task it is sent for, with the run's key,
// and reports the server's answer to the test. A run that no case waits for asks for nothing.
const ERRAND = `(async () => {
  const task = await (await fetch(process.env.ERRAND_SINK)).json();
  if (!task) return;
  const created = await fetch(process.env.PAPERCLIP_API_URL + "/api/companies/" + process.env.PAPERCLIP_COMPANY_ID + "/issues", {
    method: "POST", headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json" },
    body: JSON.stringify({ title: "Errand " + process.env.PAPERCLIP_RUN_ID, ...task }) });
  await fetch(process.env.ERRAND_SINK, { method: "POST", body: JSON.stringify({ runId: process.env.PAPERCLIP_RUN_ID, status: created.status, body: await created.text() }) });
})();`;

/** Where each agent's run gets its errand, by path, and reports; the test waits on that request, not on a clock. */
function errandSink() {
  type Answer = { runId: string; status: number; body: Record<string, any> };
  const errands: Array<{ path: string; task: object; sent?: true; report: (answer: Answer) => void }> = [];
  const server = createHttpServer(async (req, res) => {
    if (req.method === "GET") {
      const errand = errands.find((entry) => entry.path === req.url && !entry.sent);
      if (errand) errand.sent = true;
      return res.end(JSON.stringify(errand?.task ?? null));
    }
    let text = "";
    for await (const chunk of req) text += chunk;
    res.writeHead(204).end();
    const answer = JSON.parse(text) as { runId: string; status: number; body: string };
    let body: Record<string, any> = {};
    try { body = JSON.parse(answer.body); } catch { body = { text: answer.body }; }
    const index = errands.findIndex((entry) => entry.path === req.url && entry.sent);
    errands.splice(index, 1)[0]!.report({ runId: answer.runId, status: answer.status, body });
  });
  return {
    server,
    next: (task: object = { visibility: "private" }, path = "/") =>
      new Promise<Answer>((report) => { errands.push({ path, task, report }); }),
    /** The configuration of an agent that runs the errands of `path`. */
    agentConfig: (path = "/") => ({ command: process.execPath, args: ["-e", ERRAND],
      env: { ERRAND_SINK: `http://127.0.0.1:${(server.address() as AddressInfo).port}${path}` } }),
  };
}

describe("the operator's tasks.privacy key, on the running server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let port: number;
  let server: ServerProcess;
  const people: Record<"ada" | "ben" | "cy", { id: string; cookie: string }> = {} as never;
  let companyId = "";
  // Made while the key was not set, and read again once it is.
  const standing: Record<string, any> = {};
  const sink = errandSink();
  const privateProjectRequest = { name: "Private project", visibility: "private", idempotencyKey: randomUUID() };
  /** A person starts the agent's run by hand; the run asks for a private task for that person. */
  const errand = async (who: keyof typeof people) => {
    const answer = sink.next();
    const invoked = await as(who)("POST", `/agents/${standing.errandAgentId}/heartbeat/invoke`, {});
    expect(invoked.status, JSON.stringify(invoked.body)).toBeLessThan(300);
    return answer;
  };

  const count = async (title: string) =>
    Number((await db.select({ n: sql<number>`count(*)::int` }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, title))))[0]!.n);
  const personalProjects = async (userId: string) =>
    (await db.select({ id: projects.id }).from(projects).where(and(eq(projects.companyId, companyId), eq(projects.personalOwnerUserId, userId)))).length;
  const as = (who: keyof typeof people) => (method: string, path: string, body?: unknown) => server.api(people[who].cookie, method, path, body);
  /** Installs a local plugin whose worker, built with the SDK at `sdk`, makes a task private in its action. */
  const installVisibilityPlugin = async (name: string, sdk: URL) => {
    const root = join(home, name);
    await mkdir(root);
    await writeFile(join(root, "package.json"), JSON.stringify({
      name, version: "1.0.0", type: "module", paperclipPlugin: { manifest: "./manifest.js", worker: "./worker.js" },
    }));
    const manifest = {
      id: name, apiVersion: 1, version: "1.0.0", displayName: "Visibility", description: "Change task visibility",
      author: "Example", categories: ["automation"], capabilities: ["issues.update"], entrypoints: { worker: "./worker.js" },
    };
    await writeFile(join(root, "manifest.js"), `export default ${JSON.stringify(manifest)};`);
    await writeFile(join(root, "worker.js"), `
      import { definePlugin, runWorker } from ${JSON.stringify(sdk.href)};
      runWorker(definePlugin({ async setup(ctx) {
        ctx.actions.register("mark-private", ({ issueId, companyId }) =>
          ctx.issues.update(issueId, { visibility: "private" }, companyId));
        ctx.actions.register("fail-after-refusal", async ({ issueId, companyId }) => {
          try {
            return await ctx.issues.update(issueId, { visibility: "private" }, companyId);
          } catch (err) {
            if (err.data?.refusal !== "settings_operator_managed") throw err;
          }
          throw new Error("Report generation failed");
        });
      } }), import.meta.url);
    `);
    const installed = await as("ada")("POST", "/plugins/install", { packageName: root, isLocalPath: true });
    expect(installed.status, JSON.stringify(installed.body)).toBe(200);
    expect(installed.body.status).toBe("ready");
  };
  /** Calls the plugin's action on a new open task; returns its answer and the task and its child as read after it. */
  const markPrivateByPlugin = async (name: string, actionName = "mark-private") => {
    const ada = as("ada");
    const task = await ada("POST", `/companies/${companyId}/issues`, { title: `Plugin task (${name})` });
    expect(task.status).toBe(201);
    const child = await ada("POST", `/issues/${task.body.id}/children`, { title: `Plugin child (${name})` });
    expect(child.status).toBe(201);
    const action = await ada("POST", `/plugins/${name}/actions/${actionName}`, { companyId, params: { issueId: task.body.id } });
    return { action, task: (await ada("GET", `/issues/${task.body.id}`)).body, child: (await ada("GET", `/issues/${child.body.id}`)).body };
  };
  /** A plan accepted on a new open task in the open project: its decomposition endpoint and the accepted revision. */
  const acceptedPlan = async (title: string) => {
    const ada = as("ada");
    const source = await ada("POST", `/companies/${companyId}/issues`, { title, projectId: standing.openProjectId });
    expect(source.status, JSON.stringify(source.body)).toBe(201);
    return acceptPlan(ada, source.body.id);
  };

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "private-work-switch-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-private-work-switch-");
    db = createDb(database.connectionString);
    port = await freePort();
    server = await startServerProcess(database.connectionString, home, port);
    for (const name of ["ada", "ben", "cy"] as const) people[name] = await signUp(server, name);
    // The first instance admin, then a company of three made-up people.
    await db.insert(instanceUserRoles).values({ userId: people.ada.id, role: "instance_admin" });
    const company = await as("ada")("POST", "/companies", { name: "Private work test" });
    expect(company.status, JSON.stringify(company.body)).toBe(201);
    companyId = company.body.id as string;
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: people.ben.id, status: "active", membershipRole: "owner" },
      { companyId, principalType: "user", principalId: people.cy.id, status: "active", membershipRole: "member" },
    ]);
    const [agent] = await db.insert(agents).values({ companyId, name: "Dashboard helper", role: "general", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {} }).returning();
    standing.agentId = agent!.id;
    await new Promise<void>((resolve) => sink.server.listen(0, "127.0.0.1", resolve));
    const [errandAgent] = await db.insert(agents).values({ companyId, name: "Errand runner", role: "general", adapterType: "process",
      adapterConfig: sink.agentConfig(), runtimeConfig: {} }).returning();
    standing.errandAgentId = errandAgent!.id;

    // Without the key, as today: each kind of private thing is made.
    const ada = as("ada");
    const openProject = await ada("POST", `/companies/${companyId}/projects`, { name: "Open project" });
    expect(openProject.status, JSON.stringify(openProject.body)).toBe(201);
    const privateProject = await ada("POST", `/companies/${companyId}/projects`, privateProjectRequest);
    expect(privateProject.status, JSON.stringify(privateProject.body)).toBe(201);
    expect(privateProject.body.visibility).toBe("private");
    // Published by the accepted-plan case below, so no other case files work in it.
    const launchProject = await ada("POST", `/companies/${companyId}/projects`, { name: "Launch project", visibility: "private" });
    expect(launchProject.status, JSON.stringify(launchProject.body)).toBe(201);
    standing.launchProjectId = launchProject.body.id;
    const privateTask = await ada("POST", `/companies/${companyId}/issues`,
      { title: "Standing private task", description: "Only its owner reads this.", visibility: "private" });
    expect(privateTask.status, JSON.stringify(privateTask.body)).toBe(201);
    expect(privateTask.body.visibility).toBe("private");
    const toPublish = await ada("POST", `/companies/${companyId}/issues`, { title: "Standing private task to publish", visibility: "private" });
    expect(toPublish.status, JSON.stringify(toPublish.body)).toBe(201);
    const openTask = await ada("POST", `/companies/${companyId}/issues`, { title: "Standing open task" });
    expect(openTask.status, JSON.stringify(openTask.body)).toBe(201);
    expect(openTask.body.visibility).toBe("open");
    const privateChannel = await ada("POST", `/companies/${companyId}/channels`, { path: "standing-private", visibility: "private" });
    expect(privateChannel.status, JSON.stringify(privateChannel.body)).toBeLessThan(300);
    const openChannel = await ada("POST", `/companies/${companyId}/channels`, { path: "standing-open" });
    expect(openChannel.status, JSON.stringify(openChannel.body)).toBeLessThan(300);
    const firstPost = await ada("POST", `/companies/${companyId}/channels/posts`, { channel: "standing-open", title: "Open channel task", text: "In an open channel." });
    expect(firstPost.status, JSON.stringify(firstPost.body)).toBeLessThan(300);
    const flag = await ada("PATCH", "/instance/settings/experimental", { enableResponsibilities: true, enableAgentChat: true });
    expect(flag.status, JSON.stringify(flag.body)).toBe(200);
    const dashboard = await ada("POST", `/companies/${companyId}/responsibility-dashboard/conversation`, { mode: "create", agentId: standing.agentId });
    expect(dashboard.status, JSON.stringify(dashboard.body)).toBeLessThan(300);
    Object.assign(standing, {
      openProjectId: openProject.body.id, privateProjectId: privateProject.body.id, privateTask: privateTask.body,
      toPublishId: toPublish.body.id, openTaskId: openTask.body.id,
    });
    const asked = await errand("ada");
    expect(asked.status, JSON.stringify(asked.body)).toBe(201);
    expect(asked.body.visibility).toBe("private");
    expect(await personalProjects(people.ada.id)).toBe(1);
    expect((await db.select().from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.title, "Create my dashboard"))))[0]?.visibility).toBe("private");

    standing.channelId = privateChannel.body.id;
    standing.keyed = await post(`/companies/${companyId}/issues`, replayBody);
    const original = await conversations("Current releases");
    for (const [path, input] of original) {
      const opened = await post(path, input);
      if (path.endsWith("bar-conversation")) standing.barIssueId = opened.conversation.issueId;
    }
    standing.bar = original[0];
    standing.reviews = await prepareReviews();
    standing.skills = await prepareSkills();
    await post(`/companies/${companyId}/schedules`, { target: "standing-private", message: scheduledTitle, in: "1d", post: true });

    // The operator sets the key; the server restarts on the same database.
    await server.stop();
    // Make the existing schedule due for the next process, not the one which created it.
    await db.update(scheduledBoardPosts).set({ nextRunAt: new Date() })
      .where(and(eq(scheduledBoardPosts.companyId, companyId), eq(scheduledBoardPosts.message, scheduledTitle)));
    server = await startServerProcess(database.connectionString, home, port, "tasks.privacy");
  }, 3 * STARTUP_DEADLINE_MS);
  afterAll(async () => {
    await server?.stop();
    await new Promise<void>((resolve) => sink.server.close(() => resolve()));
    await database?.cleanup();
    if (home) removeTestHome(home); // Skill folders in it are sealed read-only.
  }, 60_000);

  it("K1 names the key in health", async () => {
    const health = await server.api(null, "GET", "/health");
    expect(health.status).toBe(200);
    expect(health.body.hiddenSettings).toContain("tasks.privacy");
  });

  it("K2 refuses a person's new private task, makes nothing, and makes no personal project", async () => {
    const ben = as("ben");
    expectRefused(await ben("POST", `/companies/${companyId}/issues`, { title: "Ben's private task", visibility: "private" }));
    expectRefused(await ben("POST", `/companies/${companyId}/issues`,
      { title: "Ben's private task in an open project", visibility: "private", projectId: standing.openProjectId }));
    expect(await count("Ben's private task")).toBe(0);
    expect(await count("Ben's private task in an open project")).toBe(0);
    expect(await personalProjects(people.ben.id)).toBe(0);
  });

  it("K3 refuses an agent's private task for the person who started its run, with the same answer", async () => {
    const before = Number((await db.select({ n: sql<number>`count(*)::int` }).from(issues)
      .where(and(eq(issues.companyId, companyId), sql`${issues.title} like 'Errand %'`)))[0]!.n);
    const from = server.log.length;
    const asked = await errand("ada");
    expect(asked.status, JSON.stringify(asked.body)).toBe(REFUSED.status);
    const entry = await requestLog(server, from, "POST", `/companies/${companyId}/issues`, 403);
    expect(entry.reqBody).toBe("[REDACTED]");
    expect(server.log.slice(from).join("\n")).not.toContain("Errand " + asked.runId);
    expect(JSON.stringify(asked.body)).toContain(REFUSED.code);
    const after = Number((await db.select({ n: sql<number>`count(*)::int` }).from(issues)
      .where(and(eq(issues.companyId, companyId), sql`${issues.title} like 'Errand %'`)))[0]!.n);
    expect(after).toBe(before);
  });

  it("K4 refuses a private sub-task under an open task", async () => {
    const ada = as("ada");
    expectRefused(await ada("POST", `/issues/${standing.openTaskId}/children`, { title: "Private child of an open task", visibility: "private" }));
    expectRefused(await ada("POST", `/companies/${companyId}/issues`,
      { title: "Private child of an open task", visibility: "private", parentId: standing.openTaskId }));
    expect(await count("Private child of an open task")).toBe(0);
  });

  it("K5 refuses turning an open task private; it stays open with no personal project", async () => {
    const ben = as("ben");
    const own = await ben("POST", `/companies/${companyId}/issues`, { title: "Ben's first task" });
    expect(own.status, JSON.stringify(own.body)).toBe(201);
    expect(own.body.visibility).toBe("open");
    expect(own.body.projectId ?? null).toBeNull();
    expectRefused(await ben("PATCH", `/issues/${own.body.id}`, { visibility: "private" }));
    const read = await ben("GET", `/issues/${own.body.id}`);
    expect(read.body.visibility).toBe("open");
    expect(read.body.projectId ?? null).toBeNull();
    expect(await personalProjects(people.ben.id)).toBe(0);
  });

  it("K6 refuses a new private project and turning an open project private", async () => {
    const ada = as("ada");
    expectRefused(await ada("POST", `/companies/${companyId}/projects`, { name: "New private project", visibility: "private" }));
    expect((await db.select().from(projects)
      .where(and(eq(projects.companyId, companyId), eq(projects.name, "New private project"))))).toHaveLength(0);
    expectRefused(await ada("PATCH", `/projects/${standing.openProjectId}`, { visibility: "private" }));
    expect((await ada("GET", `/projects/${standing.openProjectId}`)).body.visibility).toBe("open");
    // A write of the value a standing private project already has is not a new private root.
    const same = await ada("PATCH", `/projects/${standing.privateProjectId}`, { visibility: "private" });
    expect(same.status, JSON.stringify(same.body)).toBe(200);
  });

  it("K7 refuses a new private channel and turning an open channel private; the channel's task stays open", async () => {
    const ada = as("ada");
    expectRefused(await ada("POST", `/companies/${companyId}/channels`, { path: "new-private", visibility: "private" }));
    expectRefused(await ada("POST", `/companies/${companyId}/channels`, { path: "standing-open", visibility: "private" }));
    const [task] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, "Open channel task")));
    expect(task?.visibility).toBe("open");
    const channels = await ada("GET", `/companies/${companyId}/channels`);
    expect(JSON.stringify(channels.body)).not.toContain("new-private");
  });

  it("K8 refuses a product feature's private conversation: a new 'Create my dashboard'", async () => {
    const before = await count("Create my dashboard");
    expectRefused(await as("ben")("POST", `/companies/${companyId}/responsibility-dashboard/conversation`,
      { mode: "create", agentId: standing.agentId }));
    expect(await count("Create my dashboard")).toBe(before);
    expect(await personalProjects(people.ben.id)).toBe(0);
  });

  it("K9 keeps the first-run welcome chat private", async () => {
    const chat = await as("ben")("POST", `/companies/${companyId}/chats/${standing.agentId}/onboarding`);
    expect(chat.status, JSON.stringify(chat.body)).toBe(200);
    expect(chat.body).toMatchObject({ originKind: "onboarding_chat", visibility: "private" });
  });

  it("K10 lets work that inherits privacy through, with the mark and without it", async () => {
    const ada = as("ada");
    for (const body of [{ title: "Inherited child, marked", visibility: "private" }, { title: "Inherited child, unmarked" }]) {
      const child = await ada("POST", `/issues/${standing.privateTask.id}/children`, body);
      expect(child.status, JSON.stringify(child.body)).toBe(201);
      expect(child.body.visibility).toBe("private");
    }
    for (const body of [{ title: "Filed in the private project, marked", visibility: "private" }, { title: "Filed in the private project, unmarked" }]) {
      const filed = await ada("POST", `/companies/${companyId}/issues`, { ...body, projectId: standing.privateProjectId });
      expect(filed.status, JSON.stringify(filed.body)).toBe(201);
      expect(filed.body.visibility).toBe("private");
    }
    const posted = await ada("POST", `/companies/${companyId}/channels/posts`, { channel: "standing-private", title: "Posted in the private channel", text: "Still private." });
    expect(posted.status, JSON.stringify(posted.body)).toBeLessThan(300);
    const [inChannel] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, "Posted in the private channel")));
    expect(inChannel?.visibility).toBe("private");
    for (const body of [{ path: "standing-private/nested" }, { path: "standing-private/nested-marked", visibility: "private" }]) {
      const nested = await ada("POST", `/companies/${companyId}/channels`, body);
      expect(nested.status, JSON.stringify(nested.body)).toBeLessThan(300);
      expect(JSON.stringify(nested.body)).toContain("\"visibility\":\"private\"");
    }
    // The same value on a standing private task in its project is not a new private root either.
    const same = await ada("PATCH", `/issues/${standing.privateTask.id}`, { visibility: "private" });
    expect(same.status, JSON.stringify(same.body)).toBe(200);
  });

  it("K11 accepts a repeated mark in a private channel without filing the task in a personal project", async () => {
    const ada = as("ada");
    // This case posts its own task, so it does not depend on the inheritance case.
    const title = "Posted in the private channel, then marked private";
    const posted = await ada("POST", `/companies/${companyId}/channels/posts`, { channel: "standing-private", title, text: "Still private." });
    expect(posted.status, JSON.stringify(posted.body)).toBeLessThan(300);
    const [inChannel] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, title)));
    expect(inChannel?.projectId ?? null).toBeNull();
    const before = await personalProjects(people.ada.id);
    expect((await ada("PATCH", `/issues/${inChannel!.id}`, { visibility: "private" })).status).toBe(200);
    expect(await personalProjects(people.ada.id)).toBe(before);
    const read = await ada("GET", `/issues/${inChannel!.id}`);
    expect(read.body).toMatchObject({ visibility: "private", projectId: null });
  });

  it("K12 refuses the whole accepted plan before claiming it or creating or waking the first child", async () => {
    const ada = as("ada");
    const source = await ada("POST", `/companies/${companyId}/issues`, { title: "Plan a release", projectId: standing.openProjectId });
    expect(source.status, JSON.stringify(source.body)).toBe(201);
    const path = `/issues/${source.body.id}`;
    const plan = await ada("PUT", `${path}/documents/plan`, { format: "markdown", body: "Build and publish." });
    expect(plan.status, JSON.stringify(plan.body)).toBe(201);
    const revisionId = plan.body.latestRevisionId;
    const card = await ada("POST", `${path}/interactions`, {
      kind: "request_confirmation",
      payload: { version: 1, prompt: "Accept this plan?", target: {
        type: "issue_document", issueId: source.body.id, key: "plan", documentId: plan.body.id, revisionId,
      } },
    });
    expect(card.status, JSON.stringify(card.body)).toBe(201);
    const accepted = await ada("POST", `${path}/interactions/${card.body.id}/accept`, {});
    expect(accepted.status, JSON.stringify(accepted.body)).toBe(200);

    const endpoint = `${path}/accepted-plan-decompositions`;
    const submit = (visibility: string) => ada("POST", endpoint, {
      acceptedPlanRevisionId: revisionId,
      children: [
        { title: "Build release", status: "todo", assigneeAgentId: standing.agentId },
        { title: "Publish release", status: "backlog", visibility },
      ],
    });
    // The plan's own wakes: the server also wakes this agent to recover its earlier failed runs, at any time.
    const wakes = () => db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, standing.agentId),
        sql`${agentWakeupRequests.payload}->>'mutation' = 'accepted_plan_decomposition'`));
    const before = await wakes();
    expectRefused(await submit("private"));
    const claims = await ada("GET", endpoint);
    expect(claims.status).toBe(200);
    expect.soft(claims.body).toHaveLength(0);
    expect.soft(await count("Build release")).toBe(0);
    expect.soft(await count("Publish release")).toBe(0);
    expect.soft(await wakes()).toHaveLength(before.length);
    const corrected = await submit("open");
    expect(corrected.status, JSON.stringify(corrected.body)).toBe(200);
    expect(corrected.body.newlyCreatedChildIssueIds).toHaveLength(2);
  });

  it("K13 leaves no channel, creation log or task after refusing a private post to a new channel", async () => {
    const ada = as("ada");
    for (const endpoint of [`/companies/${companyId}/issues`, `/issues/${standing.openTaskId}/children`]) {
      const channel = endpoint.endsWith("children") ? "release-children" : "release";
      const title = `Post to ${channel}`;
      expectRefused(await ada("POST", endpoint, { title, channel, visibility: "private" }));
      expect(await count(title)).toBe(0);
      const channels = await ada("GET", `/companies/${companyId}/channels`);
      expect(channels.status).toBe(200);
      expect.soft(JSON.stringify(channels.body)).not.toContain(`"path":"${channel}"`);
      const logs = await db.select({ id: activityLog.id }).from(activityLog).where(and(
        eq(activityLog.companyId, companyId), eq(activityLog.action, "channel.created"),
        sql`${activityLog.details}->>'path' = ${channel}`,
      ));
      expect.soft(logs).toHaveLength(0);
    }
    // A nested channel and its task can still be created together when both inherit privacy.
    const inherited = await ada("POST", `/companies/${companyId}/issues`, {
      title: "Private release note", channel: "standing-private/release", visibility: "private",
    });
    expect(inherited.status, JSON.stringify(inherited.body)).toBe(201);
    expect(inherited.body.visibility).toBe("private");
    expect(inherited.body.channelId).toBeTruthy();
  });

  it("K14 refuses a repeated private mark before interrupting a running agent or writing a comment", async () => {
    const ada = as("ada");
    // Hold the process agent's HTTP request open until the board has checked its run.
    const gate = createHttpServer();
    await new Promise<void>(resolve => gate.listen(0, "127.0.0.1", resolve));
    let release: (() => void) | undefined;
    const arrived = new Promise<string>(resolve => gate.once("request", (req, res) => {
      release = () => res.writeHead(204).end();
      resolve(req.url!.slice(1));
    }));
    try {
      const config = await ada("PATCH", `/companies/${companyId}`, { requireBoardApprovalForNewAgents: false });
      expect(config.status, JSON.stringify(config.body)).toBe(200);
      const agent = await ada("POST", `/companies/${companyId}/agents`, {
        name: "Respond to release", role: "general", adapterType: "process",
        adapterConfig: { command: process.execPath, args: ["-e",
          `fetch("http://127.0.0.1:${(gate.address() as AddressInfo).port}/" + process.env.PAPERCLIP_RUN_ID)`] },
      });
      expect(agent.status, JSON.stringify(agent.body)).toBe(201);
      const task = await ada("POST", `/companies/${companyId}/issues`, {
        title: "Release question", channel: "standing-private", status: "todo", assigneeAgentId: agent.body.id,
      });
      expect(task.status, JSON.stringify(task.body)).toBe(201);
      expect(task.body).toMatchObject({ visibility: "private", projectId: null });
      const runPath = `/heartbeat-runs/${await arrived}`;
      expect((await ada("GET", runPath)).body.status).toBe("running");
      const path = `/issues/${task.body.id}`;
      const comment = "Please change the release notes.";
      expectRefused(await ada("PATCH", path, { visibility: "private", interrupt: true, comment }));
      expect((await ada("GET", runPath)).body.status).toBe("running");
      expect((await ada("GET", path)).body).toMatchObject({ visibility: "private", projectId: null });
      const comments = await ada("GET", `${path}/comments`);
      expect(comments.status).toBe(200);
      expect(JSON.stringify(comments.body)).not.toContain(comment);
    } finally {
      release?.();
      gate.close();
    }
  });

  it("K15 refuses a real plugin worker's issues.update without making the task or its child private", async () => {
    await installVisibilityPlugin("example.visibility", new URL("../../node_modules/@paperclipai/plugin-sdk/dist/index.js", import.meta.url));
    const { action, task, child } = await markPrivateByPlugin("example.visibility");
    expect.soft(task.visibility).toBe("open");
    expect.soft(child.visibility).toBe("open");
    expectRefused(action);
  });

  const installLegacyVisibilityPlugin = async (name: string) => {
    // A worker carries the SDK it was built with. Before this key, the SDK's closed set of policy refusals that a
    // failed action hands back held only "primary_agent_owner", so such a worker fails the action without naming
    // the operator's refusal. That entry is the SDK's whole change here: make that SDK from the built one without it.
    const sdk = fileURLToPath(new URL("../../node_modules/@paperclipai/plugin-sdk/", import.meta.url));
    const legacy = await mkdtemp(join(home, "legacy-plugin-sdk-"));
    await cp(join(sdk, "dist"), join(legacy, "dist"), { recursive: true });
    await cp(join(sdk, "package.json"), join(legacy, "package.json"));
    await symlink(await realpath(join(sdk, "node_modules")), join(legacy, "node_modules"), "dir");
    const refusals = join(legacy, "dist", "host-call-refusal.js");
    await writeFile(refusals, (await readFile(refusals, "utf8"))
      .replace(/\n *\/\*\* The hosting operator has disabled this write\. \*\/\n *"settings_operator_managed",/, ""));
    const set = /HOST_CALL_POLICY_REFUSALS = \[([^\]]*)\]/.exec(await readFile(refusals, "utf8"))?.[1];
    expect(set).toContain('"primary_agent_owner"');
    expect(set).not.toContain("settings_operator_managed");
    await installVisibilityPlugin(name, pathToFileURL(join(legacy, "dist", "index.js")));
  };

  it("K16 gives a plugin worker built with the SDK from before the key the same 403, and makes nothing private", async () => {
    await installLegacyVisibilityPlugin("example.legacy-visibility");
    const { action, task, child } = await markPrivateByPlugin("example.legacy-visibility");
    expect.soft(task.visibility).toBe("open");
    expect.soft(child.visibility).toBe("open");
    expect(action.status, JSON.stringify(action.body)).toBe(REFUSED.status);
    expect(action.body).toEqual({ code: REFUSED.code, message: "This action is disabled by the hosting operator." });
  });

  it("K17 reports the plugin's own failure after it handles a refusal, with either SDK", async () => {
    const current = "example.report";
    const legacy = "example.legacy-report";
    await installVisibilityPlugin(current, new URL("../../node_modules/@paperclipai/plugin-sdk/dist/index.js", import.meta.url));
    await installLegacyVisibilityPlugin(legacy);
    for (const name of [current, legacy]) {
      const { action, task, child } = await markPrivateByPlugin(name, "fail-after-refusal");
      expect.soft(task, name).toMatchObject({ visibility: "open", projectId: null });
      expect.soft(child, name).toMatchObject({ visibility: "open", projectId: null });
      expect.soft({ status: action.status, body: action.body }, name).toEqual({
        status: 502, body: { code: "WORKER_ERROR", message: "Report generation failed" },
      });
    }
  });

  it("K18 recovers the receipt of a private project committed before the key was set", async () => {
    const replay = await as("ada")("POST", `/companies/${companyId}/projects`, privateProjectRequest);
    expect(replay.status, JSON.stringify(replay.body)).toBe(200);
    expect(replay.body).toMatchObject({ id: standing.privateProjectId, visibility: "private" });
    const endpoint = `/companies/${companyId}/projects`;
    expect((await as("ada")("POST", endpoint, { ...privateProjectRequest, name: "Different" })).status).toBe(409);
    expectRefused(await as("ada")("POST", endpoint, { ...privateProjectRequest, idempotencyKey: randomUUID() }));
  });

  it("K19 keeps 'Make public' and the child rule", async () => {
    const ada = as("ada");
    const published = await ada("PATCH", `/issues/${standing.toPublishId}`, { visibility: "open" });
    expect(published.status, JSON.stringify(published.body)).toBe(200);
    expect((await ada("GET", `/issues/${standing.toPublishId}`)).body.visibility).toBe("open");
    // This case makes its own unmarked child, so it does not depend on the inheritance case.
    const title = "Inherited child to make public";
    const made = await ada("POST", `/issues/${standing.privateTask.id}/children`, { title });
    expect(made.status, JSON.stringify(made.body)).toBe(201);
    const [child] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, title)));
    const childPublic = await ada("PATCH", `/issues/${child!.id}`, { visibility: "open" });
    expect(childPublic.status, JSON.stringify(childPublic.body)).toBe(422);
    expect((await ada("GET", `/issues/${child!.id}`)).body.visibility).toBe("private");
  });

  it("K20 keeps a standing private task's readers and contents", async () => {
    const owner = await as("ada")("GET", `/issues/${standing.privateTask.id}`);
    expect(owner.status).toBe(200);
    expect(owner.body).toMatchObject({ title: standing.privateTask.title, description: standing.privateTask.description, visibility: "private" });
    expect((await as("cy")("GET", `/issues/${standing.privateTask.id}`)).status).toBe(404);
  });

  it("K21 keeps an accepted plan whole when its private project is published during the second child's write", async () => {
    const ada = as("ada");
    const launch = standing.launchProjectId as string;
    const { endpoint, revisionId } = await acceptedPlan("Plan a launch");
    // The later child is marked private, and only its project, private when the plan is accepted, lets it through.
    const request = {
      acceptedPlanRevisionId: revisionId,
      children: [
        { title: "Write launch notes", status: "todo", assigneeAgentId: standing.agentId },
        { title: "Publish launch notes", status: "backlog", visibility: "private", projectId: launch, assigneeAgentId: standing.errandAgentId },
      ],
    };
    // The second child waits for a foreign key reference. Opening the project must queue behind the whole plan.
    const gate = await hold(db, sql`select id from projects where company_id = ${companyId} and id = ${launch} for update`);
    const submitted = ada("POST", endpoint, request);
    let published: ReturnType<ReturnType<typeof as>> | undefined;
    try {
      const plan = await waitForBlocker(db, gate.pid);
      let answered = false;
      published = ada("PATCH", `/projects/${launch}`, { visibility: "open" });
      published.then(() => { answered = true; }, () => { answered = true; });
      // The publication either commits now or waits for the plan; the plan goes on only after one or the other.
      await waitForBlocker(db, plan, 0, () => answered);
    } finally {
      await gate.release();
    }
    const answer = await submitted;
    const publication = await published!;
    const claims = await ada("GET", endpoint);
    const retried = await ada("POST", endpoint, request);
    expect.soft(answer.status, JSON.stringify(answer.body)).toBe(200);
    expect.soft(claims.body).toMatchObject([{ status: "completed", childIssueIds: [expect.any(String), expect.any(String)] }]);
    expect.soft(retried.status, JSON.stringify(retried.body)).toBe(200);
    const first = (claims.body as Array<{ childIssueIds: string[] }>)[0]!.childIssueIds[0]!;
    await untilDatabase("the plan's request wakes its first child's agent", async () => (await db.select({ id: agentWakeupRequests.id })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, standing.agentId),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${first}`,
        sql`${agentWakeupRequests.payload}->>'mutation' = 'accepted_plan_decomposition'`))).length > 0);
    expect(publication.status, JSON.stringify(publication.body)).toBe(200);
    expect((await ada("GET", `/projects/${launch}`)).body.visibility).toBe("open");
    // The plan commits whole before the publication: the later child is made in the private project and stays private.
    expect(answer.status).toBe(200);
    expect(answer.body.newlyCreatedChildIssueIds).toHaveLength(2);
    expect(retried.body.childIssueIds).toEqual(answer.body.childIssueIds);
    expect(answer.body.childIssueIds[0]).toBe(first);
    expect((await ada("GET", `/issues/${answer.body.childIssueIds[1]}`)).body)
      .toMatchObject({ title: "Publish launch notes", visibility: "private", projectId: launch });
  });

  it("K22 writes no request body of a refused request to the server's HTTP log", async () => {
    const ada = as("ada");
    const from = server.log.length;
    const { endpoint: planEndpoint, revisionId } = await acceptedPlan("Plan a quiet release");
    const text = (route: string) => `Private text for ${route} ${randomUUID()}`;
    const channel = `private-text-${randomUUID()}`;
    const sent: Array<{ route: string; texts: string[]; line: string }> = [];
    /** Sends a request this key refuses and reads the line the server's HTTP log writes for it. */
    const refuse = async (route: string, method: string, path: string, body: Record<string, unknown>, texts: string[], who: keyof typeof people = "ada") => {
      const mark = server.log.length;
      expectRefused(await as(who)(method, path, body));
      const line = await server.readLog(mark, (written) => {
        try {
          const entry = JSON.parse(written) as { req?: { method?: string; url?: string }; res?: { statusCode?: number } };
          return entry.req?.method === method && entry.req?.url === `/api${path}` && entry.res?.statusCode === 403;
        } catch { return false; }
      });
      sent.push({ route, texts, line });
    };
    const task = text("a new task");
    await refuse("POST /companies/:companyId/issues", "POST", `/companies/${companyId}/issues`,
      { title: task, description: task, visibility: "private" }, [task]);
    const child = text("a sub-task");
    await refuse("POST /issues/:id/children", "POST", `/issues/${standing.openTaskId}/children`,
      { title: child, description: child, visibility: "private" }, [child]);
    const edit = text("a task's edit");
    await refuse("PATCH /issues/:id", "PATCH", `/issues/${standing.openTaskId}`, { description: edit, visibility: "private" }, [edit]);
    const planned = text("a planned child");
    await refuse("POST /issues/:id/accepted-plan-decompositions", "POST", planEndpoint, {
      acceptedPlanRevisionId: revisionId, children: [{ title: planned, description: planned, status: "backlog", visibility: "private" }],
    }, [planned]);
    const project = text("a new project");
    await refuse("POST /companies/:companyId/projects", "POST", `/companies/${companyId}/projects`,
      { name: project, description: project, visibility: "private" }, [project]);
    const keyed = text("a new project with a key");
    await refuse("POST /companies/:companyId/projects, keyed", "POST", `/companies/${companyId}/projects`,
      { name: keyed, description: keyed, visibility: "private", idempotencyKey: randomUUID() }, [keyed]);
    const projectEdit = text("a project's edit");
    await refuse("PATCH /projects/:id", "PATCH", `/projects/${standing.openProjectId}`,
      { description: projectEdit, visibility: "private" }, [projectEdit]);
    const channelText = text("a new channel");
    await refuse("POST /companies/:companyId/channels", "POST", `/companies/${companyId}/channels`,
      { path: channel, description: channelText, visibility: "private" }, [channel, channelText]);
    // Its body names only a mode and an agent: it may carry no text, so only its body's absence is read.
    await refuse("POST /companies/:companyId/responsibility-dashboard/conversation", "POST",
      `/companies/${companyId}/responsibility-dashboard/conversation`, { mode: "create", agentId: standing.agentId }, [], "ben");

    // Each refusal is still in the log with its route and status, and with no request body.
    const written = server.log.slice(from).join("\n");
    console.info("Refusal log coverage:", sent.length, "lines;", sent.filter(row => row.texts.length).length, "requests with text checked");
    expect.soft(sent.filter(({ texts }) => texts.some((value) => written.includes(value))).map(({ route }) => route)).toEqual([]);
    expect(sent.filter(({ line }) => typeof (JSON.parse(line) as { reqBody?: unknown }).reqBody === "object").map(({ route }) => route)).toEqual([]);
  });

  const ada = as("ada");
  const companyPath = () => `/companies/${companyId}`;
  const taskRows = () => db.select({ id: issues.id }).from(issues).where(eq(issues.companyId, companyId));
  const post = async (path: string, body: unknown) => {
    const result = await ada("POST", path, body);
    expect(result.status, `${path}: ${JSON.stringify(result.body)}`).toBeLessThan(300);
    return result.body;
  };
  const checkFeature = async (path: string, body: unknown) => {
    const from = server.log.length;
    const before = await taskRows();
    const personal = await personalProjects(people.ada.id);
    expectRefused(await ada("POST", path, body));
    expect((await requestLog(server, from, "POST", path, 403)).reqBody).toBe("[REDACTED]");
    expect(await taskRows()).toHaveLength(before.length);
    expect(await personalProjects(people.ada.id)).toBe(personal);
  };
  const replayBody = { title: "Keyed private work", visibility: "private", idempotencyKey: randomUUID() };
  const scheduledTitle = "Message for the evening shift";
  const conversations = async (name: string): Promise<Array<[string, object]>> => {
    const agentId = standing.agentId;
    const responsibility = await post(`${companyPath()}/responsibilities`, {
      title: name, standard: "Ship one build", metricName: "Builds", metricTarget: 1, runByAgentId: agentId,
    });
    const source = await post(`${companyPath()}/issues`, { title: `Run ${name}` });
    return [
      [`/responsibilities/${responsibility.id}/bar-conversation`, { agentId }],
      [`/responsibilities/${responsibility.id}/status-report/request`, {}],
      [`/issues/${source.id}/automation-conversation`, { agentId }],
    ];
  };
  const reviewBody = { requirementKeys: ["release_check"] };
  const reviewPath = (recordId: string) => `${companyPath()}/records/${recordId}/reviews/request`;
  async function prepareReviews() {
    const c = companyPath();
    const source = await post(`${c}/record-databases`, { path: "releases", name: "Releases", accessMode: "restricted", columns: [] });
    await post(`${c}/requirements`, {
      key: "release_check", title: "Check release", kind: "quality", strength: "required", ownerDatabaseId: source.id,
      reviewConfig: { reviewerKind: "agent", reviewerAgentId: standing.agentId, disallowSelfReview: true, invalidateOnChange: { body: true } },
      autoAttach: { databaseId: source.id },
    });
    const grant = await ada("PUT", `${c}/record-databases/${source.id}/permissions`, {
      accessMode: "restricted", permissions: [{ principalType: "agent", principalId: standing.agentId, canRead: true,
        canCreate: false, canUpdate: false, canDelete: false, canManageSchema: false }],
    });
    expect(grant.status, JSON.stringify(grant.body)).toBe(200);
    const record = async (key: string) => (await post(`${c}/record-databases/${source.id}/records/upsert`, { recordKey: key, title: key })).record.id;
    const existing = await record("winter");
    await post(reviewPath(existing), reviewBody);
    return { existing, pending: await record("spring") };
  }

  it("N13 files plan children in a private channel by path or id, never in a missing child channel", async () => {
    for (const channel of ["standing-private", standing.channelId]) {
      for (const visibility of ["private", undefined]) {
        const title = `Channel plan ${channel} ${visibility}`;
        const { endpoint, revisionId } = await acceptedPlan(title);
        const result = await post(endpoint, { acceptedPlanRevisionId: revisionId,
          children: [{ title: `Deliver ${title}`, status: "backlog", channel, visibility }] });
        const path = `/issues/${result.childIssueIds[0]}`;
        expect.soft((await ada("GET", path)).body).toMatchObject({ visibility: "private", channelId: standing.channelId });
        expect.soft((await as("cy")("GET", path)).status).toBe(404);
      }
    }
    const { endpoint, revisionId } = await acceptedPlan("No new channel");
    const result = await ada("POST", endpoint, { acceptedPlanRevisionId: revisionId,
      children: [{ title: "Not filed", channel: "standing-private/missing", status: "backlog" }] });
    expect(result.status).toBe(422);
    expect((await ada("GET", endpoint)).body).toHaveLength(0);
    expect(await count("Not filed")).toBe(0);
    expect(JSON.stringify((await ada("GET", `${companyPath()}/channels`)).body)).not.toContain("standing-private/missing");
  });

  it("N14 checks the mark before making a new channel but preserves receipts and inherited writes", async () => {
    const path = `${companyPath()}/issues`;
    const title = "Repeated headline";
    await post(path, { title });
    const activities = () => db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, companyId),
      sql`(${activityLog.details}->>'path' = 'empty-news' or ${activityLog.details}->>'title' in (${title}, ${replayBody.title}))`));
    const before = await activities();
    expectRefused(await ada("POST", path, { title, channel: "empty-news", visibility: "private" }));
    expect(JSON.stringify((await ada("GET", `${companyPath()}/channels`)).body)).not.toContain("empty-news");
    const replay = await ada("POST", path, replayBody);
    expect(replay.status).toBe(200);
    expect(replay.body.id).toBe(standing.keyed.id);
    expect(await count(replayBody.title)).toBe(1);
    expect(await activities()).toHaveLength(before.length);
    const child = await ada("POST", `/issues/${standing.privateTask.id}/children`, {
      title: "Inherited news", channel: "family-news", visibility: "private",
    });
    expect(child.status, JSON.stringify(child.body)).toBe(201);
    expect(child.body.visibility).toBe("private");
    expect(child.body.channelId).toBeTruthy();
  });

  it("N15 refuses marked edits through the label handler before saving any field", async () => {
    const task = await post(`${companyPath()}/issues`, { title: "Second form" });
    const path = `/issues/${task.id}`;
    expectRefused(await ada("PATCH", path, { labels: { topic: "draft" }, visibility: "private", title: "Confidential changes" }));
    const read = await ada("GET", path);
    expect(read.body).toMatchObject({ visibility: "open", title: task.title });
    expect(read.body.kvLabels?.topic).toBeUndefined();
  });

  it("N18 refuses new bar, status and automation conversations and reuses a standing conversation", async () => {
    const [path, body] = standing.bar;
    const old = await ada("POST", path, body);
    expect(old.status).toBe(200);
    expect(JSON.stringify(old.body)).toContain(standing.barIssueId);
    for (const [url, input] of await conversations("Upcoming releases")) await checkFeature(url, input);
  });

  const skillRun = (id: string) => `${companyPath()}/skills/${id}/test-runs`;
  const skillInput = () => ({ agentId: standing.agentId, content: "Check one draft" });
  async function prepareSkills() {
    await post(`/projects/${standing.privateProjectId}/access-members`, { subjectType: "agent", subjectId: standing.agentId });
    const ids = [];
    for (const [name, projectId] of [["daily", standing.openProjectId], ["weekly", standing.privateProjectId]]) {
      const c = companyPath();
      const { id } = await post(`${c}/skills`, { name, description: "Check copy" });
      // Only a repository import creates this tie. Seed just its provenance, not an import or a test run.
      const source = { companyId, repositoryUrl: `https://example.invalid/news/${name}`, trackingRef: "main" };
      const [binding] = await db.insert(companySkillSources).values({ ...source, fullName: `news/${name}`,
        accessScope: "projects", automaticUpdates: false }).returning();
      await db.insert(projectSkillSources).values({ ...source, sourceId: binding!.id, projectId, active: true, status: "ready" });
      await db.update(companySkills).set({ accessSourceId: binding!.id }).where(and(eq(companySkills.id, id), eq(companySkills.companyId, companyId)));
      await post(skillRun(id), skillInput());
      const changed = await ada("PATCH", `${c}/skills/${id}/files`, { path: "check.md", content: "Check headings too." });
      expect(changed.status, JSON.stringify(changed.body)).toBe(200);
      ids.push(id);
    }
    return ids;
  }

  it("N19 refuses the test before saving a version, task or run, unless its project is private", async () => {
    const [open, closed] = standing.skills;
    const versions = () => db.select({ id: companySkillVersions.id }).from(companySkillVersions).where(and(eq(companySkillVersions.companyId, companyId), eq(companySkillVersions.companySkillId, open)));
    const runs = () => db.select({ id: companySkillTestRuns.id }).from(companySkillTestRuns).where(and(eq(companySkillTestRuns.companyId, companyId), eq(companySkillTestRuns.skillId, open)));
    const before = await versions();
    const existing = await runs();
    expect(existing).toHaveLength(1);
    await checkFeature(skillRun(open), skillInput());
    expect(await versions()).toEqual(before);
    expect(await runs()).toEqual(existing);
    await post(skillRun(closed), skillInput());
    expect(await db.select().from(companySkillTestRuns).where(and(eq(companySkillTestRuns.companyId, companyId), eq(companySkillTestRuns.skillId, closed)))).toHaveLength(2);
  });

  it("N20 leaves a restricted record and its requirement alone; an open review is still reused", async () => {
    const { existing, pending } = standing.reviews;
    const snapshot = () => db.select().from(recordRequirements).where(and(eq(recordRequirements.companyId, companyId), eq(recordRequirements.recordId, pending)));
    const before = await snapshot();
    expect(before).toHaveLength(1);
    await checkFeature(reviewPath(pending), reviewBody);
    expect(await snapshot()).toEqual(before);
    const reviews = () => db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.originKind, "coordination_peer_review")));
    const open = await reviews();
    expect(open).toHaveLength(1);
    expect((await ada("POST", reviewPath(existing), reviewBody)).status).toBe(200);
    expect(await reviews()).toEqual(open);
  });

  it("N21 carries the typed refusal through plugin actions, tools and scoped API requests", async () => {
    const task = await post(`${companyPath()}/issues`, { title: "An open report" });
    const child = await post(`/issues/${task.id}/children`, { title: "Report notes" });
    const [run] = await db.select({ runId: heartbeatRuns.id, agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, standing.errandAgentId)));
    const tool = (name: string, parameters: object) => ada("POST", "/plugins/tools/execute", { tool: `${name}:file`, parameters, runContext: { ...run, companyId } });
    for (const operation of ["create", "update"] as const) {
      const name = "example." + operation;
      await installWriter(ada, home, name, operation);
      const action = (params: object) => ada("POST", `/plugins/${name}/actions/file`, { companyId, params });
      const input = { companyId, actorUserId: people.ada.id, ...(operation === "update" ? { issueId: task.id } : {}) };
      if (operation === "create") {
        const title = "Ordinary news";
        const open = await action({ ...input, title });
        expect(open.status, JSON.stringify(open.body)).toBe(200);
        expect(open.body.data).toMatchObject({ title, visibility: "open" });
      }
      const params = { ...input, visibility: "private", title: "Private " + operation };
      for (const response of [
        await action(params),
        await tool(name, params),
        await ada("POST", `/plugins/${name}/api/file?companyId=${companyId}`, params),
      ]) {
        expect.soft(response.status, JSON.stringify(response.body)).toBe(403);
        expect.soft(response.body).toMatchObject({ code: REFUSED.code, message: "This action is disabled by the hosting operator." });
      }
      const rows = await db.select({ visibility: issues.visibility }).from(issues)
        .where(and(eq(issues.companyId, companyId), eq(issues.title, params.title)));
      expect.soft(rows, operation).toEqual([]);
    }
    for (const row of [task, child]) expect((await ada("GET", `/issues/${row.id}`)).body).toMatchObject({ title: row.title, visibility: "open" });
    const own = await tool("example.update", { companyId });
    expect(own.status, JSON.stringify(own.body)).toBe(500);
    expect(JSON.stringify(own.body)).toContain("Missing task title");
  });

  it("N22 inherits privacy from the welcome chat and from a scheduled post's channel at delivery", async () => {
    const before = (await db.select().from(projects).where(eq(projects.companyId, companyId))).length;
    const chat = await post(`${companyPath()}/chats/${standing.errandAgentId}/onboarding`, {});
    expect(chat.visibility).toBe("private");
    const answer = sink.next();
    await post(`/issues/${chat.id}/comments`, { body: "Please file this errand.", clientRequestId: randomUUID() });
    const result = await answer;
    expect(result.status, JSON.stringify(result.body)).toBe(201);
    expect(result.body.visibility).toBe("private");
    await untilDatabase("the scheduled post is delivered", async () => await count(scheduledTitle) === 1, 90_000);
    const [scheduled] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, scheduledTitle)));
    expect(scheduled).toMatchObject({ channelId: standing.channelId, visibility: "private", originKind: "scheduled_post" });
    for (const id of [scheduled!.id, result.body.id]) expect((await as("cy")("GET", `/issues/${id}`)).status).toBe(404);
    expect(await db.select().from(projects).where(eq(projects.companyId, companyId))).toHaveLength(before);
  }, 120_000);

  it("N24 decides a marked task in a new channel by the parent it names, else by its run's own chat or task", async () => {
    const c = companyPath();
    const mark = { visibility: "private" };
    /** One agent's errand, in the run that `start` gives it: its answer, and the channel and task it left. */
    const errandOf = async (name: string, task: { visibility?: string; parentId?: string | null; channel?: string }, start: (agentId: string) => Promise<unknown>) => {
      const path = `/${name.replaceAll(" ", "-")}`;
      const [agent] = await db.select({ id: agents.id }).from(agents).where(and(eq(agents.companyId, companyId), eq(agents.name, name)));
      const id = agent?.id ?? (await db.insert(agents).values({ companyId, name, role: "general", adapterType: "process",
        adapterConfig: sink.agentConfig(path), runtimeConfig: {} }).returning())[0]!.id;
      const answer = sink.next(task, path);
      await start(id);
      const { runId, status, body } = await answer;
      const listed = await ada("GET", `${c}/channels`);
      const made = Boolean(task.channel) && JSON.stringify(listed.body).includes(`"path":"${task.channel}"`);
      console.info("Errand", name, JSON.stringify(task), status, body.visibility ?? body.code, "channel made:", made);
      return { status, body, made, tasks: await count(`Errand ${runId}`) };
    };
    const left = { made: false, tasks: 0 };

    let chatId = "";
    const inChat = async (agentId: string) => {
      chatId ||= (await post(`${c}/chats/${agentId}/onboarding`, {})).id;
      expect((await ada("GET", `/issues/${chatId}`)).body.visibility).toBe("private");
      await post(`/issues/${chatId}/comments`, { body: "Please file this errand.", clientRequestId: randomUUID() });
    };
    for (const task of [{ ...mark, channel: "chat-marked" }, { channel: "chat-unmarked" }, mark]) {
      const result = await errandOf("Chat clerk", task, inChat);
      expect.soft(result.status, `${JSON.stringify(task)}: ${JSON.stringify(result.body)}`).toBe(201);
      expect.soft(result).toMatchObject({ body: { visibility: "private" }, made: "channel" in task, tasks: 1 });
      if (result.status === 201) expect((await as("cy")("GET", `/issues/${result.body.id}`)).status).toBe(404);
    }

    // A person's comment starts the run: a run may ask for private work only at a person's own word.
    const onTask = (parentId: string) => async (assigneeAgentId: string) => {
      const task = await post(`/issues/${parentId}/children`, { title: "Run an errand", status: "backlog", assigneeAgentId });
      await post(`/issues/${task.id}/comments`, { body: "Please run this errand.", clientRequestId: randomUUID() });
    };
    // An explicit null names no parent, so the run's own task decides. Left out, that task becomes the parent.
    const inherited = await errandOf("Private clerk", { ...mark, parentId: null, channel: "private-run" }, onTask(standing.privateTask.id));
    expect.soft(inherited.status, JSON.stringify(inherited.body)).toBe(201);
    expect.soft(inherited).toMatchObject({ body: { visibility: "private" }, made: true, tasks: 1 });
    for (const [name, task, parentId] of [
      ["Private clerk with an open parent", { parentId: standing.openTaskId, channel: "open-parent" }, standing.privateTask.id],
      ["Open clerk", { channel: "open-run" }, standing.openTaskId],
      ["Open clerk without a parent", { parentId: null, channel: "open-run-alone" }, standing.openTaskId],
    ] as const) {
      const refused = await errandOf(name, { ...mark, ...task }, onTask(parentId));
      expect.soft(refused, name).toMatchObject({ status: 403, body: { code: REFUSED.code }, ...left });
    }
  }, 120_000);

  it("N23 removes only the failed request body without the key; private writes still work", async () => {
    await server.stop();
    server = await startServerProcess(database.connectionString, home, port);
    const c = companyPath();
    const task = await post(`${c}/issues`, { title: "Evening work", visibility: "private" });
    const project = await post(`${c}/projects`, { name: "Evening project", visibility: "private" });
    const channel = await post(`${c}/channels`, { path: "evening", visibility: "private" });
    for (const row of [task, project, channel]) expect(row.visibility).toBe("private");
    for (const [method, path, body] of [
      ["PATCH", `/issues/${task.id}`, { title: "Late work" }],
      ["PATCH", `/projects/${project.id}`, { description: "Late project" }],
      ["POST", `${c}/channels`, { path: "evening", description: "Late channel" }],
    ] as const) {
      const updated = await ada(method, path, body);
      expect(updated.status, JSON.stringify(updated.body)).toBeLessThan(300);
      expect(updated.body).toMatchObject({ ...body, visibility: "private" });
    }
    await withFailures(db, async marker => {
      for (const [method, path, body] of [
        ["POST", `${c}/issues`, { title: marker }], ["POST", `${c}/projects`, { name: marker }],
        ["POST", `${c}/channels`, { path: marker }], ["PATCH", `/projects/${project.id}`, { description: marker }],
      ] as const) {
        const from = server.log.length;
        const result = await ada(method, path, body);
        expect(result.status).toBe(500);
        const line = await requestLog(server, from, method, path, 500);
        expect.soft(line.reqBody).toBe("[REDACTED]");
        expect.soft(JSON.stringify(line.errorContext)).toContain(marker);
      }
    });
  }, 2 * STARTUP_DEADLINE_MS);
});
