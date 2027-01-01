import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, agentWakeupRequests, chatDeliveries, chatEndpoints, companyMemberships, companySkills, companySkillSources,
  companySkillVersions, createDb, instanceUserRoles, issues, projects, projectSkillSources, scheduledBoardPosts } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import {
  acceptPlan, expectRefused, freePort, hold, installWriter, signUp, startServerProcess, STARTUP_DEADLINE_MS, untilDatabase, waitForBlocker,
  type ServerProcess,
} from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// With `tasks.privacy` in PAPERCLIP_HIDDEN_SETTINGS, an archived private project is closed: it takes no new task, no
// sub-task and no task moved into it, whoever asks and by whatever way. The work in it can still be read, changed, closed
// and taken out. A private project that is not archived, an archived one that is not private, and a server without the
// key do not change.
// The real server runs as its own process in authenticated mode, first without the key, then restarted with it on the
// same database.

const PROJECT_CLOSED = "This project is archived and private, so it takes no new tasks. Pick another project.";
const FROM_CLOSED = "The task it comes from is in an archived private project, so no new task can come from it.";

// The command of a process agent: in its own run it files a task that names no parent, then one under an open task, and
// reports both answers.
const ERRAND = `(async () => {
  const file = async (title, parentId) => {
    const created = await fetch(process.env.PAPERCLIP_API_URL + "/api/companies/" + process.env.PAPERCLIP_COMPANY_ID + "/issues", {
      method: "POST", headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json" },
      body: JSON.stringify({ title, parentId }) });
    return { status: created.status, body: await created.json() };
  };
  const answers = { alone: await file("Errand on its own", null), underOpen: await file("Errand under an open task", process.env.ERRAND_PARENT) };
  await fetch(process.env.ERRAND_SINK, { method: "POST", body: JSON.stringify(answers) });
})();`;

describe("an archived private project, on the running server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let port: number;
  let server: ServerProcess;
  let companyId = "";
  let person = { id: "", cookie: "" };
  const project: Record<"closed" | "reopened" | "kept" | "late" | "shelved" | "open", string> = {} as never;
  // Made while every project was still in use.
  const old: Record<string, any> = {};
  let agentId = "";
  let errandAgentId = "";

  // The two services outside: where the agent reports, and a mailbox with one letter in it.
  type Answer = { status: number; body: Record<string, any> };
  type Answers = Record<"alone" | "underOpen", Answer>;
  let report: (answers: Answers) => void = () => {};
  const mailbox = "orders@agentmail.to";
  let mailArrived = false;
  const outside = createHttpServer(async (req, res) => {
    const path = decodeURIComponent(new URL(req.url!, "http://outside").pathname);
    const letter = { inbox_id: mailbox, thread_id: "letter-thread", message_id: "letter", labels: ["received"], timestamp: new Date().toISOString(),
      from: "Customer <customer@example.test>", to: [mailbox], subject: "A letter to the closed project", text: "Hello.", extracted_text: "Hello.",
      size: 6, updated_at: new Date().toISOString(), created_at: new Date().toISOString() };
    if (path === "/report") {
      let text = "";
      for await (const chunk of req) text += chunk;
      res.writeHead(204).end();
      return report(JSON.parse(text) as Answers);
    }
    const answer = path === "/v0/auth/me" ? { scope_type: "inbox", organization_id: "organization", inbox_id: mailbox }
      : path === `/v0/inboxes/${mailbox}` ? { inbox_id: mailbox }
        : path.endsWith("/messages") ? { messages: mailArrived ? [{ message_id: letter.message_id }] : [] }
          : path.endsWith("/messages/letter") ? letter : path.endsWith("/threads/letter-thread") ? { messages: [letter] } : null;
    res.writeHead(answer ? 200 : 404, { "content-type": "application/json" }).end(JSON.stringify(answer ?? {}));
  });
  const outsideUrl = () => `http://127.0.0.1:${(outside.address() as AddressInfo).port}`;

  const ada = (method: string, path: string, body?: unknown) => server.api(person.cookie, method, path, body);
  const ok = async (method: string, path: string, body?: unknown) => {
    const result = await ada(method, path, body);
    expect(result.status, `${method} ${path}: ${JSON.stringify(result.body)}`).toBeLessThan(300);
    return result.body;
  };
  const company = () => `/companies/${companyId}`;
  const task = (body: Record<string, unknown>) => ok("POST", `${company()}/issues`, body);
  const scheduledPost = () => and(eq(scheduledBoardPosts.companyId, companyId), eq(scheduledBoardPosts.message, "Scheduled old news"));
  const titled = (title: string) => db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, title)));
  const channelPaths = async () => JSON.stringify(await ok("GET", `${company()}/channels`));
  /** Sends a request that must be refused with `message`, and checks that nothing by that title was made. */
  const refused = async (message: string, method: string, path: string, body: Record<string, unknown>) => {
    const result = await ada(method, path, body);
    expect.soft({ status: result.status, code: result.body.code, error: result.body.error }, `${method} ${path} ${JSON.stringify(body)}`)
      .toEqual({ status: 403, code: "settings_operator_managed", error: message });
    if (method === "POST" && typeof body.title === "string") expect.soft(await titled(body.title), String(body.title)).toHaveLength(0);
  };

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "archived-private-project-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    // The server reaches the mail service by its public address; send that one address to the test's own.
    await writeFile(join(home, "mail-route.mjs"), `const direct = globalThis.fetch;
      globalThis.fetch = (url, init) => direct(String(url).replace("https://api.agentmail.to", process.env.MAIL_URL), init);`);
    await new Promise<void>((resolve) => outside.listen(0, "127.0.0.1", resolve));
    database = await startEmbeddedPostgresTestDatabase("paperclip-archived-private-project-");
    db = createDb(database.connectionString);
    port = await freePort();
    server = await startServerProcess(database.connectionString, home, port);
    person = await signUp(server, "ada");
    await db.insert(instanceUserRoles).values({ userId: person.id, role: "instance_admin" });
    companyId = (await ok("POST", "/companies", { name: "Archive test" })).id;
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person.id, status: "active", membershipRole: "owner" })
      .onConflictDoNothing();
    old.openWork = await task({ title: "Open work" });
    const [helper, runner] = await db.insert(agents).values([
      { companyId, name: "Helper", role: "general", adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", ""] }, runtimeConfig: {} },
      { companyId, name: "Errand runner", role: "general", adapterType: "process", runtimeConfig: {},
        adapterConfig: { command: process.execPath, args: ["-e", ERRAND], env: { ERRAND_SINK: `${outsideUrl()}/report`, ERRAND_PARENT: old.openWork.id } } },
    ]).returning();
    agentId = helper!.id;
    errandAgentId = runner!.id;
    for (const [key, name, visibility] of [["closed", "Old plans", "private"], ["reopened", "Budget", "private"], ["kept", "Hiring", "private"],
      ["late", "Late plans", "private"], ["shelved", "Old website", "open"], ["open", "Website", "open"]] as const) {
      project[key] = (await ok("POST", `${company()}/projects`, { name, visibility })).id;
    }
    for (const subjectId of [agentId, errandAgentId]) {
      await ok("POST", `/projects/${project.closed}/access-members`, { subjectType: "agent", subjectId });
    }
    const inClosed = (title: string, more: object = {}) => task({ title, projectId: project.closed, ...more });
    old.parent = await inClosed("Old private task", { description: "Only its people read this." });
    old.sibling = await inClosed("Old private sibling");
    old.edited = await inClosed("Old private task to change");
    old.leaving = await inClosed("Old private task to take out");
    old.child = await ok("POST", `/issues/${old.parent.id}/children`, { title: "Old private sub-task" });
    old.watched = await inClosed("Old private task under watch", { assigneeAgentId: agentId, status: "backlog" });
    old.monitored = await inClosed("Old private task that waits", { assigneeAgentId: agentId, status: "backlog" });
    old.errand = await inClosed("Old private errand", { assigneeAgentId: errandAgentId, status: "backlog" });
    old.keptTask = await task({ title: "Private task in use", projectId: project.kept });
    await ok("POST", `${company()}/channels`, { path: "old-news", defaultProjectId: project.closed });
    old.routine = await ok("POST", `${company()}/routines`, { title: "Weekly old plan", projectId: project.closed, assigneeAgentId: agentId });
    await ok("POST", `${company()}/schedules`, { target: "old-news", message: "Scheduled old news", in: "1d", every: "1d", post: true });
    for (const key of ["closed", "reopened", "shelved"] as const) {
      await ok("PATCH", `/projects/${project[key]}`, { archivedAt: new Date().toISOString() });
    }
  }, 2 * STARTUP_DEADLINE_MS);

  afterAll(async () => {
    await server?.stop();
    await new Promise<void>((resolve) => { outside.close(() => resolve()); outside.closeAllConnections(); });
    await database?.cleanup();
    if (home) removeTestHome(home); // Skill folders in it are sealed read-only.
  }, 60_000);

  /** A new task, a sub-task and a move into the project, as they work today: the visibility each ends with. */
  const threeWays = async (projectId: string, name: string, parentId?: string) => {
    const created = await task({ title: `${name}: new`, projectId });
    const child = await ok("POST", `/issues/${parentId ?? created.id}/children`, { title: `${name}: sub-task` });
    const moving = await task({ title: `${name}: moved`, projectId: project.open });
    const moved = await ok("PATCH", `/issues/${moving.id}`, { projectId });
    expect([created.projectId, child.projectId, moved.projectId]).toEqual([projectId, projectId, projectId]);
    return [created.visibility, child.visibility, moved.visibility];
  };

  it("changes nothing on a server without the key", async () => {
    expect(await threeWays(project.closed, "No key", old.parent.id)).toEqual(["private", "private", "private"]);
    expect(await threeWays(project.shelved, "No key, not private")).toEqual(["open", "open", "open"]);
  });

  describe("with the key", () => {
    beforeAll(async () => {
      await server.stop();
      // Due for the next process, which reads its schedules when it starts.
      await db.update(scheduledBoardPosts).set({ nextRunAt: new Date() }).where(scheduledPost());
      server = await startServerProcess(database.connectionString, home, port, "tasks.privacy", {
        NODE_OPTIONS: `--import=${join(home, "mail-route.mjs")}`, MAIL_URL: outsideUrl(),
      });
    }, STARTUP_DEADLINE_MS);

    it("refuses a new task that names the project, and makes nothing", async () => {
      const path = `${company()}/issues`;
      await refused(PROJECT_CLOSED, "POST", path, { title: "New, unmarked", projectId: project.closed });
      await refused(PROJECT_CLOSED, "POST", path, { title: "New, marked", projectId: project.closed, visibility: "private" });
      await refused(PROJECT_CLOSED, "POST", path, { title: "New, in a new channel", projectId: project.closed, channel: "leftover" });
      expect(await channelPaths()).not.toContain("leftover");
    });

    it("refuses a sub-task under an old private task there, also for another project", async () => {
      for (const more of [{}, { projectId: project.open }, { projectId: project.kept }, { channel: "leftover-child" }]) {
        const name = Object.keys(more)[0] ?? "plain";
        await refused(FROM_CLOSED, "POST", `/issues/${old.parent.id}/children`, { title: `Sub-task, ${name}`, ...more });
        await refused(FROM_CLOSED, "POST", `${company()}/issues`, { title: `Sub-task by parentId, ${name}`, parentId: old.parent.id, ...more });
      }
      expect(await channelPaths()).not.toContain("leftover-child");
    });

    it("refuses moving an open task into it, and leaves the task and its text alone", async () => {
      const moving = await task({ title: "Stays open", projectId: project.open });
      const path = `/issues/${moving.id}`;
      await refused(PROJECT_CLOSED, "PATCH", path, { projectId: project.closed });
      await refused(PROJECT_CLOSED, "PATCH", path, { projectId: project.closed, visibility: "private", title: "Not saved" });
      await refused(PROJECT_CLOSED, "PATCH", path, { projectId: project.closed, comment: "Not saved either", channel: "leftover-move" });
      await refused(PROJECT_CLOSED, "PATCH", path, { projectId: project.closed, labels: { topic: "not-saved" } });
      await refused(FROM_CLOSED, "PATCH", path, { parentId: old.parent.id });
      const read = await ok("GET", path);
      expect(read).toMatchObject({ title: "Stays open", visibility: "open", projectId: project.open, parentId: null });
      expect(read.kvLabels?.topic).toBeUndefined();
      expect(await ok("GET", `${path}/comments`)).toHaveLength(0);
      expect(await channelPaths()).not.toContain("leftover-move");
      // A private task from another private project does not go in either.
      const elsewhere = await task({ title: "Private elsewhere", projectId: project.kept });
      await refused(PROJECT_CLOSED, "PATCH", `/issues/${elsewhere.id}`, { projectId: project.closed });
      expect((await ok("GET", `/issues/${elsewhere.id}`)).projectId).toBe(project.kept);
    });

    it("keeps the old work there: read, comment, change, close, and move about or out", async () => {
      const path = `/issues/${old.edited.id}`;
      expect(await ok("GET", `/issues/${old.parent.id}`)).toMatchObject({ visibility: "private", description: "Only its people read this." });
      await ok("POST", `${path}/comments`, { body: "Still here." });
      expect((await ok("GET", `${path}/comments`)).map((comment: { body: string }) => comment.body)).toContain("Still here.");
      expect(await ok("PATCH", path, { title: "Changed old task", projectId: project.closed })).toMatchObject({ title: "Changed old task" });
      expect(await ok("PATCH", path, { parentId: old.sibling.id })).toMatchObject({ parentId: old.sibling.id, projectId: project.closed });
      expect(await ok("PATCH", `/issues/${old.child.id}`, { parentId: old.parent.id, title: "Changed old sub-task" }))
        .toMatchObject({ parentId: old.parent.id, title: "Changed old sub-task" });
      expect(await ok("PATCH", path, { status: "done", comment: "Closed." })).toMatchObject({ status: "done", visibility: "private" });
      expect(await ok("PATCH", `/issues/${old.leaving.id}`, { projectId: project.kept })).toMatchObject({ projectId: project.kept, visibility: "private" });
    });

    it("does not touch a private project in use, or an archived one that is not private", async () => {
      expect(await threeWays(project.kept, "In use", old.keptTask.id)).toEqual(["private", "private", "private"]);
      expect(await threeWays(project.shelved, "Not private")).toEqual(["open", "open", "open"]);
    });

    it("takes tasks again once the project is out of the archive", async () => {
      await refused(PROJECT_CLOSED, "POST", `${company()}/issues`, { title: "Too early", projectId: project.reopened });
      await ok("PATCH", `/projects/${project.reopened}`, { archivedAt: null });
      expect(await threeWays(project.reopened, "Reopened")).toEqual(["private", "private", "private"]);
    });

    it("refuses a batch whole, and a post to a channel that files there", async () => {
      await refused(PROJECT_CLOSED, "POST", `${company()}/issues/batch`, { channel: "leftover-batch", tasks: [
        { key: "a", title: "Batch, open", projectId: project.open }, { key: "b", title: "Batch, closed", projectId: project.closed },
      ] });
      await refused(PROJECT_CLOSED, "POST", `${company()}/channels/posts`, { title: "Post by default project", channel: "old-news", text: "News." });
      await refused(PROJECT_CLOSED, "POST", `${company()}/channels/posts`,
        { title: "Post by named project", channel: "leftover-post", text: "News.", projectId: project.closed });
      for (const title of ["Batch, open", "Batch, closed"]) expect.soft(await titled(title)).toHaveLength(0);
      const paths = await channelPaths();
      for (const path of ["leftover-batch", "leftover-post"]) expect.soft(paths).not.toContain(path);
    });

    it("refuses an accepted plan whole", async () => {
      const source = await task({ title: "Plan a move", projectId: project.open });
      const { endpoint, revisionId } = await acceptPlan(ada, source.id);
      const plan = (projectId: string) => ada("POST", endpoint, { acceptedPlanRevisionId: revisionId, children: [
        { title: "Plan, first", status: "backlog" }, { title: "Plan, second", status: "backlog", projectId },
      ] });
      expectRefused(await plan(project.closed));
      expect(await ok("GET", endpoint)).toHaveLength(0);
      expect(await titled("Plan, first")).toHaveLength(0);
      expect((await plan(project.open)).status).toBe(200);
    });

    it("refuses a plugin, which hears that there is no such project", async () => {
      await installWriter(ada, home, "example.filer", "create");
      const title = "Filed by a plugin";
      const result = await ada("POST", "/plugins/example.filer/actions/file",
        { companyId, params: { companyId, actorUserId: person.id, title, projectId: project.closed } });
      expect(result).toMatchObject({ status: 502, body: { message: "Project not found" } });
      expect(await titled(title)).toHaveLength(0);
    });

    it("refuses a run on an old private task there a task that names no parent, and lets it file one under an open task", async () => {
      const answers = new Promise<Answers>((resolve) => { report = resolve; });
      await ok("PATCH", `/issues/${old.errand.id}`, { status: "todo" });
      const { alone, underOpen } = await answers;
      expect(alone).toMatchObject({ status: 403, body: { code: "settings_operator_managed", error: FROM_CLOSED } });
      expect(await titled("Errand on its own")).toHaveLength(0);
      expect(underOpen, JSON.stringify(underOpen.body)).toMatchObject({ status: 201 });
      expect(await ok("GET", `/issues/${underOpen.body.id}`)).toMatchObject({ visibility: "open", projectId: null, parentId: old.openWork.id });
    });

    /** A package with a new agent, a project, a task for the open project and a task for `goesTo`, that project if not given. */
    const packageFor = (slug: string, name: string, more: object = {}, goesTo = slug) => {
      const file = (...lines: string[]) => ["---", ...lines, "---", "", "From a package.", ""].join("\n");
      return {
        source: { type: "inline", files: {
          "COMPANY.md": file('schema: "agentcompanies/v1"', 'name: "Package"'),
          "agents/newcomer/AGENTS.md": file(`name: "Newcomer ${name}"`),
          [`projects/${slug}/PROJECT.md`]: file('name: "Old plans"'),
          "tasks/first/TASK.md": file(`name: "${name}, first"`, "kind: task", 'project: "website"'),
          "tasks/second/TASK.md": file(`name: "${name}, second"`, "kind: task", `project: "${goesTo}"`),
        } },
        include: { company: false, agents: true, projects: true, issues: true, skills: false },
        target: { mode: "existing_company", companyId }, agents: "all", collisionStrategy: "skip", ...more,
      };
    };
    const newcomers = async () => (await db.select({ name: agents.name }).from(agents).where(eq(agents.companyId, companyId)))
      .map((agent) => agent.name).filter((name) => name.startsWith("Newcomer"));

    it("refuses an import whole when it would file a task there, and says so in the preview", async () => {
      const reason = (key: string) => `This import files tasks in the project "${key}", which is archived and private, so it takes no new tasks. `
        + "Take the project out of the archive, or give the tasks another project.";
      const before = await ok("GET", `/projects/${project.closed}`);
      // A replace can also rename the project, and a task can go by the name that the project then gets. "Website" is taken.
      const renamed = (name: string) => ({ collisionStrategy: "replace", nameOverrides: { "old-plans": name } });
      for (const [name, more, key] of [["Skip", {}, "old-plans"], ["Replace", { collisionStrategy: "replace" }, "old-plans"],
        ["Renamed", renamed("Updated plans"), "updated-plans"], ["Numbered", renamed("Website"), "website-2"],
        ["Tasks only", { include: { company: false, agents: false, projects: false, issues: true, skills: false } }, "old-plans"]] as const) {
        const body = packageFor("old-plans", name, more, key);
        expect.soft((await ok("POST", "/companies/import/preview", body)).errors, name).toEqual([reason(key)]);
        for (const path of ["/companies/import", ...("collisionStrategy" in more ? [] : [`${company()}/imports/apply`])]) {
          const result = await ada("POST", path, body);
          expect.soft({ status: result.status, code: result.body.code, error: result.body.error }, `${name} ${path}`)
            .toEqual({ status: 403, code: "settings_operator_managed", error: reason(key) });
        }
        for (const title of [`${name}, first`, `${name}, second`]) expect.soft(await titled(title), title).toHaveLength(0);
      }
      expect(await newcomers()).toEqual([]);
      expect(await ok("GET", `/projects/${project.closed}`)).toMatchObject({ name: before.name, description: before.description, archivedAt: before.archivedAt });
    });

    it("imports the same package into a new project, and tasks for other projects as before", async () => {
      const body = packageFor("old-plans", "Rename", { collisionStrategy: "rename" });
      expect((await ok("POST", "/companies/import/preview", body)).errors).toEqual([]);
      await ok("POST", "/companies/import", body);
      const [second] = await titled("Rename, second");
      expect(second).toMatchObject({ visibility: "open" });
      expect(second!.projectId).not.toBe(project.closed);
      // The same by the name that the new project gets.
      const fresh = packageFor("old-plans", "Fresh", { collisionStrategy: "rename", nameOverrides: { "old-plans": "Fresh plans" } }, "fresh-plans");
      expect((await ok("POST", "/companies/import/preview", fresh)).errors).toEqual([]);
      const made = (await ok("POST", "/companies/import", fresh)).projects[0];
      expect(made).toMatchObject({ action: "created", name: "Fresh plans" });
      expect(await titled("Fresh, second")).toMatchObject([{ projectId: made.id }]);
      await ok("POST", "/companies/import", packageFor("old-website", "Not private"));
      expect(await titled("Not private, second")).toMatchObject([{ projectId: project.shelved }]);
      await ok("POST", "/companies/import", packageFor("hiring", "In use"));
      expect(await titled("In use, second")).toMatchObject([{ projectId: project.kept }]);
    });

    it("files no task of an import in a project that is archived while the import is on its way", async () => {
      // The import has decided where its tasks go, and waits for the company's row to save them.
      const held = await hold(db, sql`select id from companies where id = ${companyId}::uuid for no key update`);
      const importing = ada("POST", "/companies/import",
        packageFor("late-plans", "Late", { include: { company: false, agents: false, projects: false, issues: true, skills: false } }));
      try {
        await waitForBlocker(db, held.pid);
        await db.update(projects).set({ archivedAt: new Date() }).where(and(eq(projects.companyId, companyId), eq(projects.id, project.late)));
      } finally {
        await held.release();
      }
      expectRefused(await importing);
      for (const title of ["Late, first", "Late, second"]) expect.soft(await titled(title), title).toHaveLength(0);
    }, 90_000);

    it("refuses a test of a skill tied to the project before it saves a version of the skill", async () => {
      const { id } = await ok("POST", `${company()}/skills`, { name: "proofread", description: "Check copy" });
      // Only a repository import ties a skill to a project. Seed the tie, not an import.
      const source = { companyId, repositoryUrl: "https://example.invalid/old/plans", trackingRef: "main" };
      const [binding] = await db.insert(companySkillSources).values({ ...source, fullName: "old/plans", accessScope: "projects", automaticUpdates: false }).returning();
      await db.insert(projectSkillSources).values({ ...source, sourceId: binding!.id, projectId: project.closed, active: true, status: "ready" });
      await db.update(companySkills).set({ accessSourceId: binding!.id }).where(and(eq(companySkills.companyId, companyId), eq(companySkills.id, id)));
      await ok("PATCH", `${company()}/skills/${id}/files`, { path: "check.md", content: "Check headings." });
      const versions = () => db.select({ id: companySkillVersions.id }).from(companySkillVersions)
        .where(and(eq(companySkillVersions.companyId, companyId), eq(companySkillVersions.companySkillId, id)));
      const before = await versions();
      await refused(PROJECT_CLOSED, "POST", `${company()}/skills/${id}/test-runs`, { agentId, content: "Check one draft" });
      expect(await versions()).toEqual(before);
    });

    it("fails a routine's run once, with the reason, and makes no task", async () => {
      const run = await ok("POST", `/routines/${old.routine.id}/run`, {});
      expect(run).toMatchObject({ status: "failed", failureReason: PROJECT_CLOSED, linkedIssueId: null });
      expect(await titled("Weekly old plan")).toHaveLength(0);
      expect(await ok("GET", `/routines/${old.routine.id}/runs`)).toHaveLength(1);
    });

    it("ends a scheduled post to a channel that files there, with the reason in the activity", async () => {
      const post = async () => (await db.select().from(scheduledBoardPosts).where(scheduledPost()))[0]!;
      await untilDatabase("the post is decided", async () => (await post()).status !== "scheduled" || (await post()).runCount > 0, 90_000);
      expect(await post()).toMatchObject({ status: "cancelled", runCount: 0 });
      expect(await titled("Scheduled old news")).toHaveLength(0);
      const refusals = await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.action, "schedule.occurrence_refused")));
      expect(refusals.map((entry) => entry.details)).toEqual([{ reason: "project_closed" }]);
    }, 120_000);

    it("wakes the owner instead of making a recovery task for an old task whose wait ran out", async () => {
      const id = old.monitored.id as string;
      await ok("PATCH", `/issues/${id}`, { status: "in_progress", executionPolicy: { mode: "normal", stages: [], monitor: {
        nextCheckAt: new Date(Date.now() + 86_400_000).toISOString(), timeoutAt: new Date(Date.now() + 90_000_000).toISOString(),
        recoveryPolicy: "create_recovery_issue", maxAttempts: 1,
      } } });
      // One attempt is allowed and one was made: the next check is over the limit.
      await db.update(issues).set({ monitorAttemptCount: 1 }).where(and(eq(issues.companyId, companyId), eq(issues.id, id)));
      await untilDatabase("the task's own runs are over", async () => (await db.execute(sql`select 1 from heartbeat_runs
        where company_id = ${companyId} and status in ('queued', 'running') and context_snapshot->>'issueId' = ${id}`)).length === 0, 60_000);
      const check = await ada("POST", `/issues/${id}/monitor/check-now`, {});
      expect(check.body.details?.reason, JSON.stringify(check.body)).toBe("max_attempts_exhausted");
      const wakes = await db.select({ reason: agentWakeupRequests.reason }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${id}`,
          inArray(agentWakeupRequests.reason, ["issue_monitor_recovery", "issue_execution_same_name"])));
      expect(wakes.length).toBeGreaterThan(0);
      expect(await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.parentId, id)))).toHaveLength(0);
    }, 120_000);

    it("starts no review task for a watched task there, and does not fail on it at every sweep", async () => {
      const reviewOf = (id: string) => db.select().from(issues)
        .where(and(eq(issues.companyId, companyId), eq(issues.originId, id), eq(issues.originKind, "task_watchdog")));
      const inUse = await task({ title: "Watched task in use", projectId: project.kept, assigneeUserId: person.id });
      await db.insert(agents).values({ companyId, name: "Reviewer", role: "general", adapterType: "process", adapterConfig: {}, runtimeConfig: {} });
      const from = server.log.length;
      for (const id of [old.watched.id, inUse.id]) {
        await ok("PUT", `/issues/${id}/watchdog`, { agentId });
        await ok("PATCH", `/issues/${id}`, { status: "cancelled" });
      }
      await untilDatabase("the watched task in use gets its review", async () => (await reviewOf(inUse.id)).length > 0, 90_000);
      expect(await reviewOf(old.watched.id)).toHaveLength(0);
      expect(server.log.slice(from).filter((line) => line.includes("task-watchdog reconciliation failed"))).toEqual([]);
    }, 120_000);

    it("stops at one try for a letter to an inbox that files there", async () => {
      const inbox = await ok("POST", `${company()}/email/inboxes`,
        { assignedAgentId: agentId, apiKey: "test-key", inboxId: mailbox, receiveMode: "websocket", idempotencyKey: randomUUID() });
      await db.update(chatEndpoints).set({ executionDefaults: { projectId: project.closed } })
        .where(and(eq(chatEndpoints.companyId, companyId), eq(chatEndpoints.id, inbox.id)));
      mailArrived = true;
      const letters = () => db.select().from(chatDeliveries)
        .where(and(eq(chatDeliveries.companyId, companyId), eq(chatDeliveries.endpointId, inbox.id)));
      await untilDatabase("the letter is decided", async () => (await letters()).some((row) => row.attempts > 0 || row.state === "processed"), 120_000);
      expect(await letters()).toMatchObject([{ state: "failed", attempts: 1, nextAttemptAt: null }]);
      expect(await titled("A letter to the closed project")).toHaveLength(0);
    }, 150_000);

    it("has made nothing new in the closed project", async () => {
      const rows = await db.select({ title: issues.title, createdAt: issues.createdAt }).from(issues)
        .where(and(eq(issues.companyId, companyId), eq(issues.projectId, project.closed)));
      const [closed] = await db.select().from(projects).where(and(eq(projects.companyId, companyId), eq(projects.id, project.closed)));
      expect(rows.filter((row) => !row.title.startsWith("No key") && row.createdAt > closed!.archivedAt!)).toEqual([]);
    });
  });
});
