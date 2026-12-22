// Fork: export respects task visibility. Real routes, real authorization, embedded PostgreSQL.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents, authUsers, companies, companyMemberships, heartbeatRuns, instanceUserRoles, issueComments, issueRelations,
  issueLabels, issues, issueWorkProducts, labels, projectAccessMembers, projects, routines, userCompanyPreferences,
} from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { errorHandler } from "../middleware/error-handler.js";
import { companyRoutes } from "../routes/companies.js";
import { issueRoutes } from "../routes/issues.js";
import { documentService } from "../services/documents.js";
import { issueService } from "../services/issues.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const WARNING = "Tasks you can't open are not in this export.";
const include = { company: true, agents: true, projects: true, issues: true, skills: false };
const TIMEOUT = 180_000;

describeEmbeddedPostgres("company export respects task visibility (fork)", () => {
  const ctx = useEmbeddedPostgres("company-export-visibility-");
  const companyId = randomUUID();
  const prefix = `V${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`;
  const users = { ada: `ada-${randomUUID()}`, ben: `ben-${randomUUID()}`, cleo: `cleo-${randomUUID()}`, admin: `admin-${randomUUID()}` };
  const chief = randomUUID(), helper = randomUUID(), benRun = randomUUID(), idleRun = randomUUID();
  const openProject = randomUUID(), hiddenProject = randomUUID(), quietProject = randomUUID(), sealedProject = randomUUID();
  type Task = { id: string; identifier: string | null; title: string };
  const tasks: Record<string, Task> = {};
  let storageDir = "";
  let storage: ReturnType<typeof createStorageService>;
  let privateAssetId = "";

  const human = (userId: string, role: string, source: string, isInstanceAdmin = false) => ({
    type: "board", source, userId, companyIds: [companyId],
    memberships: [{ companyId, membershipRole: role, status: "active" }], isInstanceAdmin,
  });
  const agent = (runId: string, onBehalfOfUserId?: string) => ({
    type: "agent", source: "agent_jwt", agentId: chief, companyId, runId, ...(onBehalfOfUserId ? { onBehalfOfUserId, onBehalfOfMemberships: [{ companyId, membershipRole: "operator", status: "active" }] } : {}),
  });
  const requesters = () => ({
    "Ada (owner)": human(users.ada, "owner", "session"),
    "Ben (session)": human(users.ben, "operator", "session"),
    "Ben (board key)": human(users.ben, "operator", "board_key"),
    "Cleo": human(users.cleo, "operator", "session"),
    "instance admin": human(users.admin, "owner", "session", true),
    "ceo agent for Ben": agent(benRun, users.ben),
    "ceo agent for nobody": agent(idleRun),
  });

  function app(actor: object) {
    const server = express();
    server.use(express.json({ limit: "20mb" }));
    server.use((req, _res, next) => { (req as any).actor = structuredClone(actor); next(); });
    server.use("/api/companies", companyRoutes(ctx.db, storage));
    server.use("/api", issueRoutes(ctx.db, storage));
    server.use(errorHandler);
    return server;
  }

  async function task(key: string, values: Partial<typeof issues.$inferInsert> = {}) {
    const number = Object.keys(tasks).length + 1;
    const title = `Title of ${key} ${randomUUID().slice(0, 8)}`;
    const [row] = await ctx.db.insert(issues).values({
      companyId, title, status: "todo", issueNumber: number, identifier: `${prefix}-${number}`,
      responsibleUserId: users.ada, createdByUserId: users.ada, ...values,
    }).returning();
    tasks[key] = { id: row!.id, identifier: row!.identifier!, title };
    return tasks[key]!;
  }

  async function attach(issueId: string, filename: string, text: string, userId: string) {
    const stored = await storage.putFile({
      companyId, namespace: `issues/${issueId}`, originalFilename: filename, contentType: "text/plain", body: Buffer.from(text),
    });
    return issueService(ctx.db).createAttachment({ ...stored, issueId, createdByUserId: userId });
  }

  beforeAll(async () => {
    storageDir = await mkdtemp(join(tmpdir(), "export-visibility-"));
    storage = createStorageService(createLocalDiskStorageProvider(storageDir));
    const db = ctx.db;
    for (const [name, id] of Object.entries(users)) {
      await db.insert(authUsers).values({ id, name, email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    }
    await db.insert(companies).values({ id: companyId, name: `Visibility ${prefix}`, issuePrefix: prefix, requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: users.ada });
    for (const [userId, role] of [[users.ada, "owner"], [users.ben, "operator"], [users.cleo, "operator"], [users.admin, "owner"]] as const) {
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: role });
      await ensureHumanRoleDefaultGrants(db, { companyId, principalId: userId, membershipRole: role, grantedByUserId: null });
    }
    await db.insert(instanceUserRoles).values({ userId: users.admin, role: "instance_admin" });
    for (const [id, name, role] of [[chief, "Chief", "ceo"], [helper, "Helper", "general"]] as const) {
      await db.insert(agents).values({ id, companyId, name, role, adapterType: "process", status: "idle" });
      await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: id, status: "active", membershipRole: "member" });
    }
    await db.insert(heartbeatRuns).values([
      { id: benRun, companyId, agentId: chief, responsibleUserId: users.ben, status: "running" },
      { id: idleRun, companyId, agentId: chief, status: "running" },
    ]);
    await db.insert(projects).values([
      { id: openProject, companyId, name: "Open project" },
      { id: hiddenProject, companyId, name: "Cleo hidden project", description: "Cleo hidden project text", visibility: "private" },
      // Open, but the only task in it is Cleo's private one.
      { id: quietProject, companyId, name: "Quiet quarry" },
      // Private: Cleo and the ceo agent are members, Ben is not.
      { id: sealedProject, companyId, name: "Sealed plans", visibility: "private" },
    ]);
    await db.insert(projectAccessMembers).values([
      { companyId, projectId: sealedProject, subjectType: "user", subjectId: users.cleo },
      { companyId, projectId: sealedProject, subjectType: "agent", subjectId: chief },
    ]);
    await db.insert(projectAccessMembers).values({ companyId, projectId: hiddenProject, subjectType: "user", subjectId: users.cleo });

    const mine = { responsibleUserId: users.cleo, createdByUserId: users.cleo };
    const open = await task("open", { projectId: openProject, description: "Open description" });
    const secret = await task("cleoPrivate", { ...mine, visibility: "private", description: "Cleo secret description", projectId: quietProject, monitorScheduledBy: "board" });
    await task("cleoChild", { ...mine, visibility: "private", parentId: secret.id, privacyRootIssueId: secret.id });
    await task("cleoChat", { ...mine, visibility: "private", scope: "chat", conversationState: "active", conversationAgentId: helper, conversationUserId: users.cleo, assigneeAgentId: helper });
    await task("inHiddenProject", { ...mine, projectId: hiddenProject });
    await task("underPrivate", { parentId: secret.id });
    await task("benPrivate", { responsibleUserId: users.ben, createdByUserId: users.ben, visibility: "private" });
    await task("cleoForChief", { ...mine, visibility: "private", assigneeAgentId: chief });
    await task("inSealedProject", { ...mine, projectId: sealedProject });
    const [label] = await db.insert(labels).values({ companyId, name: "Cleo label", color: "#000000" }).returning();
    await db.insert(issueLabels).values({ companyId, issueId: secret.id, labelId: label!.id });
    await db.insert(issueWorkProducts).values({ companyId, issueId: secret.id, type: "pull_request", provider: "github", title: "Cleo secret work", status: "active" });
    await db.insert(routines).values({ companyId, projectId: sealedProject, title: "Sealed routine", assigneeAgentId: helper, createdByUserId: users.cleo, responsibleUserId: users.cleo });

    // Through the product, as a person makes them: Cleo's private task and her chat with an agent.
    const cleo = app(human(users.cleo, "operator", "session"));
    const made = await request(cleo).post(`/api/companies/${companyId}/issues`)
      .send({ title: "Avery private title", description: "Avery private body", visibility: "private" });
    expect(made.status, JSON.stringify(made.body)).toBe(201);
    expect((await request(cleo).post(`/api/issues/${made.body.id}/comments`).send({ body: "PRIVATE-TASK-WORD" })).status).toBe(201);
    tasks.madePrivate = { id: made.body.id, identifier: made.body.identifier, title: "Avery private title" };
    const [writer] = await db.insert(agents).values({ companyId, name: "Writer", role: "general", adapterType: "process", status: "paused" }).returning();
    const chat = await request(cleo).post(`/api/companies/${companyId}/chats/${writer!.id}`).send({});
    expect(chat.status, JSON.stringify(chat.body)).toBeLessThan(300);
    const said = await request(cleo).post(`/api/issues/${chat.body.id}/comments`).send({ body: "PRIVATE-CHAT-WORD", clientRequestId: randomUUID() });
    expect(said.status, JSON.stringify(said.body)).toBe(201);
    await db.update(issues).set({ title: "Avery chat title" }).where(eq(issues.id, chat.body.id));
    tasks.madeChat = { id: chat.body.id, identifier: chat.body.identifier, title: "Avery chat title" };

    await db.insert(issueRelations).values({ companyId, issueId: secret.id, relatedIssueId: open.id, type: "blocks" });

    const attachment = await attach(secret.id, "cleo-secret-file.txt", "Cleo secret file bytes", users.cleo);
    privateAssetId = attachment.assetId;
    await db.insert(issueComments).values([
      { companyId, issueId: secret.id, authorUserId: users.cleo, authorType: "user", body: `Cleo secret comment ![x](/api/assets/${privateAssetId}/content)` },
      { companyId, issueId: tasks.cleoChat!.id, authorUserId: users.cleo, authorType: "user", body: "Cleo secret chat line" },
      { companyId, issueId: open.id, authorUserId: users.ada, authorType: "user", body: "Open comment", metadata: { version: 1, sections: [{ rows: [
        { type: "text", text: "Open row" },
        { type: "issue_link", issueId: secret.id, identifier: secret.identifier, title: secret.title },
      ] }] } as never },
    ]);
    await documentService(db).upsertIssueDocument({ issueId: secret.id, key: "plan", title: "Cleo secret plan", format: "markdown", body: "Cleo secret document", createdByUserId: users.cleo });
    await documentService(db).upsertIssueDocument({ issueId: open.id, key: "plan", title: "Open plan", format: "markdown", body: "Open document", createdByUserId: users.ada });
    await attach(open.id, "open-file.txt", "Open file bytes", users.ada);
    await db.insert(routines).values({ companyId, projectId: hiddenProject, title: "Cleo hidden routine", assigneeAgentId: helper, createdByUserId: users.cleo, responsibleUserId: users.cleo });
  }, TIMEOUT);

  afterAll(async () => { if (storageDir) await rm(storageDir, { recursive: true, force: true }); });

  /** Every number a selector can name. A chat made through the product has none. */
  const numbers = () => Object.values(tasks).flatMap((entry) => entry.identifier ? [entry.identifier] : []);

  /** The whole answer plus the decoded text of every file in the bundle. */
  function everything(body: any) {
    const decoded = Object.values(body.files ?? {}).map((file: any) =>
      typeof file === "string" ? file : Buffer.from(file.data, "base64").toString("utf8"));
    return `${JSON.stringify(body)}\n${decoded.join("\n")}`;
  }

  function secrets() {
    const hidden = ["cleoPrivate", "cleoChild", "cleoChat", "inHiddenProject", "madePrivate", "madeChat"].map((key) => tasks[key]!);
    return [
      ...hidden.flatMap((entry) => [entry.id, entry.title, ...(entry.identifier ? [entry.identifier + '"', entry.identifier.toLowerCase() + "/"] : [])]),
      "Cleo secret", "cleo-secret-file", "Cleo hidden", "cleo-hidden", hiddenProject, privateAssetId,
      "PRIVATE-TASK-WORD", "PRIVATE-CHAT-WORD", "Avery private body", "Cleo label",
    ];
  }

  async function post(actor: object, path: string, body: object = { include }) {
    const response = await request(app(actor)).post(`/api/companies/${companyId}/${path}`).send(body);
    expect(response.status, JSON.stringify(response.body).slice(0, 2000)).toBe(200);
    return response.body;
  }

  it.each(["Ben (session)", "Ben (board key)", "ceo agent for Ben", "ceo agent for nobody"] as const)(
    "%s gets nothing of Cleo's on any of the four routes, and the open task whole", async (name) => {
      const actor = requesters()[name];
      for (const path of ["export", "exports/preview", "exports"]) {
        const body = await post(actor, path);
        const text = everything(body);
        expect(secrets().filter((value) => text.includes(value)), path).toEqual([]);
        expect(body.warnings.filter((warning: string) => warning === WARNING), path).toHaveLength(1);
        expect(body.warnings.filter((warning: string) => /outside this export|workspace/.test(warning)), path).toEqual([]);
        for (const value of [tasks.open!.title, "Open description", "Open comment", "Open row", "Open document", "Open file bytes", "open-file.txt"]) {
          expect(text, `${path}: ${value}`).toContain(value);
        }
      }
      const fidelity = await request(app(actor)).get(`/api/companies/${companyId}/export/fidelity`);
      expect(fidelity.status).toBe(200);
      expect(fidelity.body.counts).toMatchObject({
        issueDocuments: 1, issueAttachments: 1, issueBlockerRelations: 0, issueLabelReferences: 0, issueWorkProducts: 0, issueMonitors: 0,
      });
      expect(fidelity.body.warnings.filter((warning: any) => warning.message === WARNING)).toHaveLength(1);
    }, TIMEOUT);

  it("Cleo gets her own", async () => {
    const body = await post(requesters().Cleo, "exports", { include, issues: numbers() });
    const text = everything(body);
    for (const value of ["Cleo secret description", "Cleo secret comment", "Cleo secret document", "Cleo secret file bytes",
      "Cleo secret chat line", "Cleo hidden project text"]) {
      expect(text).toContain(value);
    }
    expect(text).not.toContain(tasks.benPrivate!.title);
    expect(body.warnings).toContain(WARNING);
  }, TIMEOUT);

  it("the instance admin's export stays whole", async () => {
    const body = await post(requesters()["instance admin"], "exports");
    const text = everything(body);
    for (const value of ["Cleo secret description", "Cleo secret document", "Cleo secret file bytes", "Cleo hidden routine", tasks.benPrivate!.title]) {
      expect(text).toContain(value);
    }
    expect(body.warnings).not.toContain(WARNING);
  }, TIMEOUT);

  it("in the export equals the task page giving 200, for every requester and task", async () => {
    const exported: Record<string, boolean> = {};
    const page: Record<string, boolean> = {};
    for (const [name, actor] of Object.entries(requesters())) {
      // Selected one by one, so chats (never part of a whole export) are asked for too.
      const body = await post(actor, "exports", { include, issues: numbers() });
      const text = everything(body);
      for (const [key, entry] of Object.entries(tasks).filter(([, value]) => value.identifier)) {
        const response = await request(app(actor)).get(`/api/issues/${entry.id}`);
        expect([200, 404]).toContain(response.status);
        page[`${name} / ${key}`] = response.status === 200;
        exported[`${name} / ${key}`] = text.includes(`name: "${entry.title}"`);
      }
    }
    expect(exported).toEqual(page);
    expect(page["Ben (session) / cleoPrivate"]).toBe(false);
    expect(page["Cleo / cleoPrivate"]).toBe(true);
  }, TIMEOUT);

  it("the instance admin's counts stay whole", async () => {
    const response = await request(app(requesters()["instance admin"])).get(`/api/companies/${companyId}/export/fidelity`);
    expect(response.body.counts).toMatchObject({
      issueDocuments: 2, issueAttachments: 2, issueBlockerRelations: 1, issueLabelReferences: 1, issueWorkProducts: 1, issueMonitors: 1,
    });
    expect(response.body.warnings.filter((warning: any) => warning.message === WARNING)).toEqual([]);
  }, TIMEOUT);

  it("an agent run for a member gets what that member may read, whatever the agent may read itself", async () => {
    // As the primary agent of the owner, the ceo agent opens every task on the task page.
    await ctx.db.insert(userCompanyPreferences).values({ companyId, userId: users.ada, primaryAgentId: chief });
    try {
      const run = requesters()["ceo agent for Ben"];
      expect((await request(app(run)).get(`/api/issues/${tasks.cleoPrivate!.id}`)).status).toBe(200);
      const identifiers = numbers();
      for (const path of ["export", "exports/preview", "exports"]) {
        for (const body of [{ include }, { include, issues: identifiers }, { include, projectIssues: [quietProject, sealedProject, hiddenProject] }]) {
          // A not-found warning repeats the selector the caller sent; that is not the export telling.
          const answer = await post(run, path, body);
          answer.warnings = answer.warnings.filter((warning: string) => !warning.startsWith("Project-issues selector"));
          if (answer.manifest) delete answer.manifest.warnings;
          const text = everything(answer);
          expect([...secrets(), "Sealed plans", "Sealed routine", tasks.cleoForChief!.title].filter((value) => text.includes(value)), path).toEqual([]);
        }
      }
      const counts = async (actor: object) => (await request(app(actor)).get(`/api/companies/${companyId}/export/fidelity`)).body.counts;
      expect(await counts(run)).toEqual({ ...await counts(requesters()["Ben (session)"]), activityLogEntries: expect.any(Number) });
    } finally {
      await ctx.db.delete(userCompanyPreferences).where(eq(userCompanyPreferences.companyId, companyId));
    }
  }, TIMEOUT);

  it("a private project the agent belongs to and its person does not is left out, with its routine", async () => {
    const forBen = everything(await post(requesters()["ceo agent for Ben"], "exports"));
    expect(["Sealed plans", "Sealed routine", tasks.inSealedProject!.title].filter((value) => forBen.includes(value))).toEqual([]);
    const forNobody = everything(await post(requesters()["ceo agent for nobody"], "exports"));
    expect(forNobody).toContain("Sealed plans");
  }, TIMEOUT);

  it("a project reached only through a hidden task does not show its name", async () => {
    const tasksOnly = { company: true, agents: false, projects: false, issues: true, skills: false };
    const actor = requesters()["Ben (session)"];
    for (const path of ["export", "exports/preview", "exports"]) {
      for (const body of [{ include: tasksOnly }, { include: tasksOnly, issues: [tasks.cleoPrivate!.identifier] }]) {
        const text = everything(await post(actor, path, body));
        expect(text, path).not.toContain("Quiet quarry");
        expect(text, path).not.toContain("quiet-quarry");
      }
    }
    expect(everything(await post(requesters().Cleo, "exports", { include: tasksOnly }))).toContain("Quiet quarry");
  }, TIMEOUT);

  it("what a person makes through the product stays theirs, by any road", async () => {
    const ben = requesters()["Ben (session)"], cleo = requesters().Cleo;
    expect((await request(app(ben)).get(`/api/issues/${tasks.madePrivate!.id}`)).status).toBe(404);
    expect((await request(app(ben)).get(`/api/issues/${tasks.madePrivate!.id}/comments`)).status).toBe(404);
    expect(tasks.madeChat!.identifier).toBeNull();
    const words = ["PRIVATE-TASK-WORD", "PRIVATE-CHAT-WORD", "Avery private title", "Avery chat title"];
    const found = async (actor: object, path: string, body: object) => {
      const text = everything(await post(actor, path, body));
      return words.filter((word) => text.includes(word));
    };
    const only = { issues: true, agents: false, skills: false, projects: false };
    for (const path of ["export", "exports/preview", "exports"]) {
      expect(await found(ben, path, { include: only }), path).toEqual([]);
      // A whole export never carries chats; its owner gets the private task.
      expect(await found(cleo, path, { include: only }), path).toEqual(["PRIVATE-TASK-WORD", "Avery private title"]);
      expect(await found(ben, path, { include: only, issues: [tasks.madeChat!.id] }), path).toEqual([]);
      expect(await found(ben, path, { include: only, issues: [tasks.cleoChat!.identifier!] }), path).toEqual([]);
      // Its owner gets a numbered chat by its number.
      expect(everything(await post(cleo, path, { include: only, issues: [tasks.cleoChat!.identifier!] })), path)
        .toContain("Cleo secret chat line");
    }
    const unknownRoute = await request(app(ben)).post(`/api/companies/${companyId}/export/preview`).send({ include: only });
    expect(unknownRoute.status).toBe(404);
  }, TIMEOUT);

  it("asking for a task or project one may not read answers as for a missing one", async () => {
    const actor = requesters()["Ben (session)"];
    const missingIdentifier = `${prefix}-99999`;
    const missingId = randomUUID();
    const normal = (body: any, selector: string) => {
      delete body.manifest.generatedAt;
      return JSON.stringify(body).replaceAll(selector, "SELECTOR");
    };
    const cases: Array<[string, string, string]> = [
      ["issues", tasks.cleoPrivate!.identifier!, missingIdentifier],
      ["issues", tasks.cleoChat!.identifier!, missingIdentifier],
      ["issues", tasks.madeChat!.id, missingId],
      ["issues", tasks.cleoPrivate!.id, missingId],
      ["projects", hiddenProject, missingId],
      ["projectIssues", hiddenProject, missingId],
    ];
    for (const [field, hidden, missing] of cases) {
      for (const path of ["export", "exports/preview", "exports"]) {
        const asked = await post(actor, path, { include, [field]: [hidden] });
        const absent = await post(actor, path, { include, [field]: [missing] });
        expect(normal(asked, hidden), `${field} ${path}`).toEqual(normal(absent, missing));
      }
    }
  }, TIMEOUT);
});
