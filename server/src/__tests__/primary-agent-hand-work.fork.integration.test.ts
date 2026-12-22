// test-budget:allow-standalone-db: exercise the authenticated agent and human routes that hand one-time work to another person's main agent.
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, heartbeatRuns, issues,
  documents, documentRevisions, issueDocuments, issueThreadInteractions,
  principalPermissionGrants, routines, userCompanyPreferences,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import express from "express";
import request from "supertest";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { createHostClientHandlers } from "@paperclipai/plugin-sdk";
import { actorMiddleware } from "../middleware/auth.js";
import { pluginRoutes } from "../routes/plugins.js";
import { pluginLoader } from "../services/plugin-loader.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { createPluginToolDispatcher } from "../services/plugin-tool-dispatcher.js";
import { getTaskDrainStatus } from "../services/heartbeat.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe.skipIf(!recoveryPostgresSupport.supported)("handing one-time work to another person's main agent", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const oldPrivacy = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
  const oldSplit = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  let companyId: string, foreignCompanyId: string;
  let personP: string, personQ: string, personR: string, personInactive: string, foreignPerson: string;
  let mainAgentM: string, secondMainAgentM2: string, ordinaryAgentH: string, ownerAgentK: string, otherAgentR: string, inactiveAgentH: string, foreignAgent: string;
  const HANDOVER_WAIT_KEY = "primary-agent-handover";
  const runIds = new Map<string, string>();

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    // The API admits the wake. No controller or model runs in this test process.
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    server = await startRunnerApiTestServer({ humanSessions: true });
    const { db } = server;
    companyId = randomUUID();
    foreignCompanyId = randomUUID();
    personP = randomUUID();
    personQ = randomUUID();
    personR = randomUUID();
    personInactive = randomUUID();
    foreignPerson = randomUUID();
    mainAgentM = randomUUID();
    secondMainAgentM2 = randomUUID();
    ordinaryAgentH = randomUUID();
    ownerAgentK = randomUUID();
    otherAgentR = randomUUID();
    inactiveAgentH = randomUUID();
    foreignAgent = randomUUID();
    const now = new Date();
    await db.insert(companies).values([
      { id: companyId, name: "Hand work company", issuePrefix: `H${companyId.replaceAll("-", "").slice(0, 7)}` },
      { id: foreignCompanyId, name: "Other company", issuePrefix: `O${foreignCompanyId.replaceAll("-", "").slice(0, 7)}` },
    ]);
    await db.insert(authUsers).values([
      { id: personP, name: "Person P", email: `${personP}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: personQ, name: "Person Q", email: `${personQ}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: personR, name: "Person R", email: `${personR}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: personInactive, name: "Inactive person", email: `${personInactive}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: foreignPerson, name: "Foreign person", email: `${foreignPerson}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
    ]);
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: personP, status: "active", membershipRole: "member" },
      { companyId, principalType: "user", principalId: personQ, status: "active", membershipRole: "member" },
      { companyId, principalType: "user", principalId: personR, status: "active", membershipRole: "member" },
      { companyId, principalType: "user", principalId: personInactive, status: "archived", membershipRole: "member" },
      { companyId: foreignCompanyId, principalType: "user", principalId: foreignPerson, status: "active", membershipRole: "member" },
    ]);
    const memberGrants = ["agents:configure", "tasks:assign", "agents:create", "skills:create"];
    await db.insert(principalPermissionGrants).values([
      ...[personP, personQ, personR, personInactive].flatMap((userId) => memberGrants.map((permissionKey) => ({
        companyId, principalType: "user", principalId: userId, permissionKey,
      }))),
      ...["agents:configure", "tasks:assign"].flatMap((permissionKey) => ({
        companyId: foreignCompanyId, principalType: "user", principalId: foreignPerson, permissionKey,
      })),
    ]);
    await db.insert(agents).values([
      { id: mainAgentM, companyId, name: "Q main agent", createdByUserId: personQ, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, status: "idle" },
      { id: secondMainAgentM2, companyId, name: "R main agent", createdByUserId: personR, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, status: "idle" },
      { id: ordinaryAgentH, companyId, name: "P ordinary agent", createdByUserId: personP, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false } }, status: "idle" },
      { id: ownerAgentK, companyId, name: "Q ordinary agent", createdByUserId: personQ, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false } }, status: "idle" },
      { id: otherAgentR, companyId, name: "R ordinary agent", createdByUserId: personR, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false } }, status: "idle" },
      { id: inactiveAgentH, companyId, name: "Inactive person's agent", createdByUserId: personInactive, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false } }, status: "idle" },
      { id: foreignAgent, companyId: foreignCompanyId, name: "Foreign agent", createdByUserId: foreignPerson, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false } }, status: "idle" },
    ]);
    await db.insert(userCompanyPreferences).values([
      { companyId, userId: personQ, primaryAgentId: mainAgentM, primaryAgentInitialized: true, primaryAgentHandover: "wait" },
      { companyId, userId: personR, primaryAgentId: secondMainAgentM2, primaryAgentInitialized: true, primaryAgentHandover: "wait" },
    ]);
    await db.insert(companyMemberships).values([
      { companyId, principalType: "agent", principalId: ordinaryAgentH, status: "active", membershipRole: "member" },
      { companyId, principalType: "agent", principalId: ownerAgentK, status: "active", membershipRole: "member" },
      { companyId, principalType: "agent", principalId: otherAgentR, status: "active", membershipRole: "member" },
      { companyId, principalType: "agent", principalId: inactiveAgentH, status: "active", membershipRole: "member" },
      { companyId: foreignCompanyId, principalType: "agent", principalId: foreignAgent, status: "active", membershipRole: "member" },
    ]);
    await db.insert(principalPermissionGrants).values([
      ...[ordinaryAgentH, ownerAgentK, otherAgentR, inactiveAgentH].flatMap((agentId) => ["agents:configure", "tasks:assign"].map((permissionKey) => ({
        companyId, principalType: "agent", principalId: agentId, permissionKey,
      }))),
    ]);
    const pDirectedTaskId = randomUUID();
    await db.insert(issues).values({
      id: pDirectedTaskId, companyId, title: "P directed task", status: "todo",
      createdByUserId: personP, responsibleUserId: personP,
    });
    for (const [agentId, actorCompanyId, person] of [
      [ordinaryAgentH, companyId, personP],
      [ownerAgentK, companyId, personQ],
      [otherAgentR, companyId, personR],
      [inactiveAgentH, companyId, personInactive],
      [foreignAgent, foreignCompanyId, foreignPerson],
    ] as const) {
      const runId = randomUUID();
      runIds.set(agentId, runId);
      await db.insert(heartbeatRuns).values({
        id: runId, companyId: actorCompanyId, agentId, status: "running", responsibleUserId: person,
        runtimeMode: "native", invocationSource: "assignment",
        contextSnapshot: agentId === ordinaryAgentH ? { issueId: pDirectedTaskId } : {},
      });
    }
  }, 90_000);

  afterAll(async () => {
    await server?.close();
    if (oldSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = oldSecret;
    if (oldPrivacy === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = oldPrivacy;
    if (oldSplit === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = oldSplit;
  });

  function agentToken(agentId: string, actorCompanyId: string, person: string) {
    const runId = runIds.get(agentId) ?? randomUUID();
    const token = createLocalAgentJwt(agentId, actorCompanyId, "paperclip_runner", runId, person);
    if (!token) throw new Error("Missing test agent identity");
    return { token, runId };
  }

  async function agentCall(agentId: string, actorCompanyId: string, person: string, method: string, path: string, body?: object) {
    const { token, runId } = agentToken(agentId, actorCompanyId, person);
    const response = await fetch(`${server.apiUrl}/api${path}`, {
      method,
      headers: {
        Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": runId, "Content-Type": "application/json",
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    return response;
  }

  async function callH(method: string, path: string, body?: object) {
    return agentCall(ordinaryAgentH, companyId, personP, method, path, body);
  }

  async function callK(method: string, path: string, body?: object) {
    return agentCall(ownerAgentK, companyId, personQ, method, path, body);
  }

  async function callOtherR(method: string, path: string, body?: object) {
    return agentCall(otherAgentR, companyId, personR, method, path, body);
  }

  async function humanCall(userId: string, method: string, path: string, body?: object) {
    const cookie = await server.humanSession(userId);
    return fetch(`${server.apiUrl}/api${path}`, {
      method,
      headers: { Cookie: cookie, Origin: server.apiUrl, "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  }

  async function bodyOf(response: Response) {
    const text = await response.text();
    return text ? JSON.parse(text) as Record<string, unknown> : {};
  }

  async function wakesFor(issueId: string, agentId = mainAgentM) {
    const rows = await server.db.select({
      status: agentWakeupRequests.status, reason: agentWakeupRequests.reason, source: agentWakeupRequests.source,
      runId: agentWakeupRequests.runId, payload: agentWakeupRequests.payload,
    }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId)));
    return rows.filter((row) => (row.payload as { issueId?: string } | null)?.issueId === issueId)
      .map((row) => ({ status: row.status, reason: row.reason, source: row.source, runId: row.runId }));
  }

  async function expectSingleWakeFor(issueId: string, expectedWake: Record<string, unknown>, label: string) {
    await expect.poll(() => wakesFor(issueId), { timeout: 10_000, message: label }).toEqual([expectedWake]);
    const wakes = await server.db.select({ runId: agentWakeupRequests.runId, payload: agentWakeupRequests.payload })
      .from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, mainAgentM)));
    const wake = wakes.find((row) => (row.payload as { issueId?: string } | null)?.issueId === issueId);
    expect(wake, label).toBeDefined();
    const run = await server.db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId,
      contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, mainAgentM), eq(heartbeatRuns.id, wake!.runId!)));
    expect(run, label).toEqual([{ id: wake!.runId, agentId: mainAgentM, contextSnapshot: expect.objectContaining({ issueId }) }]);
  }

  async function expectNoWakeFor(issueId: string, label: string, agentIds: string[] = [mainAgentM]) {
    // Fork: wait for wake admission to settle, not a fixed elapsed time.
    await expect.poll(() => getTaskDrainStatus().pendingWakes, { timeout: 10_000 }).toBe(0);
    for (const agentId of agentIds) {
      expect(await wakesFor(issueId, agentId), label).toEqual([]);
      const runs = await server.db.select({ id: heartbeatRuns.id, issueId: heartbeatRuns.issueId,
        nativeIssueId: heartbeatRuns.nativeIssueId, contextSnapshot: heartbeatRuns.contextSnapshot })
        .from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)));
      expect(runs.filter((row) => row.issueId === issueId || row.nativeIssueId === issueId
        || (row.contextSnapshot as { issueId?: string } | null)?.issueId === issueId), label).toEqual([]);
    }
  }

  async function expectWaitingHandover(issueId: string, assigneeAgentId: string) {
    const rows = await server.db.select({ assignee: issues.assigneeAgentId, status: issues.status, kvLabels: issues.kvLabels })
      .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    expect(rows).toEqual([{
      assignee: assigneeAgentId, status: "backlog",
      kvLabels: expect.objectContaining({ [HANDOVER_WAIT_KEY]: "waiting" }),
    }]);
  }

  async function expectHandoverMarkerCleared(issueId: string) {
    const [row] = await server.db.select({ kvLabels: issues.kvLabels }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    expect((row?.kvLabels as Record<string, string> | undefined)?.[HANDOVER_WAIT_KEY], "hand-over marker cleared").toBeUndefined();
  }

  async function expectPrimaryAgentVisibleToQ(issueId: string) {
    const visible = await humanCall(personQ, "GET", `/issues/${issueId}`);
    expect(visible.status, JSON.stringify(await visible.clone().json())).toBe(200);
    expect(await bodyOf(visible)).toMatchObject({
      id: issueId, assigneeAgentId: mainAgentM, status: "backlog",
    });
  }

  async function routineForMWithPResponsible(label: string) {
    const created = await humanCall(personQ, "POST", `/companies/${companyId}/routines`, {
      title: `${label} ${randomUUID()}`, assigneeAgentId: ordinaryAgentH, status: "paused",
    });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(201);
    const routine = await bodyOf(created);
    const responsible = await humanCall(personQ, "PATCH", `/routines/${routine.id as string}`, {
      responsibleUserId: personP,
    });
    expect(responsible.status, JSON.stringify(await responsible.clone().json())).toBe(200);
    const assigned = await humanCall(personQ, "PATCH", `/routines/${routine.id as string}`, {
      assigneeAgentId: mainAgentM,
    });
    expect(assigned.status, JSON.stringify(await assigned.clone().json())).toBe(200);
    return { id: routine.id as string, firstRevisionId: routine.latestRevisionId as string };
  }

  async function createTask(fields: object) {
    const response = await callH("POST", `/companies/${companyId}/issues`, {
      title: `Work ${randomUUID()}`, status: "todo", ...fields,
    });
    expect(response.status, await response.clone().text()).toBe(201);
    return (await bodyOf(response)).id as string;
  }

  it("keeps a comment on a waiting hand-over without waking the assignee", async () => {
    const id = await createTask({ assigneeAgentId: mainAgentM });
    const comment = await humanCall(personP, "POST", `/issues/${id}/comments`, { body: "More context" });
    expect(comment.status, await comment.clone().text()).toBe(201);
    // A later ordinary assignment to the same recipient must make it through
    // the queue. Observe that receipt before checking for the earlier comment.
    const direct = await callK("POST", `/companies/${companyId}/issues`, {
      title: `Direct work ${randomUUID()}`, status: "todo", assigneeAgentId: mainAgentM,
    });
    expect(direct.status).toBe(201);
    await expectSingleWakeFor((await bodyOf(direct)).id as string, {
      status: "queued", reason: "issue_assigned", source: "assignment", runId: expect.any(String),
    }, "direct work is not held");
    await expectNoWakeFor(id, "comment must wait");
    await expectWaitingHandover(id, mainAgentM);
  });

  it("refuses board checkout of a waiting hand-over", async () => {
    const id = await createTask({ assigneeAgentId: mainAgentM });
    const checkout = await humanCall(personP, "POST", `/issues/${id}/checkout`, {
      agentId: mainAgentM, expectedStatuses: ["backlog"],
    });
    expect(checkout.status).toBe(403);
    await expectWaitingHandover(id, mainAgentM);
    await expectNoWakeFor(id, "checkout must wait");
  });

  it("keeps ordinary backlog checkout available without a waiting label", async () => {
    const id = await createTask({ assigneeAgentId: ordinaryAgentH, status: "backlog" });
    const checkout = await humanCall(personP, "POST", `/issues/${id}/checkout`, {
      agentId: ordinaryAgentH, expectedStatuses: ["backlog"],
    });
    expect(checkout.status, await checkout.clone().text()).toBe(200);
    expect(await bodyOf(checkout)).toMatchObject({ status: "in_progress" });
  });

  async function checkAssignment(title: string) {
    const rows = await server.db.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.title, title)));
    expect(rows).toHaveLength(1);
    await expectNoWakeFor(rows[0].id, title);
    await expectWaitingHandover(rows[0].id, mainAgentM);
  }

  it("parks a hand-over created from an accepted plan", async () => {
    const issueId = await createTask({});
    const documentId = randomUUID(), revisionId = randomUUID();
    await server.db.insert(documents).values({ id: documentId, companyId, title: "Plan", format: "markdown",
      latestBody: "Deliver", latestRevisionId: revisionId, latestRevisionNumber: 1 });
    await server.db.insert(documentRevisions).values({ id: revisionId, companyId, documentId,
      revisionNumber: 1, title: "Plan", format: "markdown", body: "Deliver" });
    await server.db.insert(issueDocuments).values({ companyId, issueId, documentId, key: "plan" });
    await server.db.insert(issueThreadInteractions).values({
      companyId, issueId, kind: "request_confirmation", status: "accepted", continuationPolicy: "wake_assignee",
      payload: { version: 1, prompt: "Approve?", target: { type: "issue_document", issueId, documentId,
        key: "plan", revisionId, revisionNumber: 1 } },
      result: { version: 1, outcome: "accepted" }, resolvedAt: new Date(), createdByUserId: personP, resolvedByUserId: personP,
    });
    const title = `Plan task ${randomUUID()}`;
    const response = await callH("POST", `/issues/${issueId}/accepted-plan-decompositions`, {
      acceptedPlanRevisionId: revisionId, children: [{ title, assigneeAgentId: mainAgentM, status: "todo" }],
    });
    expect(response.status, await response.clone().text()).toBe(200);
    await checkAssignment(title);
  });

  it("parks a hand-over created by a headless batch", async () => {
    const title = `Batch task ${randomUUID()}`;
    const response = await callH("POST", `/companies/${companyId}/issues/batch`, {
      channel: "general", tasks: [{ key: "deliver", title, assigneeAgentId: mainAgentM }],
    });
    expect(response.status, await response.clone().text()).toBe(201);
    await checkAssignment(title);
  });

  it("parks a hand-over created through a plugin tool for the calling run", async () => {
    // Fork: use the plugin HTTP entry point and a real SDK worker. Authentication
    // and the worker invocation supply the origin, never a test-provided actor.
    const pluginId = randomUUID();
    const workerManager = createPluginWorkerManager();
    const pluginDir = await mkdtemp(join(tmpdir(), "hand-work-plugin-"));
    const tool = { name: "assign", displayName: "Assign", description: "Assign work",
      parametersSchema: { type: "object", properties: { title: { type: "string" }, assigneeAgentId: { type: "string" } } } };
    const manifest: PaperclipPluginManifestV1 = { author: "Test",
      id: "test.handover", apiVersion: 1, version: "1.0.0", displayName: "Handover", description: "Assign work",
      categories: ["automation"], capabilities: ["issues.create", "agent.tools.register"],
      entrypoints: { worker: "./worker.mjs" }, tools: [tool],
    };
    await writeFile(join(pluginDir, "worker.mjs"), `
      import { definePlugin, runWorker } from "${import.meta.resolve("@paperclipai/plugin-sdk")}";
      runWorker(definePlugin({ async setup(ctx) {
        ctx.tools.register("assign", ${JSON.stringify(tool)}, async (input, run) => {
          const issue = await ctx.issues.create({ ...input, companyId: run.companyId, status: "todo" });
          return { content: issue.id };
        });
      } }), import.meta.url);
    `);
    const { db } = server;
    const services = buildHostServices(db, pluginId, manifest.id, createPluginEventBus(), undefined,
      { pluginWorkerManager: workerManager, manifest });
    const toolDispatcher = createPluginToolDispatcher({ workerManager, db });
    try {
      await workerManager.startWorker(pluginId, {
        execArgv: ["--import", import.meta.resolve("tsx")],
        entrypointPath: join(pluginDir, "worker.mjs"), manifest, apiVersion: 1, config: {},
        instanceInfo: { instanceId: "test", hostVersion: "1.0.0" },
        hostHandlers: createHostClientHandlers({ pluginId, capabilities: manifest.capabilities, services }),
      });
      toolDispatcher.registerPluginTools(manifest.id, manifest, pluginId);
      const app = express();
      app.use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }));
      app.use("/api", pluginRoutes(db, pluginLoader(db), undefined, { workerManager }, { toolDispatcher }));
      const { token, runId } = agentToken(ordinaryAgentH, companyId, personP);
      const title = `Plugin task ${randomUUID()}`;
      const response = await request(app).post("/api/plugins/tools/execute")
        .set("Authorization", `Bearer ${token}`).set("X-Paperclip-Run-Id", runId)
        .send({ tool: "test.handover:assign", parameters: { title, assigneeAgentId: mainAgentM },
          runContext: { companyId, agentId: ordinaryAgentH, runId } });
      expect(response.status, response.text).toBe(200);
      expect(response.body).not.toHaveProperty("error");
      await checkAssignment(title);
      // With the owner's choice at "start" the same tool call starts the work at once, for the person of the calling run.
      const choice = (primaryAgentHandover: "start" | "wait") => db.update(userCompanyPreferences).set({ primaryAgentHandover })
        .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, personQ)));
      await choice("start");
      try {
        const started = `Plugin task ${randomUUID()}`;
        const again = await request(app).post("/api/plugins/tools/execute")
          .set("Authorization", `Bearer ${token}`).set("X-Paperclip-Run-Id", runId)
          .send({ tool: "test.handover:assign", parameters: { title: started, assigneeAgentId: mainAgentM },
            runContext: { companyId, agentId: ordinaryAgentH, runId } });
        expect(again.status, again.text).toBe(200);
        const [task] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, started)));
        expect(task).toMatchObject({ status: "todo", assigneeAgentId: mainAgentM, responsibleUserId: personP,
          handedOverByAgentId: ordinaryAgentH, handedOverByUserId: personP });
        await expect.poll(async () => (await wakesFor(task!.id)).length, { timeout: 10_000 }).toBe(1);
        const [wake] = await wakesFor(task!.id);
        expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake!.runId!)))[0]?.responsibleUserId).toBe(personP);
      } finally {
        await choice("wait");
      }
    } finally {
      await workerManager.stopWorker(pluginId);
      services.dispose();
      await rm(pluginDir, { recursive: true, force: true });
    }
  });

  it("does not start a configured reviewer while the review hand-over waits", async () => {
    const id = await createTask({ assigneeAgentId: ordinaryAgentH, status: "backlog",
      executionPolicy: { stages: [{ id: randomUUID(), type: "review",
        participants: [{ type: "agent", agentId: mainAgentM }] }] } });
    const review = await callH("PATCH", `/issues/${id}`, { status: "in_review" });
    expect(review.status, await review.clone().text()).toBe(200);
    await expectWaitingHandover(id, mainAgentM);
    await expectNoWakeFor(id, "review must wait");
  });

  it("stores a one-time hand-off to another member's main agent as waiting for acceptance without waking it", async () => {
    const created = await callH("POST", `/companies/${companyId}/issues`, {
      title: `One-time hand-off ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo",
    });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(201);
    const issue = await bodyOf(created);
    expect(issue).toMatchObject({ assigneeAgentId: mainAgentM, status: "backlog" });
    expect(await server.db.select({ assignee: issues.assigneeAgentId, status: issues.status }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.id, issue.id as string)))).toEqual([{ assignee: mainAgentM, status: "backlog" }]);
    await expectPrimaryAgentVisibleToQ(issue.id as string);
    await expectNoWakeFor(issue.id as string, "hand-off create must wait for Q to accept");
  });

  it("stores reassigning an existing task to another member's main agent as waiting for acceptance without waking it", async () => {
    const created = await callH("POST", `/companies/${companyId}/issues`, {
      title: `Existing task ${randomUUID()}`, status: "todo",
    });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(201);
    const existing = await bodyOf(created);
    expect(existing.assigneeAgentId).toBeNull();
    const reassigned = await callH("PATCH", `/issues/${existing.id as string}`, { assigneeAgentId: mainAgentM });
    expect(reassigned.status, JSON.stringify(await reassigned.clone().json())).toBe(200);
    expect(await bodyOf(reassigned)).toMatchObject({ id: existing.id, assigneeAgentId: mainAgentM, status: "backlog" });
    expect(await server.db.select({ assignee: issues.assigneeAgentId, status: issues.status }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.id, existing.id as string)))).toEqual([{ assignee: mainAgentM, status: "backlog" }]);
    await expectPrimaryAgentVisibleToQ(existing.id as string);
    await expectNoWakeFor(existing.id as string, "hand-off reassignment must wait for Q to accept");
  });

  it("wakes the main agent exactly once when its owner accepts the handed-over task by moving it out of backlog", async () => {
    const created = await callH("POST", `/companies/${companyId}/issues`, {
      title: `Accept by Q ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo",
    });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(201);
    const issue = await bodyOf(created);
    expect(issue).toMatchObject({ assigneeAgentId: mainAgentM, status: "backlog" });
    await expectNoWakeFor(issue.id as string, "hand-off waits before Q accepts");

    const accepted = await humanCall(personQ, "PATCH", `/issues/${issue.id as string}`, { status: "todo" });
    expect(accepted.status, JSON.stringify(await accepted.clone().json())).toBe(200);
    expect(await bodyOf(accepted)).toMatchObject({ id: issue.id, assigneeAgentId: mainAgentM, status: "todo" });
    await expectSingleWakeFor(issue.id as string, {
      status: "queued", reason: "issue_status_changed", source: "automation", runId: expect.any(String),
    }, "Q acceptance wakes M exactly once");
  });

  it("wakes the main agent exactly once when it accepts for its owner by moving the handed-over task out of backlog", async () => {
    const created = await callH("POST", `/companies/${companyId}/issues`, {
      title: `Accept by M ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo",
    });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(201);
    const issue = await bodyOf(created);
    expect(issue).toMatchObject({ assigneeAgentId: mainAgentM, status: "backlog" });
    await expectNoWakeFor(issue.id as string, "hand-off waits before M accepts");

    const runId = randomUUID();
    runIds.set(mainAgentM, runId);
    await server.db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId: mainAgentM, status: "running", responsibleUserId: personQ,
      runtimeMode: "native", invocationSource: "manual", contextSnapshot: {},
    });
    const accepted = await agentCall(mainAgentM, companyId, personQ, "PATCH", `/issues/${issue.id as string}`, {
      status: "todo",
    });
    expect(accepted.status, JSON.stringify(await accepted.clone().json())).toBe(200);
    expect(await bodyOf(accepted)).toMatchObject({ id: issue.id, assigneeAgentId: mainAgentM, status: "todo" });
    await expectSingleWakeFor(issue.id as string, {
      status: "queued", reason: "issue_status_changed", source: "automation", runId: expect.any(String),
    }, "M acceptance wakes M exactly once");
  });

  it("refuses a hand-over from an agent acting for an inactive member", async () => {
    const title = `Inactive hand-off ${randomUUID()}`;
    const created = await agentCall(inactiveAgentH, companyId, personInactive, "POST",
      `/companies/${companyId}/issues`, { title, assigneeAgentId: mainAgentM, status: "todo" });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(403);
    expect(await server.db.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.title, title)))).toHaveLength(0);
  });

  it("keeps every existing routine target owner-only for an agent acting for its responsible member", async () => {
    const routine = await routineForMWithPResponsible("Existing M routine");
    const trigger = await humanCall(personQ, "POST", `/routines/${routine.id}/triggers`, {
      kind: "api", label: "seed trigger",
    });
    expect(trigger.status, JSON.stringify(await trigger.clone().json())).toBe(201);
    const triggerId = ((await bodyOf(trigger)).trigger as { id: string }).id;

    const title = await callH("PATCH", `/routines/${routine.id}`, { title: `Changed by H ${randomUUID()}` });
    expect.soft(title.status, JSON.stringify(await title.clone().json())).toBe(403);
    const activate = await callH("PATCH", `/routines/${routine.id}`, { status: "active" });
    expect.soft(activate.status, JSON.stringify(await activate.clone().json())).toBe(403);
    const reschedule = await callH("PATCH", `/routines/${routine.id}`, {
      schedule: { cronExpression: "0 9 * * 1", timezone: "UTC" },
    });
    expect.soft(reschedule.status, JSON.stringify(await reschedule.clone().json())).toBe(403);
    const addTrigger = await callH("POST", `/routines/${routine.id}/triggers`, { kind: "api", label: "H trigger" });
    expect.soft(addTrigger.status, JSON.stringify(await addTrigger.clone().json())).toBe(403);
    const editTrigger = await callH("PATCH", `/routine-triggers/${triggerId}`, { label: "Changed by H" });
    expect.soft(editTrigger.status, JSON.stringify(await editTrigger.clone().json())).toBe(403);
    const deleteTrigger = await callH("DELETE", `/routine-triggers/${triggerId}`);
    expect.soft(deleteTrigger.status, await deleteTrigger.clone().text()).toBe(403);
    const run = await callH("POST", `/routines/${routine.id}/run`, {});
    expect.soft(run.status, JSON.stringify(await run.clone().json())).toBe(403);
    const steal = await callH("PATCH", `/routines/${routine.id}`, { assigneeAgentId: ordinaryAgentH });
    expect.soft(steal.status, JSON.stringify(await steal.clone().json())).toBe(403);

    expect(await server.db.select({ assignee: routines.assigneeAgentId, status: routines.status }).from(routines).where(and(
      eq(routines.companyId, companyId), eq(routines.id, routine.id)))).toEqual([{ assignee: mainAgentM, status: "paused" }]);
  });

  it("refuses restoring a revision of a routine currently assigned to another member's main agent", async () => {
    const routine = await routineForMWithPResponsible("Restore M routine");
    const restored = await callH("POST", `/routines/${routine.id}/revisions/${routine.firstRevisionId}/restore`, {});
    expect(restored.status, JSON.stringify(await restored.clone().json())).toBe(403);
    expect(await server.db.select({ assignee: routines.assigneeAgentId }).from(routines).where(and(
      eq(routines.companyId, companyId), eq(routines.id, routine.id)))).toEqual([{ assignee: mainAgentM }]);
  });

  it("keeps immediate assignment wake when Q or Q's own agent hands work to M", async () => {
    const byQ = await humanCall(personQ, "POST", `/companies/${companyId}/issues`, {
      title: `Q hands work ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo",
    });
    expect(byQ.status, JSON.stringify(await byQ.clone().json())).toBe(201);
    const qIssue = await bodyOf(byQ);
    expect(qIssue).toMatchObject({ assigneeAgentId: mainAgentM, status: "todo" });
    await expectSingleWakeFor(qIssue.id as string, {
      status: "queued", reason: "issue_assigned", source: "assignment", runId: expect.any(String),
    }, "Q assigns directly to M");

    const byK = await callK("POST", `/companies/${companyId}/issues`, {
      title: `K hands work ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo",
    });
    expect(byK.status, JSON.stringify(await byK.clone().json())).toBe(201);
    const kIssue = await bodyOf(byK);
    expect(kIssue).toMatchObject({ assigneeAgentId: mainAgentM, status: "todo" });
    await expectSingleWakeFor(kIssue.id as string, {
      status: "queued", reason: "issue_assigned", source: "assignment", runId: expect.any(String),
    }, "Q's own agent assigns to M");
  });

  it("refuses an agent moving its own waiting hand-over out of backlog to todo, in_progress or blocked", async () => {
    const created = await callH("POST", `/companies/${companyId}/issues`, {
      title: `H leaves waiting ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo",
    });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(201);
    const issue = await bodyOf(created);
    expect(issue).toMatchObject({ assigneeAgentId: mainAgentM, status: "backlog" });

    for (const update of [
      { status: "todo" },
      { status: "in_progress" },
      { status: "blocked", unblockDescriptor: { owner: { agentId: ordinaryAgentH }, action: "waiting" } },
    ]) {
      const moved = await callH("PATCH", `/issues/${issue.id as string}`, update);
      expect(moved.status, JSON.stringify(await moved.clone().json())).toBe(403);
    }
    await expectWaitingHandover(issue.id as string, mainAgentM);
    await expectNoWakeFor(issue.id as string, "H moving its own waiting hand-over out of backlog wakes nobody");
  });

  it("refuses another person or an agent acting for another member moving a waiting hand-over out of backlog", async () => {
    const created = await callH("POST", `/companies/${companyId}/issues`, {
      title: `Others leave waiting ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo",
    });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(201);
    const issue = await bodyOf(created);
    expect(issue).toMatchObject({ assigneeAgentId: mainAgentM, status: "backlog" });

    const byPersonP = await humanCall(personP, "PATCH", `/issues/${issue.id as string}`, { status: "todo" });
    expect(byPersonP.status, JSON.stringify(await byPersonP.clone().json())).toBe(403);
    const byOtherAgentR = await callOtherR("PATCH", `/issues/${issue.id as string}`, { status: "in_progress" });
    expect(byOtherAgentR.status, JSON.stringify(await byOtherAgentR.clone().json())).toBe(403);
    await expectWaitingHandover(issue.id as string, mainAgentM);
    await expectNoWakeFor(issue.id as string, "another person or member's agent must not take a waiting hand-over out of backlog");
  });

  it("does not wake anyone when H re-assigns the waiting task to the same main agent or a second main agent", async () => {
    const created = await callH("POST", `/companies/${companyId}/issues`, {
      title: `H reassigns waiting ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo",
    });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(201);
    const issue = await bodyOf(created);

    const same = await callH("PATCH", `/issues/${issue.id as string}`, { assigneeAgentId: mainAgentM });
    expect(same.status, JSON.stringify(await same.clone().json())).toBe(200);
    expect(await bodyOf(same)).toMatchObject({ id: issue.id, assigneeAgentId: mainAgentM, status: "backlog" });
    await expectNoWakeFor(issue.id as string, "reassigning the waiting task to the same main agent wakes nobody", [mainAgentM, secondMainAgentM2]);

    const second = await callH("PATCH", `/issues/${issue.id as string}`, { assigneeAgentId: secondMainAgentM2 });
    expect(second.status, JSON.stringify(await second.clone().json())).toBe(200);
    expect(await bodyOf(second)).toMatchObject({ id: issue.id, assigneeAgentId: secondMainAgentM2, status: "backlog" });
    await expectNoWakeFor(issue.id as string, "reassigning the waiting task to a second main agent wakes nobody", [mainAgentM, secondMainAgentM2]);

    const moved = await callH("PATCH", `/issues/${issue.id as string}`, { status: "todo" });
    expect(moved.status, JSON.stringify(await moved.clone().json())).toBe(403);
    await expectWaitingHandover(issue.id as string, secondMainAgentM2);
    await expectNoWakeFor(issue.id as string, "the second main agent wake stays held after reassignment", [mainAgentM, secondMainAgentM2]);
  });

  it("lets H withdraw its hand-over by assigning the waiting task back to itself or to no one, without waking the main agent", async () => {
    const bySelf = await callH("POST", `/companies/${companyId}/issues`, {
      title: `H withdraws to self ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo",
    });
    expect(bySelf.status, JSON.stringify(await bySelf.clone().json())).toBe(201);
    const selfIssue = await bodyOf(bySelf);
    const returned = await callH("PATCH", `/issues/${selfIssue.id as string}`, { assigneeAgentId: ordinaryAgentH });
    expect(returned.status, JSON.stringify(await returned.clone().json())).toBe(200);
    expect(await bodyOf(returned)).toMatchObject({ id: selfIssue.id, assigneeAgentId: ordinaryAgentH, status: "backlog" });
    await expectHandoverMarkerCleared(selfIssue.id as string);
    await expectNoWakeFor(selfIssue.id as string, "H withdrawing its hand-over to itself wakes M");

    const byNobody = await callH("POST", `/companies/${companyId}/issues`, {
      title: `H withdraws to nobody ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo",
    });
    expect(byNobody.status, JSON.stringify(await byNobody.clone().json())).toBe(201);
    const nobodyIssue = await bodyOf(byNobody);
    const unassigned = await callH("PATCH", `/issues/${nobodyIssue.id as string}`, { assigneeAgentId: null });
    expect(unassigned.status, JSON.stringify(await unassigned.clone().json())).toBe(200);
    expect(await bodyOf(unassigned)).toMatchObject({ id: nobodyIssue.id, assigneeAgentId: null, status: "backlog" });
    await expectHandoverMarkerCleared(nobodyIssue.id as string);
    await expectNoWakeFor(nobodyIssue.id as string, "H withdrawing its hand-over to nobody wakes M");
  });

  it("keeps changing, pausing, commenting on and recurring work on a main agent owner-only for an ordinary agent", async () => {
    const [before] = await server.db.select({ title: agents.title, status: agents.status }).from(agents).where(eq(agents.id, mainAgentM));

    const patch = await callH("PATCH", `/agents/${mainAgentM}`, { title: "Changed by an ordinary agent" });
    expect(patch.status, JSON.stringify(await patch.clone().json())).toBe(403);
    expect((await server.db.select({ title: agents.title }).from(agents).where(eq(agents.id, mainAgentM)))[0]?.title).toBe(before?.title ?? null);

    const pause = await callH("POST", `/agents/${mainAgentM}/pause`, {});
    expect(pause.status, JSON.stringify(await pause.clone().json())).toBe(403);
    expect((await server.db.select({ status: agents.status }).from(agents).where(eq(agents.id, mainAgentM)))[0]?.status).toBe(before?.status);

    const chatId = randomUUID();
    await server.db.insert(issues).values({
      id: chatId, companyId, title: "Q's conversation with M", status: "in_review", priority: "medium",
      responsibleUserId: personQ, assigneeAgentId: mainAgentM, conversationAgentId: mainAgentM,
      conversationUserId: personQ, conversationState: "active", createdByUserId: personQ,
    });
    const comment = await callH("POST", `/issues/${chatId}/comments`, { body: "Comment by H" });
    expect(comment.status, JSON.stringify(await comment.clone().json())).toBe(403);

    const directTitle = `Direct recurring ${randomUUID()}`;
    const direct = await callH("POST", `/companies/${companyId}/routines`, {
      title: directTitle, assigneeAgentId: mainAgentM, status: "paused",
    });
    expect(direct.status, JSON.stringify(await direct.clone().json())).toBe(403);
    expect(await server.db.select({ id: routines.id }).from(routines).where(and(
      eq(routines.companyId, companyId), eq(routines.title, directTitle)))).toHaveLength(0);

    const own = await callH("POST", `/companies/${companyId}/routines`, {
      title: `Own routine ${randomUUID()}`, assigneeAgentId: ordinaryAgentH, status: "paused",
    });
    expect(own.status, JSON.stringify(await own.clone().json())).toBe(201);
    const routine = await bodyOf(own);
    const handoff = await callH("PATCH", `/routines/${routine.id as string}`, { assigneeAgentId: mainAgentM });
    expect(handoff.status, JSON.stringify(await handoff.clone().json())).toBe(403);
    expect((await server.db.select({ assignee: routines.assigneeAgentId }).from(routines).where(and(
      eq(routines.companyId, companyId), eq(routines.id, routine.id as string))))).toEqual([{ assignee: ordinaryAgentH }]);
  });

  it("keeps changing a main agent owner-only for another person while the owner's own agents may change it", async () => {
    const originalTitle = (await server.db.select({ title: agents.title }).from(agents).where(eq(agents.id, mainAgentM)))[0]?.title;

    const byOtherPerson = await humanCall(personP, "PATCH", `/agents/${mainAgentM}`, { title: "Changed by P" });
    expect(byOtherPerson.status, JSON.stringify(await byOtherPerson.clone().json())).toBe(403);
    expect((await server.db.select({ title: agents.title }).from(agents).where(eq(agents.id, mainAgentM)))[0]?.title).toBe(originalTitle ?? null);

    const byOwnerAgent = await callK("PATCH", `/agents/${mainAgentM}`, { title: "Changed by Q's own agent" });
    expect(byOwnerAgent.status, JSON.stringify(await byOwnerAgent.clone().json())).toBe(200);
    expect((await server.db.select({ title: agents.title }).from(agents).where(eq(agents.id, mainAgentM)))[0]?.title).toBe("Changed by Q's own agent");

    // Restore the fixture's starting title so later checks do not depend on test order.
    if (originalTitle !== undefined) {
      const restored = await callK("PATCH", `/agents/${mainAgentM}`, { title: originalTitle });
      expect(restored.status, JSON.stringify(await restored.clone().json())).toBe(200);
    }
  });

  it("refuses an agent of another company assigning a task to a main agent", async () => {
    const before = await server.db.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.assigneeAgentId, mainAgentM)));
    const created = await agentCall(foreignAgent, foreignCompanyId, foreignPerson, "POST",
      `/companies/${companyId}/issues`, { title: `Foreign hand-off ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo" });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(403);
    expect(await server.db.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.assigneeAgentId, mainAgentM)))).toHaveLength(before.length);
  });
});
