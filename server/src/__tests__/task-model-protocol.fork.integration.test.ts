import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import request from "supertest";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, environments, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createReassignmentStop } from "../services/heartbeat/runtime-execution.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { addWorker, installCatalog, mixedGateway, modelPolicy, models, pick } from "./helpers/task-model-protocol.fork.js";

describeEmbeddedPostgres("task model on the assignee's Pi connection", () => {
  const ctx = useEmbeddedPostgres("task-model-");
  let root: string, gateway: Awaited<ReturnType<typeof mixedGateway>>;
  beforeAll(async () => {
    root = await mkdtemp(join(tmpdir(), "task-model-"));
    await installCatalog(root);
    gateway = await mixedGateway();
  });
  afterEach(() => vi.unstubAllEnvs());
  afterAll(async () => {
    gateway.close();
    await rm(root, { recursive: true, force: true });
  });

  async function fixture(provider: keyof typeof models, policy = false) {
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", root);
    if (policy) {
      const { file, sha256 } = await modelPolicy(root);
      vi.stubEnv("PAPERCLIP_MODEL_POLICY_FILE", file);
      vi.stubEnv("PAPERCLIP_MODEL_POLICY_SHA256", sha256);
    }
    const { db } = ctx;
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "Task models");
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    const other = provider === "openai" ? "anthropic" : "openai";
    const holder = await addWorker(db, companyId, userId, gateway.url, provider, "North");
    const alternative = await addWorker(db, companyId, userId, gateway.url, other, "South");
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), targetId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Lead", role: "ceo", status: "running", adapterType: "paperclip_runner" });
    const right = pick(models[provider][0]!), wrong = pick(models[other][0]!);
    await db.insert(issues).values([
      { id: issueId, companyId, title: "Lead task", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId },
      { id: targetId, companyId, title: "Existing task", status: "backlog", assigneeAgentId: holder.id, responsibleUserId: userId,
        assigneeAdapterOverrides: right },
    ]);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, responsibleUserId: userId, contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const heartbeat = heartbeatService(db);
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId, enqueueWakeup: heartbeat.wakeup,
      stopTaskForReassignment: createReassignmentStop(db, { getRun: heartbeat.getRun, cancelRunInternal: heartbeat.cancelRun }) });
    const api = request(routeApp(db, actor, issueRoutes));
    const asAgent = request(routeApp(db, { type: "agent", source: "agent_jwt", companyId, agentId, runId,
      onBehalfOfUserId: userId, onBehalfOfMemberships: actor.memberships } as never, issueRoutes));
    const patch = (fields: object) => api.patch(`/api/issues/${targetId}`).send(fields);
    const snapshot = async () => ({
      tasks: await db.select().from(issues).where(eq(issues.companyId, companyId)).orderBy(issues.id),
      comments: await db.select().from(issueComments).where(eq(issueComments.companyId, companyId)),
      runs: await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(heartbeatRuns.id),
      starts: await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)),
    });
    return { db, companyId, userId, issueId, targetId, holder, alternative, right, wrong, authority, api, asAgent, patch, snapshot };
  }

  for (const provider of ["openai", "anthropic"] as const) {
    for (const policy of [false, true]) {
      it(`${provider}, policy ${policy}: refuses an edit before interrupting the current turn or posting the message`, async () => {
        const f = await fixture(provider, policy);
        const [active] = await f.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.holder.id, status: "running",
          nativeIssueId: f.targetId, contextSnapshot: { issueId: f.targetId } }).returning();
        await f.db.update(issues).set({ executionRunId: active!.id, status: "in_progress" }).where(eq(issues.id, f.targetId));
        const before = await f.snapshot();
        const hits = gateway.hits.length;
        const result = await f.patch({ assigneeAdapterOverrides: f.wrong, comment: "Continue", status: "backlog", interrupt: true });
        expect(gateway.hits.slice(hits)).toContain("/v1/models");
        expect(result.status, JSON.stringify(result.body.error)).toBe(422);
        expect(result.body.error).toMatch(/North.*can't run.*South/);
        expect(result.body.details).toMatchObject({ code: "task_model_connection_mismatch", assigneeAgentId: f.holder.id,
          model: f.wrong.adapterConfig.model, compatibleAgentIds: [f.alternative.id] });
        expect(await f.snapshot()).toEqual(before);
      });

      it(`${provider}, policy ${policy}: refuses new tasks and children and an inherited model`, async () => {
        const f = await fixture(provider, policy);
        const before = await f.snapshot();
        for (const api of [f.api, f.asAgent]) {
          for (const path of [`/api/companies/${f.companyId}/issues`, `/api/issues/${f.issueId}/children`]) {
            const response = await api.post(path).send({ title: "New task", status: "backlog",
              assigneeAgentId: f.holder.id, assigneeAdapterOverrides: f.wrong });
            expect(response.status, response.body.error).toBe(422);
            expect(response.body.details?.compatibleAgentIds).toEqual([f.alternative.id]);
          }
        }
        const response = await f.patch({ assigneeAgentId: f.alternative.id });
        expect.soft(response.status, response.body.error).toBe(422);
        expect.soft(response.body.details?.compatibleAgentIds).toEqual([f.holder.id]);
        expect(await f.snapshot()).toEqual(before);
      });

      it(`${provider}, policy ${policy}: checks both tools, including a handoff with no new model`, async () => {
        const f = await fixture(provider, policy);
        const before = await f.snapshot();
        const refusal = (id: string) => ({ status: 422, details: { code: "task_model_connection_mismatch", compatibleAgentIds: [id] } });
        await expect.soft(f.authority.execute({ tool: "create_task", callId: randomUUID(), arguments: {
          title: "Draft", status: "backlog", assigneeActorId: f.holder.id, model: f.wrong.adapterConfig.model,
          reasoningLevel: "high", idempotencyKey: "create" } })).rejects.toMatchObject(refusal(f.alternative.id));
        for (const named of [true, false]) {
          await expect.soft(f.authority.execute({ tool: "reassign_task", callId: randomUUID(), arguments: { taskId: f.targetId,
            assigneeActorId: f.alternative.id, expectedAssigneeActorId: f.holder.id, expectedStatusVersion: 0,
            ...(named ? { model: f.right.adapterConfig.model, reasoningLevel: "high" } : {}),
            reason: "Hand off", idempotencyKey: `move-${named}` } })).rejects.toMatchObject(refusal(f.holder.id));
        }
        expect(await f.snapshot()).toEqual(before);
      });
    }

    it(`${provider}: an old mismatch can be edited, commented on and repaired, even to a model absent from the connection settings`, async () => {
      const f = await fixture(provider);
      await f.db.update(issues).set({ assigneeAdapterOverrides: f.wrong }).where(eq(issues.id, f.targetId));
      await f.patch({ title: "Renamed" }).expect(200);
      await f.patch({ assigneeAdapterOverrides: f.wrong, comment: "Keep working" }).expect(200);
      await f.patch({ assigneeAdapterOverrides: f.right }).expect(200);
      const next = pick(models[provider][1]!);
      await f.patch({ assigneeAdapterOverrides: next }).expect(200);
      expect((await f.snapshot()).tasks.find(t => t.id === f.targetId)?.assigneeAdapterOverrides).toEqual(next);
    });
  }

  it("keeps unknown models, unreadable catalogs, unbound agents and pools working", async () => {
    const f = await fixture("openai");
    await f.patch({ assigneeAdapterOverrides: pick("other") }).expect(200);
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", join(root, "missing"));
    await f.patch({ assigneeAdapterOverrides: f.wrong }).expect(200);
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", root);
    for (const runtimeConfig of [{}, { aiConnection: { mode: "router", connectionId: randomUUID() } }]) {
      await f.db.update(agents).set({ runtimeConfig }).where(eq(agents.id, f.holder.id));
      await f.patch({ assigneeAdapterOverrides: f.right }).expect(200);
      await f.patch({ assigneeAdapterOverrides: f.wrong }).expect(200);
    }
  });

  it("allows a gateway whose list cannot be read and follows an environment-specific catalog", async () => {
    const f = await fixture("openai");
    const offline = await addWorker(f.db, f.companyId, f.userId, gateway.url + "/offline", "openai", "Offline");
    await f.patch({ assigneeAgentId: offline.id, assigneeAdapterOverrides: f.wrong }).expect(200);
    const env = randomUUID();
    await f.db.insert(environments).values({ id: env, name: "Test box", driver: "sandbox", status: "active" });
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify({ [env]: root }));
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", join(root, "missing"));
    await f.db.update(agents).set({ defaultEnvironmentId: env }).where(eq(agents.id, f.holder.id));
    await f.patch({ assigneeAgentId: f.holder.id }).expect(422);
  });

  it("checks a model-only edit from an agent and omits inactive agents and other companies", async () => {
    const f = await fixture("openai");
    await fixture("anthropic");
    await f.db.update(agents).set({ status: "terminated" }).where(eq(agents.id, f.alternative.id));
    const response = await f.asAgent.patch(`/api/issues/${f.targetId}`).send({ assigneeAdapterOverrides: f.wrong });
    expect(response.status, response.body.error).toBe(422);
    expect(response.body.error).toMatch(/no .*agent/i);
    expect(response.body.details.compatibleAgentIds).toEqual([]);
  });

  it("does not suggest an agent who refuses assignments from agents", async () => {
    const f = await fixture("openai");
    await f.db.update(agents).set({ permissions: { interactions: { canReceiveAssignmentsFromAgents: false } } })
      .where(eq(agents.id, f.alternative.id));
    await expect(f.authority.execute({ tool: "create_task", callId: randomUUID(), arguments: { title: "Draft", status: "backlog",
      assigneeActorId: f.holder.id, model: f.wrong.adapterConfig.model, reasoningLevel: "high", idempotencyKey: "create" } }))
      .rejects.toMatchObject({ status: 422, message: expect.stringMatching(/no .*agent/i), details: { compatibleAgentIds: [] } });
  });
});
