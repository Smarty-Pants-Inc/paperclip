import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import request from "supertest";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, environments, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { agentRoutes } from "../routes/agents.js";
import { headlessQueuesEventsRoutes } from "../routes/headless-queues-events.js";
import { issueRoutes } from "../routes/issues.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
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
    return { db, actor, companyId, userId, issueId, targetId, holder, alternative, right, wrong, authority, api, asAgent, patch, snapshot };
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

    for (const choice of ["compatible", "inherited", "incompatible"] as const) {
      it(`${provider}: checks the ${choice} model against the incoming review stage assignee`, async () => {
        const f = await fixture(provider);
        const review = { mode: "normal", commentRequired: false, stages: [{ id: randomUUID(), type: "review", approvalsNeeded: 1,
          participants: [{ id: randomUUID(), type: "agent", agentId: f.alternative.id, userId: null }] }] };
        await f.db.update(issues).set({ status: "in_progress", executionPolicy: review }).where(eq(issues.id, f.targetId));
        const before = await f.snapshot();
        const result = await f.patch({ status: "in_review", comment: "Please review",
          ...(choice === "inherited" ? {} : { assigneeAdapterOverrides: choice === "compatible" ? f.wrong : f.right }) });
        if (choice === "compatible") {
          expect(result.status, result.body.error).toBe(200);
          expect(result.body).toMatchObject({ assigneeAgentId: f.alternative.id, assigneeAdapterOverrides: f.wrong });
        } else {
          expect(result.status, result.body.error).toBe(422);
          expect(result.body.details).toMatchObject({ code: "task_model_connection_mismatch", assigneeAgentId: f.alternative.id });
          expect(await f.snapshot()).toEqual(before);
        }
      });
    }

    it(`${provider}: resending the same bare model does not block a comment`, async () => {
      const f = await fixture(provider);
      const bare = { adapterConfig: { ...f.wrong.adapterConfig, model: f.wrong.adapterConfig.model.slice("paperclip/".length) } };
      for (const [old, next] of [[f.wrong, bare], [bare, f.wrong]]) {
        await f.db.update(issues).set({ assigneeAdapterOverrides: old }).where(eq(issues.id, f.targetId));
        const res = await f.patch({ assigneeAdapterOverrides: next, comment: "A note, not a change of model" });
        expect(res.status, res.body.error).toBe(200);
      }
      expect((await f.snapshot()).comments).toHaveLength(2);
    });

    it(`${provider}: plug-in writes reject a mismatch with only the code`, async () => {
      const f = await fixture(provider);
      const host = buildHostServices(f.db, randomUUID(), "test-extension", createPluginEventBus());
      try {
        const before = await f.snapshot();
        const create = { companyId: f.companyId, title: "Example", assigneeAgentId: f.holder.id, status: "backlog" };
        const update = (patch: Record<string, unknown>) => host.issues.update({ companyId: f.companyId, issueId: f.targetId, patch });
        const code = "task_model_connection_mismatch";
        const refusal = { status: 422, message: code, details: { code } };
        await expect.soft(host.issues.create({ ...create, assigneeAdapterOverrides: f.wrong })).rejects.toMatchObject(refusal);
        await expect.soft(update({ assigneeAdapterOverrides: f.wrong })).rejects.toMatchObject(refusal);
        await expect.soft(update({ assigneeAgentId: f.alternative.id })).rejects.toMatchObject(refusal);
        expect(await f.snapshot()).toEqual(before);
        const created = await host.issues.create({ ...create, assigneeAdapterOverrides: f.right });
        expect(created.assigneeAgentId).toBe(f.holder.id);
        await expect(update({ assigneeAgentId: f.alternative.id, assigneeAdapterOverrides: f.wrong }))
          .resolves.toMatchObject({ assigneeAgentId: f.alternative.id });
      } finally { host.dispose(); }
    });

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

  for (const action of ["assign", "handoff", "checkout"]) {
    it(`${action} checks the inherited model before changing ownership`, async () => {
      const f = await fixture("openai");
      const url = `/api/issues/${f.targetId}`;
      const api = request(routeApp(f.db, f.actor, db => headlessQueuesEventsRoutes(db)));
      const transfer = (id: string) => action === "checkout"
        ? f.api.post(url + "/checkout").send({ agentId: id, expectedStatuses: ["backlog"] })
        : api.post(url + "/" + action).send({ assignee: id, comment: "Take over",
          ...(action === "assign" ? { keepStatus: true } : { status: "backlog" }) });
      if (action === "checkout") await f.patch({ assigneeAgentId: null }).expect(200);
      const west = await addWorker(f.db, f.companyId, f.userId, gateway.url, "openai", "West");
      const before = await f.snapshot();
      const result = await transfer(f.alternative.id);
      expect(result.status, result.body.error).toBe(422);
      expect(result.body.details.compatibleAgentIds).toContain(west.id);
      expect(await f.snapshot()).toEqual(before);
      await transfer(west.id).expect(200);
      expect((await f.snapshot()).tasks.find(row => row.id === f.targetId)).toMatchObject({
        assigneeAgentId: west.id, assigneeAdapterOverrides: f.right,
      });
    });
  }

  it("refuses a pinned model missing from the live gateway on both create and edit", async () => {
    const f = await fixture("openai");
    const small = await mixedGateway(["gpt-5.4"]);
    try {
      const worker = await addWorker(f.db, f.companyId, f.userId, small.url, "openai", "Small");
      await f.patch({ assigneeAgentId: worker.id }).expect(200);
      const before = await f.snapshot();
      const change = { assigneeAdapterOverrides: pick("gpt-5.2") };
      const edit = await f.patch(change);
      const create = await f.api.post(`/api/companies/${f.companyId}/issues`).send({ title: "Same choice",
        status: "backlog", assigneeAgentId: worker.id, ...change });
      for (const result of [edit, create]) {
        expect(result.status, result.body.error).toBe(422);
        expect(result.body.details.compatibleAgentIds).toEqual([f.holder.id]);
      }
      expect(await f.snapshot()).toEqual(before);
    } finally { small.close(); }
  });

  it("does not combine an in-flight model edit with a later handoff", async () => {
    const f = await fixture("openai");
    const started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const gated = await mixedGateway(["gpt-5.4"], async () => { started.resolve(); await release.promise; });
    try {
      const worker = await addWorker(f.db, f.companyId, f.userId, gated.url, "openai", "First");
      await f.patch({ assigneeAgentId: worker.id, assigneeAdapterOverrides: null }).expect(200);
      const edit = f.patch({ assigneeAdapterOverrides: f.right, comment: "Use the new model" }).then(res => res);
      await Promise.race([started.promise, edit.then(res => { throw new Error(`Unexpected response: ${res.status}`); })]);
      await f.patch({ assigneeAgentId: f.alternative.id }).expect(200);
      const before = await f.snapshot();
      release.resolve();
      expect((await edit).status).toBe(409);
      expect(await f.snapshot()).toEqual(before);
    } finally { release.resolve(); gated.close(); }
  });

  it("refuses a model the gateway lists but the installed driver does not", async () => {
    const f = await fixture("openai");
    const before = await f.snapshot();
    const result = await f.patch({ assigneeAdapterOverrides: pick("other") });
    expect(result.status).toBe(422);
    expect(result.body.details).toMatchObject({ code: "task_model_connection_mismatch", compatibleAgentIds: [] });
    expect(await f.snapshot()).toEqual(before);
  });

  it("refuses a retired gateway prefix, including inside the managed namespace", async () => {
    const f = await fixture("anthropic");
    const before = await f.snapshot();
    for (const model of ["old-gateway/claude-sonnet-4-6", "paperclip/old-gateway/claude-sonnet-4-6"]) {
      for (const api of [f.api, f.asAgent]) {
        const response = await api.post(`/api/companies/${f.companyId}/issues`).send({
          title: "A draft", status: "backlog", assigneeAgentId: f.holder.id,
          assigneeAdapterOverrides: { adapterConfig: { model, piRpcThinkingLevel: "high" } },
        });
        expect.soft(response.status, model).toBe(422);
        expect.soft(response.body.details?.code).toBe("task_model_connection_mismatch");
      }
    }
    expect(await f.snapshot()).toEqual(before);
  });

  it("a comment can repeat a retired gateway model unchanged, and the owner can replace it", async () => {
    const f = await fixture("anthropic");
    const old = { adapterConfig: { model: "old-gateway/claude-sonnet-4-6", piRpcThinkingLevel: "high" } };
    await f.db.update(issues).set({ assigneeAdapterOverrides: old }).where(eq(issues.id, f.targetId));
    await f.patch({ comment: "Leave a note", assigneeAdapterOverrides: old }).expect(200);
    await f.patch({ assigneeAdapterOverrides: f.right }).expect(200);
    expect((await f.snapshot()).comments).toHaveLength(1);
  });

  it("uses the chat protocol catalog both to reject a model and to suggest a worker", async () => {
    const f = await fixture("openai");
    const chat = await addWorker(f.db, f.companyId, f.userId, gateway.url, "paperclip-chat", "East");
    const chatPick = pick("deepseek-v4.1-flash-1214");
    const response = await f.patch({ assigneeAdapterOverrides: chatPick });
    expect(response.status).toBe(422);
    expect(response.body.details.compatibleAgentIds).toEqual([chat.id]);
    await f.patch({ assigneeAgentId: chat.id, assigneeAdapterOverrides: chatPick }).expect(200);
    const before = await f.snapshot();
    for (const choice of [f.right, f.wrong]) {
      const result = await f.patch({ assigneeAdapterOverrides: choice });
      expect(result.status).toBe(422);
      expect(result.body.details.assigneeAgentId).toBe(chat.id);
    }
    expect(await f.snapshot()).toEqual(before);
  });

  it("does not look up a default account owner for an unbound task model edit", async () => {
    const f = await fixture("openai");
    await f.db.update(agents).set({ runtimeConfig: {} }).where(eq(agents.id, f.holder.id));
    await f.db.update(issues).set({ responsibleUserId: null }).where(eq(issues.id, f.targetId));
    const options = f.db.$client.options, previous = options.debug;
    let lookups = 0;
    options.debug = (_, query) => {
      if (/select "default_responsible_user_id" from "companies"/i.test(query)) lookups++;
    };
    try {
      await f.patch({ assigneeAdapterOverrides: pick("gpt-5.2") }).expect(200);
      expect(lookups).toBe(0);
    } finally { options.debug = previous; }
  });

  it("keeps unreadable catalogs, unbound agents and pools working", async () => {
    const f = await fixture("openai");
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

  for (const change of ["model", "connection"] as const) {
    it(`an agent ${change} edit warns only about visible open tasks, without changing them`, async () => {
      const f = await fixture("openai");
      vi.stubEnv("PAPERCLIP_ISSUE_PRIVACY_MODE", "enforce");
      const prefix = change.toUpperCase();
      const stale = change === "model" ? f.wrong : f.right;
      const fits = change === "model" ? f.right : f.wrong;
      const secret = randomUUID(), colleague = randomUUID();
      await f.db.insert(authUsers).values({ id: colleague, name: "Colleague", email: `${colleague}@example.test`, createdAt: new Date(), updatedAt: new Date() });
      await f.db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: colleague, status: "active", membershipRole: "member" });
      const task = { companyId: f.companyId, assigneeAgentId: f.holder.id, title: "Task", status: "backlog",
        responsibleUserId: f.userId, assigneeAdapterOverrides: stale };
      await f.db.update(issues).set({ ...task, identifier: `${prefix}-1` }).where(eq(issues.id, f.targetId));
      await f.db.insert(issues).values([
        { ...task, identifier: `${prefix}-2`, assigneeAdapterOverrides: fits },
        { ...task, identifier: `${prefix}-3`, status: "done" },
        { ...task, identifier: `${prefix}-4`, status: "cancelled" },
        { ...task, identifier: `${prefix}-5`, id: secret, responsibleUserId: colleague, createdByUserId: colleague, visibility: "private", privacyRootIssueId: secret },
        { ...task, identifier: `${prefix}-6`, assigneeAdapterOverrides: null },
        { ...task, identifier: `${prefix}-7`, responsibleUserId: null },
      ]);
      expect([403, 404]).toContain((await f.api.get(`/api/issues/${secret}`)).status);
      await f.api.get(`/api/issues/${f.targetId}`).expect(200);
      const before = await f.snapshot();
      const result = await request(routeApp(f.db, f.actor, agentRoutes)).patch(`/api/agents/${f.holder.id}`).send(
        change === "model" ? { adapterConfig: { model: "paperclip/gpt-5.2" } }
          : { runtimeConfig: f.alternative.runtimeConfig });
      expect(result.status, result.body.error).toBe(200);
      const warnings = result.body.configurationWarnings ?? [];
      expect(warnings).toContainEqual(expect.objectContaining({ code: "open_tasks_model_not_on_connection",
        message: expect.stringMatching(new RegExp(`2 open tasks.*${prefix}-1, ${prefix}-7`)) }));
      expect(JSON.stringify(warnings)).not.toMatch(new RegExp(`${prefix}-[2-6]`));
      expect(await f.snapshot()).toEqual(before);
    });
  }

  it("excludes a recipient who cannot receive the required handoff comment", async () => {
    const f = await fixture("openai");
    const quiet = await addWorker(f.db, f.companyId, f.userId, gateway.url, "openai", "Quiet");
    await f.db.update(agents).set({ permissions: { interactions: { canReceiveCommentsFromAgents: false } } })
      .where(eq(agents.id, quiet.id));
    const move = (id: string) => f.authority.execute({ tool: "reassign_task", callId: randomUUID(), arguments: {
      taskId: f.targetId, assigneeActorId: id, expectedAssigneeActorId: f.holder.id, expectedStatusVersion: 0,
      reason: "Hand off", idempotencyKey: randomUUID() } });
    await expect(move(quiet.id)).rejects.toMatchObject({ status: 403 });
    await expect(move(f.alternative.id)).rejects.toMatchObject({ status: 422, details: { compatibleAgentIds: [f.holder.id] } });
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
