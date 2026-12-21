import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, authUsers, companies, companyMemberships, environments, heartbeatRuns, instanceSettings, instanceUserRoles, issueComments, issues } from "@paperclipai/db";
import { afterAll, beforeAll, expect, it } from "vitest";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";
import { taskGateway, taskRunnerBinary, taskWorker } from "./helpers/pi-task-account.js";
import { writeSelectionCatalog } from "./helpers/selection-catalog.js";

const defaultModel = "paperclip/claude-sample";
const pickedModel = "paperclip/gpt-sample";
const gateway = taskGateway();
let dispatch: Awaited<ReturnType<typeof taskWorker>>;
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
let baseUrl: string;
const original = { ...process.env };
let environmentId: string;

beforeAll(async () => {
  const binary = await taskRunnerBinary();
  const home = await mkdtemp(join(tmpdir(), "task-account-"));
  Object.assign(process.env, {
    PAPERCLIP_HOME: home,
    PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
    PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"),
    PAPERCLIP_AGENT_JWT_SECRET: randomUUID(),
    BETTER_AUTH_SECRET: randomUUID(),
    PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(),
    PAPERCLIP_DECISION_SIGNING_SECRET: randomUUID(),
  });
  gateway.http.listen(0, "127.0.0.1");
  await once(gateway.http, "listening");
  const address = gateway.http.address();
  if (!address || typeof address === "string") throw new Error("Gateway not listening");
  baseUrl = `http://127.0.0.1:${address.port}`;
  server = await startRunnerApiTestServer({ humanSessions: true });
  await server.db.insert(environments).values({ name: "Local", driver: "local" }).onConflictDoNothing();
  const [local] = await server.db.$client`select id from environments where driver = 'local'`;
  environmentId = local.id;
  await writeSelectionCatalog(home, [pickedModel.split("/")[1]], [defaultModel.split("/")[1]]);
  dispatch = await taskWorker(server.db, home, binary, baseUrl);
  process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT = JSON.stringify({ [environmentId]: home });
  await server.db.$client.unsafe(`
    create function notify_task_run() returns trigger language plpgsql as $$
    begin
      perform pg_notify('task_run', new.agent_id::text || ':' || new.id::text);
      return new;
    end $$;
    create trigger task_run after insert on heartbeat_runs for each row
    when (new.status = 'queued') execute function notify_task_run();
  `);
}, 120_000);

afterAll(async () => {
  await server?.close();
  gateway.http.close();
  for (const key of Object.keys(process.env)) if (!(key in original)) delete process.env[key];
  Object.assign(process.env, original);
});

async function setup(chat = false) {
  const { db, apiUrl } = server;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Model picks", issuePrefix: "M" + companyId.slice(0, 7), issueCounter: 1 });
  await db.insert(authUsers).values({ id: userId, name: "Owner", email: userId + "@example.invalid", emailVerified: true,
    createdAt: new Date(), updatedAt: new Date() });
  await db.insert(instanceUserRoles).values({ userId });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
  const cookie = await server.humanSession(userId);
  async function api(path: string, method = "GET", body?: unknown, status?: number) {
    const response = await fetch(`${apiUrl}/api${path}`, { method, headers: { cookie, origin: apiUrl, "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const value = await response.json();
    if (status ? response.status !== status : !response.ok) {
      throw new Error(`${method} ${path}: ${response.status} ${value.error} ${JSON.stringify(value.details)}`);
    }
    return value;
  }
  async function connect(provider: "openai" | "anthropic", protocol: "responses" | "messages", model: string) {
    const apiKey = randomUUID();
    const { connectionId, grantId } = await api(`/companies/${companyId}/ai-connections`, "POST", {
      name: protocol, provider, method: "api_key", apiKey, ownership: "shared", allAgents: true,
      routing: { kind: "gateway", baseUrl: baseUrl + "/" + protocol, protocol, models: [{ id: model.split("/")[1] }] },
    });
    gateway.accounts.set("Bearer " + apiKey, { protocol, model: model.split("/")[1], connectionId });
    return { provider, mode: "shared" as const, method: "api_key" as const, connectionId, grantId };
  }
  const own = await connect("anthropic", "messages", defaultModel);
  const pick = await connect("openai", "responses", pickedModel);
  await db.insert(instanceSettings).values({}).onConflictDoNothing();
  const [catalog] = await db.insert(environments).values({ name: "Catalog " + companyId, driver: "sandbox" }).returning();
  process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT = JSON.stringify({
    [environmentId]: process.env.PAPERCLIP_HOME, [catalog.id]: process.env.PAPERCLIP_HOME,
  });
  await db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "engineer", adapterType: "paperclip_runner",
    status: "idle", defaultEnvironmentId: catalog.id, adapterConfig: { provider: "pi_rpc", model: defaultModel, piRpcThinkingLevel: "high", lifecycleMode: "per_turn" },
    runtimeConfig: { aiConnection: own, heartbeat: { enabled: false, wakeOnDemand: true } } });
  await db.insert(issues).values({ id: issueId, companyId, issueNumber: 1, title: "Choose an account", status: chat ? "in_progress" : "backlog",
    responsibleUserId: userId, assigneeAgentId: agentId, ...(chat ? { conversationAgentId: agentId,
      conversationUserId: userId, conversationState: "waiting" as const } : {}) });
  const path = "/issues/" + issueId;
  const overrides = { aiConnection: pick, adapterConfig: { model: pickedModel, piRpcThinkingLevel: "low" } };
  // Selection needs a sandbox catalog. The local worker uses the same
  // catalog, but runs the provider as a child of the native Runner.
  const useHost = () => db.$client`update agents set default_environment_id = ${environmentId}
    where id = ${agentId} and company_id = ${companyId}`;
  const save = () => api(path, "PATCH", { assigneeAdapterOverrides: overrides });
  return { companyId, agentId, issueId, userId, api, own, pick, path, save, connect, overrides, useHost };
}

async function nextRun(f: Awaited<ReturnType<typeof setup>>, action: () => Promise<unknown>) {
  const db = server.db.$client;
  let notify!: (runId: string) => void;
  const ready = new Promise<string>(resolve => { notify = resolve; });
  const listener = await db.listen("task_run", event => {
    const [agentId, runId] = event.split(":");
    if (agentId === f.agentId) notify(runId!);
  });
  try {
    await dispatch(f.companyId, f.agentId, async () => {
      await action();
      // A comment can enqueue after the HTTP response. Wait for the insert,
      // not a timer, before letting the local worker claim the saved request.
      const signal = AbortSignal.timeout(30_000);
      await Promise.race([ready, once(signal, "abort").then(() => { throw new Error("Task run not queued"); })]);
      await f.useHost();
    });
    const id = await ready;
    const run = await f.api("/heartbeat-runs/" + id);
    console.info("Task run", id, run.status, run.errorCode, run.error?.slice(0, 180), run.contextSnapshot?.aiSelection, run.contextSnapshot?.aiConnection?.grantId);
    return run;
  } finally {
    await listener.unlisten();
  }
}

type Fixture = Awaited<ReturnType<typeof setup>>;

async function completedTurn(f: Fixture, pick: "pick" | "own", action: () => Promise<unknown>) {
  const before = gateway.calls.length;
  const run = await nextRun(f, action);
  const { connectionId, grantId, provider } = f[pick];
  const picked = pick === "pick";
  const protocol = picked ? "responses" : "messages";
  const model = picked ? pickedModel : defaultModel;
  expect(run.status, run.error ?? run.errorCode).toBe("succeeded");
  expect(run.issueId).toBe(f.issueId);
  const events: { eventType: string; payload?: { prpEvent?: { turnId: string; payload: { status: string } } } }[] =
    await f.api("/heartbeat-runs/" + run.id + "/events?limit=500");
  // The API includes the raw event and its system projection. Only the raw
  // event binds the terminal to the turn ID sent to the HTTP endpoint.
  const completed = events.filter(event => event.eventType === "turn.completed" && event.payload?.prpEvent);
  expect(completed).toHaveLength(1);
  const { turnId, payload } = completed[0].payload!.prpEvent!;
  expect(payload.status).toBe("completed");
  expect(gateway.calls.slice(before)).toEqual([{ connectionId, turnId }]);
  expect(run.contextSnapshot.aiConnection).toMatchObject({ connectionId, grantId });
  expect(run.contextSnapshot.aiSelection).toMatchObject({ connectionId, grantId, model, protocol, grantScope: "company",
    source: picked ? "person_pick" : "agent_default", level: picked ? "low" : "high" });
  const tokens = picked
    ? { inputTokens: 110, outputTokens: 12 }
    : { inputTokens: 105, outputTokens: 16 };
  expect(run.usageJson).toMatchObject({ accountingReceiptReady: true, provider, model, ...tokens });
  const { inputTokens, outputTokens, cachedInputTokens, cacheWriteTokens } = run.usageJson;
  console.info("Provider receipt", JSON.stringify({ id: run.id, issueId: run.issueId, connectionId, grantId,
    event: completed[0].eventType, turnId, protocol, model, provider, inputTokens, outputTokens, cachedInputTokens, cacheWriteTokens }));
  return run;
}

it("dispatches a saved task pick even when the agent default reported a limit", async () => {
  const f = await setup();
  await server.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "failed", startedAt: new Date(),
    finishedAt: new Date(), errorCode: "native_provider_usage_limit", invocationSource: "assignment",
    contextSnapshot: { aiConnection: f.own } });
  expect((await f.save()).assigneeAdapterOverrides.aiConnection).toEqual(f.pick);
  const run = await completedTurn(f, "pick", () => f.api(f.path, "PATCH", { status: "todo" }));
  expect(run.errorCode).not.toBe("provider_limit_wait");
}, 120_000);

it("sends the next turn on the default protocol after the owner clears a saved pick", async () => {
  const f = await setup();
  await f.save();
  const first = await completedTurn(f, "pick", () => f.api(f.path, "PATCH", { status: "todo" }));
  await f.api(f.path, "PATCH", { assigneeAdapterOverrides: null });
  const next = await completedTurn(f, "own", () => f.api(f.path + "/comments", "POST", {
    body: "Continue and send the result.", reopen: true,
  }));
  expect(next.id).not.toBe(first.id);
  expect(next.contextSnapshot.aiSelection.personPick).toMatchObject({ act: "reset", userId: f.userId });
}, 240_000);

it("holds a turn on the limited picked grant instead of running on the default", async () => {
  const f = await setup();
  await server.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "failed", startedAt: new Date(),
    finishedAt: new Date(), errorCode: "native_provider_usage_limit", invocationSource: "assignment", contextSnapshot: { aiConnection: f.pick } });
  await f.save();
  const run = await nextRun(f, () => f.api(f.path, "PATCH", { status: "todo" }));
  expect(run.errorCode).toBe("provider_limit_wait");
  expect(run.resultJson.providerLimitWait.grantId).toBe(f.pick.grantId);
}, 60_000);

it("does not hold a default turn on a limit from the picked account", async () => {
  const f = await setup();
  await server.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "failed", startedAt: new Date(),
    finishedAt: new Date(), errorCode: "native_provider_usage_limit", invocationSource: "assignment", contextSnapshot: { aiConnection: f.pick } });
  const run = await completedTurn(f, "own", () => f.api(f.path, "PATCH", { status: "todo" }));
  expect(run.errorCode).not.toBe("provider_limit_wait");
}, 120_000);

it("never converts an invalid stored connection to an agent default", async () => {
  const f = await setup();
  await f.save();
  await server.db.$client`update issues set assignee_adapter_overrides =
    assignee_adapter_overrides #- '{aiConnection,grantId}' where id = ${f.issueId}`;
  const run = await nextRun(f, () => f.api(f.path, "PATCH", { status: "todo" }));
  expect(run.status).toBe("failed");
  expect(run.error).toMatch(/AI connection is invalid/i);
  expect(run.contextSnapshot.aiConnection).toBeUndefined();
}, 60_000);

it("refuses a removed install instead of using the agent default", async () => {
  const f = await setup();
  await f.save();
  await f.api("/tool-connections/" + f.pick.connectionId + "/installs", "PUT", { installs: [] });
  const run = await nextRun(f, () => f.api(f.path, "PATCH", { status: "todo" }));
  expect(run.status).toBe("failed");
  expect(run.error).toMatch(/not installed|not permitted|not available|unavailable|no longer/i);
  expect(run.contextSnapshot.aiConnection).toBeUndefined();
}, 60_000);

it("rechecks only this task's provider wait on a connection-only settings edit", async () => {
  const f = await setup();
  const other = await f.connect("openai", "responses", pickedModel);
  await f.api(f.path, "PATCH", { assigneeAdapterOverrides: { ...f.overrides, aiConnection: other } });
  const run = { companyId: f.companyId, agentId: f.agentId, invocationSource: "assignment" as const, issueId: f.issueId,
    contextSnapshot: { issueId: f.issueId } };
  const [held] = await server.db.insert(heartbeatRuns).values({ ...run, status: "cancelled", errorCode: "provider_limit_wait",
    finishedAt: new Date(), resultJson: { providerLimitWait: { grantId: other.grantId } } }).returning();
  const [waiting] = await server.db.insert(heartbeatRuns).values({ ...run, status: "scheduled_retry", retryOfRunId: held.id,
    scheduledRetryAt: new Date(Date.now() + 3600_000), scheduledRetryReason: "provider_limit_wait" }).returning();
  const [otherTask] = await server.db.insert(issues).values({ companyId: f.companyId, title: "Other work",
    status: "backlog", assigneeAgentId: f.agentId }).returning();
  const siblingRun = { ...run, issueId: otherTask.id, contextSnapshot: { issueId: otherTask.id } };
  const [siblingHold] = await server.db.insert(heartbeatRuns).values({ ...siblingRun, status: "cancelled",
    errorCode: "provider_limit_wait", finishedAt: new Date(), resultJson: held.resultJson }).returning();
  const [sibling] = await server.db.insert(heartbeatRuns).values({ ...siblingRun, status: "scheduled_retry", retryOfRunId: siblingHold.id,
    scheduledRetryAt: waiting.scheduledRetryAt, scheduledRetryReason: "provider_limit_wait" }).returning();
  await f.save();
  const result = await f.api("/heartbeat-runs/" + waiting.id);
  expect((await f.api("/heartbeat-runs/" + sibling.id)).contextSnapshot.providerLimitRecheck).toBeUndefined();
  console.info("Recheck", waiting.id, result.contextSnapshot?.providerLimitRecheck);
  expect(result.contextSnapshot?.providerLimitRecheck?.reason).toBe("ai_connection_changed");
});

it("offers the picked account for repair even before credentials can be acquired", async () => {
  const f = await setup();
  await f.save();
  const db = server.db.$client;
  await db`update tool_connections set health_status = 'error' where id = ${f.pick.connectionId}`;
  await db`update connection_grants set status = 'needs_reauthorization' where id = ${f.pick.grantId}`;
  const run = await nextRun(f, () => f.api(f.path, "PATCH", { status: "todo" }));
  expect(run.contextSnapshot.aiSelection?.grantId).toBe(f.pick.grantId);
  expect(run.contextSnapshot.aiConnection).toBeUndefined();
  const cards = await f.api(f.path + "/interactions");
  const card = cards.find((item: { kind: string }) => item.kind === "connection_intent");
  expect(card?.sourceRunId).toBe(run.id);
  const options = await f.api("/connection-intents/" + card.id + "/setup-options");
  expect(options.aiConnection).toEqual(f.pick);
  expect(options.aiConnectionFromTask).toBe(true);
  expect(options.aiRepair.connection.name).toBe("responses");
  expect(options.aiConnectionRequiresAdoption).toBeUndefined();
  expect((await f.api("/agents/" + f.agentId)).runtimeConfig.aiConnection).toEqual(f.own);
}, 60_000);

it("records the account with a model correction and rejects a conflicting replay", async () => {
  const f = await setup(true);
  const { companyId, agentId, issueId, userId } = f;
  const [comment] = await server.db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
    body: "Please continue." }).returning();
  const failure = JSON.parse(await readFile(new URL(
    "../../../packages/paperclip-runner/protocol/schemas/provider-failure.schema.json", import.meta.url), "utf8"));
  const [failed] = await server.db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId,
    responsibleUserId: userId, runtimeMode: "native", status: "failed", invocationSource: "assignment", finishedAt: new Date(),
    errorCode: "native_provider_model_rejected", contextSnapshot: { issueId, wakeCommentId: comment.id, conversationSessionGeneration: 0 },
    runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc", model: defaultModel } } },
    resultJson: { providerFailure: { schema: failure.properties.schema.const, provider: "pi_rpc", category: "model_unavailable",
      phase: "startup", retryability: "requires_action", message: "Model not found" } } }).returning();
  const retry = { observedRunId: failed.id, idempotencyKey: randomUUID(),
    modelCorrection: { model: pickedModel, effort: "low", aiConnection: f.pick } };
  const path = f.path + "/retry";
  await completedTurn(f, "pick", () => f.api(path, "POST", retry));
  const count = gateway.calls.length;
  await f.api(path, "POST", retry);
  await f.api(path, "POST", { ...retry, modelCorrection: { ...retry.modelCorrection, aiConnection: f.own } }, 409);
  const task = await f.api(f.path);
  expect(gateway.calls).toHaveLength(count);
  expect(task.assigneeAdapterOverrides).toMatchObject({ aiConnection: f.pick, personPick: { act: "pick", userId } });
}, 120_000);
