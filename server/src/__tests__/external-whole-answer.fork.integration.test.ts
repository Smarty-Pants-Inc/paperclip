import { execFileSync } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb, dotAgentBindings,
  dotRunnerAssignments, dotRunnerOperations, heartbeatRuns, issueComments, issues, museAgentBindings,
  museIdleReceipts, museRunnerAssignments, museRunnerOperations, nativeRunFinalizations,
} from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { museBoardRoutes, museTransportRoutes } from "../routes/muse.js";
import { publicMcpIngressRoutes } from "../routes/public-mcp.js";
import { boardAuthService } from "../services/board-auth.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import { accessService } from "../services/access.js";
import { createDotRunnerMcpTools, dotRunnerBroker } from "../services/dot-runner-broker.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { museCredentialHash, museIdentity } from "../services/muse-identity.js";
import { museReceiver } from "../services/muse-receiver.js";
import { museRunnerBroker } from "../services/muse-runner-broker.js";
import { NativeRunCoordinatorStore } from "../services/native-runtime/native-run-coordinator-store.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse } from "../services/native-runtime/native-run-finalizer.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { createMcpApiDispatch, createPublicMcpExecutor } from "../services/public-mcp/capabilities.js";
import { createPublicMcpOAuth } from "../services/public-mcp/oauth.js";
import {
  canonicalNativeRuntimeContextDigest, createNativeSessionBackend, digestPaperclipSemanticContent,
  externalOperationDigest, parseNativeExecutionInput, type ExternalProviderOperation, type PrpEvent,
} from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const origin = "https://paperclip.example";
const runnerRoot = fileURLToPath(new URL("../../../packages/paperclip-runner/runner/", import.meta.url));
const runnerBinary = join(runnerRoot, "target/debug/paperclip-runnerd");
let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  // Build the exact checkout. A missing or stale Runner must not turn into a green skip.
  execFileSync("cargo", ["build", "--locked", "-p", "paperclip-runner-core", "--bin", "paperclip-runnerd"],
    { cwd: runnerRoot, timeout: 600_000 });
  temporary = await startEmbeddedPostgresTestDatabase("whole-answer-");
  db = createDb(temporary.connectionString);
  await instanceSettingsService(db).updateExperimental({
    enableNativeRunner: true, enableMuse: true, enablePublicMcp: true, enableOpenAiDot: true, enableGrokBot: true,
  });
}, 660_000);
afterAll(async () => {
  if (db) await museReceiver(db).stop();
  await temporary?.cleanup();
});

type Provider = "muse" | "openai_dot" | "grok_bot";
async function principal(provider: Provider) {
  const operatorId = randomUUID(), companyId = randomUUID(), agentId = randomUUID();
  await db.insert(authUsers).values({ id: operatorId, name: "Operator", email: operatorId + "@example.test",
    createdAt: new Date(), updatedAt: new Date() });
  await db.insert(companies).values({ id: companyId, name: "External answers", issuePrefix: "WA" + companyId.slice(0, 8) });
  const adapterConfig = { provider, allowUnmeteredProvider: true, lifecycle: "per_turn" };
  await db.insert(agents).values({ id: agentId, companyId, name: provider, role: "engineer", status: "active",
    adapterType: "paperclip_runner", adapterConfig, permissions: { canCreateTasks: true } });
  await db.insert(companyMemberships).values([
    { companyId, principalType: "user", principalId: operatorId, membershipRole: "owner", status: "active" },
    { companyId, principalType: "agent", principalId: agentId, membershipRole: "member", status: "active" },
  ]);
  return { companyId, agentId, operatorId, adapterConfig };
}

async function muse() {
  const { companyId, agentId, operatorId, adapterConfig } = await principal("muse");
  const ticket = randomBytes(32).toString("base64url"), bindingId = randomUUID();
  await db.insert(museAgentBindings).values({ id: bindingId, companyId, agentId, operatorId,
    ticketHash: museCredentialHash(ticket), ticketExpiresAt: new Date(Date.now() + 600_000) });
  await db.update(agents).set({ adapterConfig: { ...adapterConfig, museBindingId: bindingId } }).where(eq(agents.id, agentId));
  const credentials = await museIdentity(db).pair(ticket, "2");
  await db.update(museAgentBindings).set({ status: "ready", receiverContactAt: new Date(), verifiedReplyAt: new Date() })
    .where(eq(museAgentBindings.id, bindingId));
  const app = express().use(museTransportRoutes(db, origin, { allowLegacyCredentials: true })).use(errorHandler);
  const post = (body: object, route = "commands") => request(app).post("/api/muse/v1/" + route)
    .set("Authorization", "Bearer " + credentials.accessToken).send({ version: 1, ...body });
  return { companyId, agentId, operatorId, bindingId, bindingGeneration: credentials.generation, post };
}

async function bot(provider: "openai_dot" | "grok_bot") {
  const { companyId, agentId, operatorId } = await principal(provider);
  await accessService(db).setPrincipalPermission(companyId, "user", operatorId, "agents:create", true, operatorId);
  const resource = origin + "/mcp/runner";
  const oauth = createPublicMcpOAuth(db, { origin, resource });
  const redirect = "https://chatgpt.com/connector_platform/oauth/callback";
  const { client_id } = await oauth.register({ client_name: "Test bot", redirect_uris: [redirect] }, randomUUID());
  const verifier = randomBytes(32).toString("base64url");
  const url = await oauth.authorize({ client_id, redirect_uri: redirect, response_type: "code", resource,
    scope: "paperclip:agent offline_access", code_challenge: createHash("sha256").update(verifier).digest("base64url"),
    code_challenge_method: "S256" });
  const consent = await oauth.consent(url.split("/").at(-1)!, { type: "board", source: "session", userId: operatorId },
    { decision: "approve", companyId, allowWrites: false });
  const token = await oauth.token({ grant_type: "authorization_code", client_id, redirect_uri: redirect,
    resource, code: new URL(consent.redirectUrl).searchParams.get("code"), code_verifier: verifier });
  const broker = dotRunnerBroker(db);
  const { bindingId, pairingCode } = await broker.createPairing({ companyId, agentId, operatorId, provider });
  await broker.pair(await oauth.authenticate(token.access_token), pairingCode);
  const [binding] = await db.update(dotAgentBindings).set({ status: "ready", readyAt: new Date() })
    .where(eq(dotAgentBindings.id, bindingId)).returning();
  const app = express().use(express.json({ limit: "1mb" }));
  const execute = createPublicMcpExecutor(db, oauth, createMcpApiDispatch(express.Router(), app.locals));
  app.use(publicMcpIngressRoutes(oauth, execute, undefined, createDotRunnerMcpTools(db)));
  const call = async (action: string, args: object) => {
    const name = "paperclip_" + (provider === "grok_bot" ? "grok" : "dot") + "_" + action;
    const version = "2026-07-28";
    const res = await request(app).post("/mcp/runner").set("Authorization", "Bearer " + token.access_token)
      .set("mcp-protocol-version", version).set("mcp-method", "tools/call").set("mcp-name", name)
      .send({ jsonrpc: "2.0", id: randomUUID(), method: "tools/call", params: { name, arguments: args,
        _meta: { "io.modelcontextprotocol/protocolVersion": version, "io.modelcontextprotocol/clientCapabilities": {} } } });
    expect(res.status).toBe(200);
    return res.body.result;
  };
  return { companyId, agentId, operatorId, bindingId, bindingGeneration: binding!.generation, call };
}

async function running(f: { companyId: string; agentId: string; operatorId: string }, provider: Provider) {
  const { companyId, agentId, operatorId } = f;
  const issueId = randomUUID(), runId = randomUUID(), sessionId = randomUUID(), turnId = randomUUID();
  await db.insert(issues).values({ id: issueId, companyId, title: "External work", status: "in_progress",
    assigneeAgentId: agentId, responsibleUserId: operatorId });
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
    driverKind: provider === "muse" ? "muse_external" : provider === "grok_bot" ? "grok_bot_mcp" : "openai_dot_mcp",
    nativeIssueId: issueId, nativeSessionId: sessionId, nativePhase: "turn_running", responsibleUserId: operatorId });
  await db.update(issues).set({ checkoutRunId: runId, executionRunId: runId }).where(eq(issues.id, issueId));
  await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "running",
    controllerGeneration: 1, leaseExpiresAt: new Date(Date.now() + 600_000) });
  return { issueId, runId, sessionId, turnId };
}

const link = "See https://example.test/item?token=example-value";
const legacyTexts = [
  ["short", "ordinary text"],
  ["long", "a".repeat(200_001) + "last"],
  ["quoted link", link],
] as const;
for (const provider of ["muse", "openai_dot", "grok_bot"] as const) {
  it.each(legacyTexts)(provider + " returns the old %s receipt exactly once", async (_, text) => {
    const f = provider === "muse" ? await muse() : await bot(provider);
    const { companyId, agentId, bindingId, bindingGeneration } = f;
    const { runId, sessionId, turnId } = await running(f, provider);
    const assignmentId = randomUUID(), requestId = randomUUID();
    const assignment = { id: assignmentId, companyId, agentId, bindingId, bindingGeneration, runId,
      normalizedSessionId: sessionId, turnId, controllerGeneration: 1, catalogDigest: "test", projection: {},
      status: "accepted" as const, acceptBy: new Date(), expiresAt: new Date(Date.now() + 600_000) };
    const input = { name: "report_progress", arguments: { body: text } };
    const digest = digestPaperclipSemanticContent({ action: "tool", input });
    const command = { requestId, bindingId, bindingGeneration, runId, normalizedSessionId: sessionId, turnId,
      assignmentRevision: 1, action: "tool", input, digest };
    const outcome = { status: "completed", message: randomUUID() };
    const receipt = { companyId, assignmentId, requestId, digest, command, outcome };
    const changed = { ...input, arguments: { body: text + "!" } };
    if ("post" in f) {
      await db.insert(museRunnerAssignments).values({ ...assignment, claimedAt: new Date() });
      const [before] = await db.insert(museRunnerOperations).values({ ...receipt, status: "settled" }).returning();
      const args = { command: "tool", assignmentId, requestId };
      expect((await f.post({ ...args, ...input }).expect(200)).body).toEqual(outcome);
      await f.post({ ...args, ...changed }).expect(409);
      expect(await db.select().from(museRunnerOperations).where(eq(museRunnerOperations.assignmentId, assignmentId))).toEqual([before]);
    } else {
      await db.insert(dotRunnerAssignments).values({ ...assignment, acceptedAt: new Date() });
      const [before] = await db.insert(dotRunnerOperations).values({ ...receipt, status: "completed", observedAt: new Date() }).returning();
      const args = { assignmentId, requestId };
      expect((await f.call("tool", { ...args, ...input })).structuredContent?.result).toEqual(outcome);
      expect((await f.call("tool", { ...args, ...changed })).isError).toBe(true);
      expect((await f.call("finish", { ...args, requestId: randomUUID(), result: {}, answer: "extra" })).structuredContent)
        .toMatchObject({ phase: "validation", issues: [{ code: "unrecognized_keys" }] });
      expect(await db.select().from(dotRunnerOperations).where(eq(dotRunnerOperations.assignmentId, assignmentId))).toEqual([before]);
    }
  }, 30_000);
}

it.each([["short", "ordinary"], ["long", "a".repeat(16_000)], ["link", link]])(
  "Muse returns the original idle %s comment without posting again", async (_, body) => {
    const f = await muse();
    const { companyId, agentId, bindingId, bindingGeneration } = f;
    const issueId = randomUUID(), requestId = randomUUID(), commentId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Idle", assigneeAgentId: agentId });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorAgentId: agentId, authorType: "agent", body });
    const command = { version: 1, command: "task.comment", issueId, requestId, body };
    const digest = digestPaperclipSemanticContent({ action: "tool", input: { command } });
    const outcome = { status: "commented", issueId, commentId };
    const [before] = await db.insert(museIdleReceipts).values({ companyId, bindingId, bindingGeneration, requestId, digest, outcome }).returning();
    // The idle protocol already trimmed before hashing and caps the trimmed value at 16,000.
    if (body.length === 16_000) await f.post({ ...command, body: "a".repeat(20_001) }).expect(400);
    expect((await f.post({ ...command, body: " ".repeat(5000) + body }).expect(200)).body).toEqual(outcome);
    await f.post({ ...command, body: "different" }).expect(409);
    expect(await db.select().from(museIdleReceipts).where(eq(museIdleReceipts.bindingId, bindingId))).toEqual([before]);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, issueId))).toHaveLength(1);
  });

it("replays both an old self-assigned Muse intake and its original wake", async () => {
  const f = await muse();
  const { companyId, agentId, bindingId, bindingGeneration } = f;
  const issueId = randomUUID(), requestId = randomUUID();
  const command = { version: 1, command: "turn.request", requestId, prompt: link };
  const intake = { version: 1, command: "task.create", requestId, title: link, description: link };
  await db.insert(issues).values({ id: issueId, companyId, title: link, description: link, assigneeAgentId: agentId });
  await db.insert(museIdleReceipts).values({ companyId, bindingId, bindingGeneration, requestId,
    digest: digestPaperclipSemanticContent({ action: "tool", input: { command: intake, assigneeAgentId: agentId } }),
    outcome: { status: "created", issueId } });
  const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment",
    requestedByActorType: "agent", requestedByActorId: agentId, status: "queued",
    idempotencyKey: `muse-work:${bindingId}:${bindingGeneration}:${requestId}`,
    payload: { issueId, museRequestId: requestId, museBindingId: bindingId, museBindingGeneration: bindingGeneration,
      museRequestDigest: digestPaperclipSemanticContent({ action: "tool", input: { command } }) } }).returning();
  expect((await f.post(command).expect(200)).body).toEqual({ status: "requested", issueId, runId: null });
  expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId))).toEqual([wake]);
  expect(await db.select().from(issues).where(eq(issues.companyId, companyId))).toHaveLength(1);
});

it.each([link, "See https://example.test/item?token=[REDACTED]"])(
  "keeps new Muse task retries exact even at a masked value (%#)", async description => {
    const f = await muse();
    const command = { command: "task.create", requestId: randomUUID(), title: "New intake", description };
    const first = await f.post(command).expect(200);
    expect((await f.post(command).expect(200)).body).toEqual(first.body);
    await f.post({ ...command, description: link + "changed" }).expect(409);
    expect(await db.select().from(issues).where(eq(issues.companyId, f.companyId))).toHaveLength(1);
  });

it("reads an old Dot control acknowledgement without writing another", async () => {
  const f = await bot("openai_dot");
  const { companyId, agentId, bindingId, bindingGeneration } = f;
  const { runId, sessionId, turnId } = await running(f, "openai_dot");
  const assignmentId = randomUUID(), requestId = randomUUID();
  await db.insert(dotRunnerAssignments).values({ id: assignmentId, companyId, agentId, bindingId, bindingGeneration,
    runId, normalizedSessionId: sessionId, turnId, controllerGeneration: 1, catalogDigest: "test",
    projection: {}, status: "fenced", acceptBy: new Date(), expiresAt: new Date() });
  const command = { action: "control_ack", assignmentId };
  const digest = digestPaperclipSemanticContent({ action: "tool", input: command });
  const outcome = { status: "acknowledged", externalStopConfirmed: false };
  const [before] = await db.insert(dotRunnerOperations).values({ companyId, assignmentId, requestId, command, digest,
    status: "completed", outcome }).returning();
  expect((await f.call("control_ack", { assignmentId, requestId })).structuredContent?.result).toEqual(outcome);
  expect(await db.select().from(dotRunnerOperations).where(eq(dotRunnerOperations.assignmentId, assignmentId))).toEqual([before]);
});

it("finds an operator's old Muse cleanup digest in the activity log", async () => {
  const { companyId, operatorId, agentId, bindingId, bindingGeneration: generation } = await muse();
  await ensureHumanRoleDefaultGrants(db, { companyId, principalId: operatorId, membershipRole: "owner", grantedByUserId: operatorId });
  const removed = new Date();
  await db.update(museAgentBindings).set({ status: "revoked", revision: 3,
    revokedAt: new Date(Date.now() - 1000), detectorRemovedAt: removed }).where(eq(museAgentBindings.id, bindingId));
  const hookScript = `~/hooks/scripts/paperclip-muse-${bindingId}.sh`;
  const observation = { method: "hooks.list", includeDisabled: true, hookId: "pk_" + "a".repeat(10),
    outcome: "exact_hook_absent", observedAt: removed.toISOString(), sha256: "d".repeat(64) };
  const input = { bindingId, generation, expectedRevision: 2, qualificationId: null, hookScript, detectorRemoved: true, observation };
  const inputDigest = digestPaperclipSemanticContent({ action: "tool", input: { input, operatorId } });
  const [original] = await db.insert(activityLog).values({ companyId, agentId, actorType: "user", actorId: operatorId,
    responsibleUserId: operatorId, action: "muse.detector_cleanup_attested", entityType: "agent", entityId: agentId,
    details: { bindingId, generation, qualificationId: null, source: "operator_runtime_attestation", hookScript,
      ...observation, recordedAt: removed.toISOString(), inputDigest } }).returning();
  const { token } = await boardAuthService(db).createNamedBoardApiKey({ userId: operatorId, companyId, name: "Operator" });
  const app = express().use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }))
    .use("/api", museBoardRoutes(db, origin)).use(errorHandler);
  const post = (body: object) => request(app)
    .post(`/api/companies/${companyId}/agents/${agentId}/muse-binding/attest-detector-cleanup`)
    .set("Authorization", "Bearer " + token).send(body);
  expect((await post(input).expect(200)).body.revision).toBe(3);
  await post({ ...input, observation: { ...observation, sha256: "c".repeat(64) } }).expect(409);
  const log = await db.select().from(activityLog).where(eq(activityLog.entityId, agentId));
  expect(log.filter(row => row.action === "muse.detector_cleanup_attested")).toEqual([original]);
});

it("reads an older offer and keeps new pending operations exact beyond the old text bound", async () => {
  const f = await muse();
  const { companyId, agentId, bindingId, bindingGeneration } = f;
  const { runId, sessionId, turnId } = await running(f, "muse");
  const assignmentId = randomUUID();
  await db.insert(museRunnerAssignments).values({ id: assignmentId, companyId, agentId, bindingId, bindingGeneration,
    runId, normalizedSessionId: sessionId, turnId, controllerGeneration: 1, catalogDigest: "test",
    projection: { text: "Old offer", tools: [] }, status: "accepted", claimedAt: new Date(),
    acceptBy: new Date(), expiresAt: new Date(Date.now() + 600_000) });
  const offer = await f.post({ query: "assignment.read", assignmentId }, "queries").expect(200);
  expect(offer.body.text).toBe("Old offer");
  expect(offer.body).not.toHaveProperty("runnerAnswerMaxBytes");
  // No attached controller: the reservation remains readable under active authority.
  const requestId = randomUUID(), prefix = "x".repeat(200_001);
  const finish = (answer: string) => f.post({ command: "finish", result: {}, assignmentId, requestId, answer });
  expect((await finish(prefix + link).expect(200)).body.status).toBe("pending");
  await finish(prefix + link + "different").expect(409);
  const rows = await db.select().from(museRunnerOperations).where(eq(museRunnerOperations.assignmentId, assignmentId));
  expect(rows).toHaveLength(1);
  expect(rows[0]!.command.input).toEqual({ result: {}, answer: prefix + link });
});

const limit = 229_376;
function atLimit(unit: string) {
  const count = Math.floor((limit - 2) / (Buffer.byteLength(JSON.stringify(unit)) - 2));
  const body = unit.repeat(count);
  return body + "z".repeat(limit - Buffer.byteLength(JSON.stringify(body)));
}

async function withRunner(summary: string, check: (turn: {
  finish: (answer?: unknown, status?: number) => Promise<request.Response>;
  direct: (answer: unknown, result?: object) => Promise<void>;
  operations: () => Promise<unknown>;
  offer: Record<string, unknown>;
  assignmentId: string;
  events: () => Promise<PrpEvent[]>;
  publish: (stream: PrpEvent[]) => Promise<string[]>;
}) => Promise<void>, options: { chat?: boolean; reservedBeforeUpgrade?: boolean } = {}) {
  const f = await muse();
  const { companyId, agentId, bindingId, bindingGeneration } = f;
  const { issueId, runId, sessionId, turnId } = await running(f, "muse");
  const contractId = randomUUID(), runnerInstanceId = randomUUID(), sha256 = "sha256:" + "0".repeat(64);
  const contract = { revision: "1", objective: "Reply", criteria: [{ id: "objective", requirement: "Reply" }] };
  await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
    schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "low", completionAuthority: "agent_claim_policy",
    incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: contract, canonicalSha256: sha256,
    createdByActorType: "system", createdByActorId: "test" });
  if (options.chat) await db.update(issues).set({ conversationAgentId: agentId, conversationUserId: f.operatorId,
    conversationState: "active", conversationSessionGeneration: 1 }).where(eq(issues.id, issueId));
  await db.update(heartbeatRuns).set({ runnerInstanceId, completionContractId: contractId, completionContractSha256: sha256,
    contextSnapshot: { issueId, ...(options.chat ? { conversationSessionGeneration: 1 } : {}) } }).where(eq(heartbeatRuns.id, runId));
  const root = await mkdtemp(join(tmpdir(), "muse-answer-"));
  await writeFile(join(root, "AGENTS.md"), "Reply.");
  const context = nativeRuntimeContextFixture();
  const runtime = { ...context, instructions: { ...context.instructions,
    bundle: { ...context.instructions.bundle, rootPath: root } } };
  const broker = museRunnerBroker(db);
  const binding = await broker.snapshot(companyId, agentId, bindingId);
  const identity = { runId, companyId, agentId, issueId, sessionId };
  const port = broker.port({ binding: { companyId, agentId, runId }, provider: { binding } });
  const execution = parseNativeExecutionInput({
    schema: "paperclip.native-execution-input.v8",
    binding: { companyId, agentId, runId, issueId, executionWorkspaceId: randomUUID() },
    task: { identifier: "WA-1", title: "Reply", description: null, prompt: "Reply.", workMode: "standard" },
    provider: { kind: "muse", model: null, bridgeRevision: "muse-v1", binding },
    workspace: { access: "none", cwd: null, repoUrl: null, repoRef: null, branchName: null },
    session: { normalizedSessionId: sessionId, driverKind: "muse_external", protocolVersion: 1,
      lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    executionMode: "default", planningContext: null,
    completionContract: { id: contractId, sha256, schemaVersion: "paperclip.completion-contract.v1", contract },
    runtimeContext: { ...runtime, aggregateDigest: canonicalNativeRuntimeContextDigest(runtime) },
    interactionResponses: [], credentialBindings: [],
  });
  let send!: (op: ExternalProviderOperation) => Promise<void>;
  const notifications = new EventEmitter();
  const settled = new Set<string>();
  const signal = AbortSignal.timeout(45_000);
  const stateDirectory = join(root, "state");
  const backend = createNativeSessionBackend(execution, { museRunnerOptions: {
    stateDirectory, runnerBinary,
    identity: { runnerInstanceId, environmentLeaseId: randomUUID(), runId,
      normalizedSessionId: sessionId, turnId, itemId: randomUUID() },
    // Retain the actual Runner transport to test its own refusal independently of HTTP validation.
    port: { ...port, attach: (accept, ...rest) => { send = accept; return port.attach(accept, ...rest); },
      dispatch: async event => { await port.dispatch(event); notifications.emit("offered"); },
      settle: async event => {
        await port.settle(event);
        const id = String(event.payload.requestId);
        settled.add(id);
        notifications.emit(id);
      } },
  } });
  const session = await backend.openSession({ identity, workingDirectory: root });
  try {
    const offered = once(notifications, "offered", { signal });
    await session.startTurn({ message: { role: "user", text: "Reply." } });
    await offered;
    const [assignment] = await db.select().from(museRunnerAssignments).where(eq(museRunnerAssignments.runId, runId));
    const assignmentId = assignment!.id;
    const result = { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary,
      completionClaim: { contractRevision: "1", objectiveSatisfied: true,
        criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [] }], remainingWork: [] },
      evidence: [], verification: [], attentionRequests: [], artifacts: [] };
    // The HTTP acknowledgement can precede settlement under load. Follow the
    // durable receipt after the matching commit, never submit a second operation.
    const command = async (requestId: string, fields: object, status = 200) => {
      const response = await f.post({ assignmentId, requestId, ...fields }).expect(status);
      if (response.body.status !== "pending") return response;
      if (!settled.has(requestId)) await once(notifications, requestId, { signal });
      return f.post({ query: "operation.receipt", assignmentId, requestId }, "queries").expect(200);
    };
    const accept = await command(randomUUID(), { command: "accept" });
    expect(accept.body.status).toBe("accepted");
    const completionId = randomUUID();
    const input = { name: "paperclip_finish", arguments: result };
    if (options.reservedBeforeUpgrade) {
      // A pre-update reservation that has not yet left the server. Its journal
      // checksum stays old, but the first dispatch needs the exact wire digest.
      const digest = digestPaperclipSemanticContent({ action: "tool", input });
      await db.insert(museRunnerOperations).values({ companyId, assignmentId, requestId: completionId, digest,
        command: { requestId: completionId, bindingId, bindingGeneration, runId, normalizedSessionId: sessionId,
          turnId, assignmentRevision: 1, action: "tool", input, digest } });
    }
    const tool = await command(completionId, { command: "tool", ...input });
    expect(tool.body).toMatchObject({ status: "completed", isError: false });
    if (options.reservedBeforeUpgrade) {
      const [row] = await db.select().from(museRunnerOperations).where(eq(museRunnerOperations.requestId, completionId));
      expect(row!.digest).toBe(digestPaperclipSemanticContent({ action: "tool", input }));
      expect(row!.command.digest).toBe(row!.digest);
    }
    const requestId = randomUUID();
    await check({
      assignmentId, offer: assignment!.projection,
      finish: (answer, status) => command(requestId, { command: "finish", result, answer }, status),
      direct: (answer, report = result) => {
        const input = { result: report, answer };
        return send({ action: "finish", input, digest: externalOperationDigest("finish", input), requestId: randomUUID(),
          bindingId, bindingGeneration, runId, normalizedSessionId: sessionId, turnId, assignmentRevision: 1 });
      },
      operations: async () => JSON.parse(await readFile(join(stateDirectory, "runner/muse-provider-state.json"), "utf8")).operations,
      publish: async stream => {
        // Persist the actual Runner stream and recover twice from PostgreSQL.
        const store = new NativeRunCoordinatorStore(db, { companyId, issueId, runId, agentId, normalizedSessionId: sessionId,
          runnerSourceInstanceId: runnerInstanceId, completionContractId: contractId, completionContractSha256: sha256,
          completionContractRevision: "1", completionContractCriterionIds: ["objective"] });
        for (const event of stream) await store.appendEvent(event);
        await store.reconcileTerminalEvent(stream.at(-1)!);
        await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
        await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
        await recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
        return (await db.select().from(issueComments).where(eq(issueComments.createdByRunId, runId))).map(row => row.body);
      },
      events: async () => {
        const events: PrpEvent[] = [];
        for await (const event of session.events()) events.push(event);
        expect(events.at(-1)?.eventType).toBe("run.terminal");
        return events;
      },
    });
  } finally {
    await session.interrupt!({ turnId });
    await session.close({ reason: "Finished answer test" });
  }
}

it.each([
  ["plain", "x"], ["quotes and lines", '"\n'], ["control characters", "\u0001\b\t\r\f"], ["emoji", "🥝"],
])("counts %s as a quoted UTF-8 JSON string on both sides of Muse", async (_, unit) => {
  const summary = "s".repeat(3600);
  const answer = atLimit(unit);
  expect(Buffer.byteLength(JSON.stringify(answer))).toBe(limit);
  await withRunner(summary, async ({ finish, direct, operations, offer, assignmentId, events }) => {
    const before = await operations();
    await expect(direct(answer + "x")).rejects.toThrow("operation_rejected");
    expect(await operations()).toEqual(before);
    const over = await finish(answer + "x", 400);
    expect(over.text).toContain(String(limit));
    expect(offer.runnerAnswerMaxBytes).toBe(limit);
    const rows = () => db.select().from(museRunnerOperations).where(eq(museRunnerOperations.assignmentId, assignmentId));
    expect(await rows()).toHaveLength(2);
    expect((await finish(answer)).body.status).toBe("completed");
    const input = (await rows()).find(row => row.command.action === "finish")!.command.input as Record<string, unknown>;
    expect(input.answer === answer).toBe(true);
    expect(input.result).toMatchObject({ summary });
    const stream = await events();
    const replies = stream.filter(e => e.eventType === "item.completed" && e.payload.channel === "final");
    expect(replies).toHaveLength(1);
    expect(replies[0]!.payload.text === answer).toBe(true);
    expect(stream.find(e => e.eventType === "run.result.proposed")?.payload.summary).toBe(summary);
  });
}, 60_000);

it("rejects empty, non-text and oversized inputs before saving; the same finish ID can still end the turn", async () => {
  await withRunner("Report", async ({ finish, direct, operations, assignmentId, events }) => {
    const before = await operations();
    for (const value of ["", " \t\n\uFEFF", null, 123]) {
      await expect(direct(value)).rejects.toThrow("operation_rejected");
      expect((await finish(value, 400)).text).toMatch(/nonblank text/i);
    }
    await expect(direct("x", { summary: "s".repeat(262_144) })).rejects.toThrow("operation_rejected");
    const large = await finish("x".repeat(262_144), 413);
    expect(large.text).toMatch(/exceeds|too large/i);
    expect(large.text).not.toMatch(/digest/i);
    expect(await operations()).toEqual(before);
    expect(await db.select().from(museRunnerOperations).where(eq(museRunnerOperations.assignmentId, assignmentId))).toHaveLength(2);
    expect((await finish("Corrected")).body.status).toBe("completed");
    expect((await events()).filter(e => e.eventType === "run.terminal")).toHaveLength(1);
  });
}, 60_000);

it.each(["chat", "task"])("posts a masked reply once in a %s beside a long report quoting a link", async where => {
  const summary = link + "\n" + "s".repeat(11_000);
  const tail = "a".repeat(210_000) + " end…[truncated]";
  const answer = "Set TOKEN=ab first.\n" + link + "\n" + tail;
  await withRunner(summary, async ({ finish, events, publish }) => {
    expect((await finish(answer)).body.status).toBe("completed");
    const stream = await events();
    const replies = stream.filter(e => e.eventType === "item.completed" && e.payload.channel === "final");
    expect(replies).toHaveLength(1);
    expect(replies[0]!.payload.truncated).toBe(false);
    expect(String(replies[0]!.payload.text)).not.toContain("TOKEN=ab");
    expect(String(replies[0]!.payload.text)).not.toContain("example-value");
    expect(String(replies[0]!.payload.text).endsWith(tail)).toBe(true);
    const saved = await publish(stream);
    expect(saved).toHaveLength(1);
    expect(saved[0]).not.toContain("TOKEN=ab");
    expect(saved[0]).not.toContain("example-value");
    expect(saved[0]!.endsWith(tail)).toBe(true);
  }, { chat: where === "chat", reservedBeforeUpgrade: where === "chat" });
}, 60_000);

it("keeps the result-only operation and one complete final item without an answer", async () => {
  await withRunner("Result alone", async ({ finish, assignmentId, events }) => {
    expect((await finish()).body.status).toBe("completed");
    const rows = await db.select().from(museRunnerOperations).where(eq(museRunnerOperations.assignmentId, assignmentId));
    expect(Object.keys(rows.find(r => r.command.action === "finish")!.command.input as object)).toEqual(["result"]);
    const stream = await events();
    const messages = stream.filter(e => e.eventType === "item.completed");
    expect(messages).toHaveLength(1);
    expect(messages[0]!.payload).toMatchObject({ text: "Result alone", kind: "agentMessage", channel: "final" });
  });
}, 60_000);
