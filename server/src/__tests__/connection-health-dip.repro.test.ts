/**
 * Repro: a run that starts during a connection health dip. Not a fix and no new behaviour.
 *
 * On one process, a TEST company on a throwaway embedded Postgres:
 *   1. An AWS role connection (aws-role, read-only) is set up through the real tool-access service,
 *      with a fake STS that accepts the Paperclip-signed token. A real heartbeat run gets its tools.
 *   2. The issuer "restarts": STS cannot fetch the issuer's keys and answers what AWS documents for that
 *      case (InvalidIdentityToken, HTTP 400, "Couldn't retrieve verification key from your identity
 *      provider"), or IDPCommunicationError. A health check marks the connection.
 *   3. A run starts while the connection reads that mark: it gets no tools from the connection, and
 *      nothing it is given (config, context, instructions), nor its log or events, names the connection.
 *   4. STS recovers and a health check reads ok. The run that started inside the dip stays without the
 *      tools (its pinned assignment cannot gain one); a run started after has them again.
 *   5. The rescue that exists today, run once: inside that live run, connection_request through the Runner
 *      tool authority answers "A continuation with updated tools is queued", the live run yields, and the queued
 *      continuation (refreshTools) runs with the connection's tools.
 *
 * Every assertion here describes the FAULT as it is today. The fix flips the ones marked FAULT.
 */
import { randomUUID } from "node:crypto";
import os from "node:os";
import path from "node:path";
import { promises as fs } from "node:fs";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issues, toolConnections,
} from "@paperclipai/db";
import type { AdapterRuntimeMcpServer } from "@paperclipai/adapter-utils";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService, buildPaperclipRuntimeMcpServers } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { registerServerAdapter, unregisterServerAdapter } from "../adapters/index.js";
import { toolAccessService } from "../services/tool-access.js";
import { classifyAwsMcpError, type AwsMcpClients } from "../services/connectors/aws/mcp-credentials.js";
import { resetWorkloadIdentityKeyCacheForTests } from "../services/workload-identity.js";
import { resolveNativeRuntimeMcpSnapshot } from "../services/native-runtime/runtime-context.js";
import { connectionIntentService } from "../services/connection-intents.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

const support = await getEmbeddedPostgresTestSupport();
const describeDb = support.supported ? describe : describe.skip;
const ADAPTER = "health_dip_capture";
const actor = { actorType: "user" as const, actorId: "health-dip-user", actorSource: "local_implicit" as const };
const CONNECTION_NAME = "AWS read-only (health-dip repro)";

const awsTool = (name: string, readOnlyHint: boolean) => ({ name, description: name, inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint } });
// What AWS STS answers when it cannot read the issuer's .well-known / jwks_uri (AWS re:Post, "Resolve the AWS STS error InvalidIdentityToken").
const issuerUnreachable = {
  InvalidIdentityToken: () => Object.assign(new Error("Couldn't retrieve verification key from your identity provider, please reference AssumeRoleWithWebIdentity documentation for requirements"), { name: "InvalidIdentityToken", $metadata: { httpStatusCode: 400 } }),
  IDPCommunicationError: () => Object.assign(new Error("The request could not be fulfilled because the identity provider (IDP) that was asked to verify the incoming identity token could not be reached."), { name: "IDPCommunicationError", $metadata: { httpStatusCode: 400 } }),
} as const;

describeDb("health-dip: a run that starts while a connection reads an attention health gets none of its tools, and is not told", () => {
  let fixture: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const captured: Array<{ runId: string; mcpServers: AdapterRuntimeMcpServer[]; serialized: string }> = [];

  beforeAll(async () => {
    home = await fs.mkdtemp(path.join(os.tmpdir(), "health-dip-"));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", path.join(home, "key"));
    vi.stubEnv("PAPERCLIP_PUBLIC_URL", "https://test-v2.paperclip.example");
    vi.stubEnv("PAPERCLIP_API_URL", "http://127.0.0.1:3100/api");
    fixture = await startEmbeddedPostgresTestDatabase("health-dip-");
    db = createDb(fixture.connectionString);
    resetWorkloadIdentityKeyCacheForTests();
    registerServerAdapter({
      type: ADAPTER,
      execute: async (ctx) => {
        const serialized = JSON.stringify({ config: ctx.config, context: ctx.context, runtimeMcp: ctx.runtimeMcp });
        await ctx.onLog("stdout", "captured\n");
        captured.push({ runId: ctx.runId, mcpServers: ctx.runtimeMcp?.getServers() ?? [], serialized });
        return { exitCode: 0, signal: null, timedOut: false, label: "captured" };
      },
      testEnvironment: async () => ({ adapterType: ADAPTER, status: "pass", checks: [], testedAt: new Date().toISOString() }),
    });
  }, 120_000);

  afterAll(async () => {
    await heartbeatService(db).drainActiveRunExecutions().catch(() => undefined);
    unregisterServerAdapter(ADAPTER);
    await fixture?.cleanup();
    vi.unstubAllEnvs();
    await fs.rm(home, { recursive: true, force: true });
  });

  async function runOnce(agentId: string) {
    const heartbeat = heartbeatService(db);
    const run = await heartbeat.invoke(agentId, "on_demand", {}, "manual");
    expect(run).not.toBeNull();
    const deadline = Date.now() + 15_000;
    let finished = await heartbeat.getRun(run!.id);
    while (finished && ["queued", "running"].includes(finished.status) && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 50));
      finished = await heartbeat.getRun(run!.id);
    }
    expect(finished?.status).toBe("succeeded");
    const seen = captured.find((entry) => entry.runId === run!.id);
    expect(seen).toBeDefined();
    const log = await heartbeat.readLog(run!.id);
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run!.id));
    return { run: run!, seen: seen!, log: log.content, events: JSON.stringify(events) };
  }

  it.each(Object.keys(issuerUnreachable) as Array<keyof typeof issuerUnreachable>)("issuer unreachable at STS (%s)", async (stsError) => {
    // --- TEST company, agent and AWS role connection, set up through the real service ---
    await instanceSettingsService(db).updateExperimental({ enableAwsConnector: true });
    const [org] = await db.insert(companies).values({
      name: `health-dip TEST ${stsError}`, issuePrefix: `T${randomUUID().slice(0, 5).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: actor.actorId,
    }).returning();
    await db.insert(companyMemberships).values({ companyId: org!.id, principalType: "user", principalId: actor.actorId, status: "active", membershipRole: "admin" });
    const [agent] = await db.insert(agents).values({
      companyId: org!.id, name: "Ops reader (TEST)", role: "engineer", status: "idle",
      adapterType: ADAPTER, adapterConfig: {}, runtimeConfig: {}, permissions: {},
    }).returning();

    let tokens = 0;
    let stsDown = false;
    const session = () => ({ accessKeyId: "ASIAWEB", secretAccessKey: "s", sessionToken: "t", expiration: new Date(Date.now() + 3_600_000) });
    // One AwsMcpClients object = one process's token cache (sharedAwsMcpCredentialMinter keys the cache by it).
    // A restart is a new process with an empty cache, so its first use mints at STS.
    const newProcessAwsClients = () => ({
      assumeRoleWithWebIdentity: vi.fn(async () => { if (stsDown) throw issuerUnreachable[stsError](); return session(); }),
      assumeRole: vi.fn(async () => session()),
      getFederationToken: vi.fn(async () => session()),
      createMcpToken: vi.fn(async () => ({ token: `mcp-${++tokens}`, expiresInSeconds: 3599 })),
    } satisfies AwsMcpClients);
    const send = async (_url: string, init: RequestInit) => {
      const body = JSON.parse(String(init.body));
      if (body.method === "initialize") return Response.json({ id: body.id, jsonrpc: "2.0", result: { protocolVersion: "2025-06-18", capabilities: {} } }, { headers: { "Mcp-Session-Id": "s" } });
      if (body.method === "notifications/initialized") return new Response(null, { status: 202 });
      if (body.method === "tools/list") return Response.json({ id: body.id, jsonrpc: "2.0", result: { tools: [awsTool("aws___call_aws", true), awsTool("aws___run_script", false)] } });
      return Response.json({ id: body.id, jsonrpc: "2.0", result: { content: [{ type: "text", text: "ok" }] } });
    };
    const serviceForProcess = () => toolAccessService(db, {
      deploymentMode: "local_trusted", deploymentExposure: "private",
      remoteHttpEndpointLookup: async () => [{ address: "8.8.8.8", family: 4 as const }], remoteHttpRequest: send, awsMcpClients: newProcessAwsClients(),
    });
    let service = serviceForProcess();
    const roleInput = {
      galleryKey: "aws", connectionMethodKey: "aws-role", connectionName: CONNECTION_NAME,
      configValues: { roleArn: "arn:aws:iam::123456789012:role/paperclip-readonly", endpointRegion: "us-east-1", accessLevel: "read_only" },
    };
    const draft = await service.connectGalleryApp(org!.id, { ...roleInput, configValues: { endpointRegion: "us-east-1", accessLevel: "read_only" }, saveDraft: true }, actor);
    const connected = await service.connectGalleryApp(org!.id, { ...roleInput, resumeConnectionId: draft.connectionId }, actor);
    await service.finishGalleryAppConnection(org!.id, connected.connectionId, {
      enabledCatalogEntryIds: connected.catalog.map((entry) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents",
    }, actor);
    const connectionId = connected.connectionId;
    await db.update(toolConnections).set({ name: CONNECTION_NAME }).where(eq(toolConnections.id, connectionId));
    const [row0] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
    const name = row0!.name;
    const health = async () => (await db.select({ h: toolConnections.healthStatus, m: toolConnections.healthMessage }).from(toolConnections).where(eq(toolConnections.id, connectionId)))[0]!;
    console.log(`[health-dip ${stsError}] connection ${connectionId} "${name}" health=${(await health()).h}`);

    // --- Run A: connection ok, the run has the AWS tools ---
    const a = await runOnce(agent!.id);
    console.log(`[health-dip ${stsError}] run A ${a.run.id}: assigned MCP servers=${a.seen.mcpServers.length}`);
    expect(a.seen.mcpServers).toHaveLength(1);

    // --- The issuer restarts: STS cannot read the issuer's keys; a health check marks the connection ---
    stsDown = true;
    service = serviceForProcess(); // the server restarts: a new process, an empty token cache
    await service.checkHealth(connectionId, actor).catch(() => undefined);
    const dip = await health();
    console.log(`[health-dip ${stsError}] after STS ${stsError}: health=${dip.h} message=${JSON.stringify(dip.m)} classify=${classifyAwsMcpError("role", issuerUnreachable[stsError]()).health}`);
    expect(["error", "degraded"]).toContain(dip.h);

    // --- Run B starts inside the dip ---
    const pinnedB = await resolveNativeRuntimeMcpSnapshot({ db, agent: agent!, runId: randomUUID() });
    const b = await runOnce(agent!.id);
    const told = [connectionId, name, dip.m ?? "<none>"].filter((needle) =>
      b.seen.serialized.includes(needle) || b.log.includes(needle) || b.events.includes(needle));
    const activity = await db.select().from(activityLog).where(eq(activityLog.runId, b.run.id));
    const activityTold = JSON.stringify(activity).includes(connectionId);
    console.log(`[health-dip ${stsError}] run B ${b.run.id}: assigned MCP servers=${b.seen.mcpServers.length}; native snapshot bindingId=${pinnedB.bindingId}; lines naming the connection in config/context/log/events: ${told.length ? told.join(",") : "none"}; activity naming it: ${activityTold}`);
    expect(b.seen.mcpServers).toHaveLength(0); // FAULT: the run has none of the connection's tools
    expect(pinnedB.bindingId).toBeNull(); // the native (Paperclip Runner) path pins "no assigned tools"
    expect(told).toEqual([]); // FAULT: nothing the run is given, nor its log or events, names the connection
    expect(activityTold).toBe(false);

    // A live run that started inside the dip and is still running.
    const [issue] = await db.insert(issues).values({ companyId: org!.id, title: "Read the alarm", status: "in_progress", assigneeAgentId: agent!.id }).returning();
    const [live] = await db.insert(heartbeatRuns).values({
      companyId: org!.id, agentId: agent!.id, issueId: issue!.id, scopeKind: "issue", invocationSource: "assignment", status: "running",
      responsibleUserId: actor.actorId, startedAt: new Date(), contextSnapshot: { issueId: issue!.id },
    }).returning();
    const pinnedLive = await resolveNativeRuntimeMcpSnapshot({ db, agent: agent!, runId: live!.id });

    // --- STS recovers; a health check reads ok ---
    stsDown = false;
    await service.checkHealth(connectionId, actor).catch(() => undefined);
    const after = await health();
    console.log(`[health-dip ${stsError}] recovered: health=${after.h}`);
    expect(after.h).toBe("ok");

    // Inside the live run, connections_search reads health now and says the connection is ready...
    const claims = { sub: agent!.id, company_id: org!.id, run_id: live!.id, responsible_user_id: actor.actorId };
    const intents = connectionIntentService(db);
    const found = await intents.search(claims, "aws");
    const awsResult = found.results.find((item) => item.service === "aws");
    console.log(`[health-dip ${stsError}] live run ${live!.id} pinned in the dip (bindingId=${pinnedLive.bindingId}); connections_search("aws") after recovery: ${JSON.stringify({ state: awsResult?.state, reason: awsResult?.reason, connectionId: awsResult?.connectionId })}`);
    expect(awsResult?.state).toBe("ready");
    // ...but the run pinned inside the dip cannot gain the tools back: the handoff refuses a changed assignment.
    const rehandoff = await buildPaperclipRuntimeMcpServers({ db, agent: agent!, runId: live!.id, expectedAssignmentDigest: pinnedLive.bindingId ? pinnedLive.digest : null });
    console.log(`[health-dip ${stsError}] live run's pinned handoff after recovery: servers=${rehandoff.length}`);
    expect(rehandoff).toHaveLength(0); // FAULT: for the run's whole life
    // What Paperclip already offers: connection_request answers ready, and because the current assignment differs
    // from the run's pin, the Runner tool authority (paperclip-runner-tool-authority.ts, connections branch) queues a
    // continuation with refreshTools. Shown here: the answer and the digest difference that triggers it.
    const requested = await intents.request(claims, "aws");
    const current = await resolveNativeRuntimeMcpSnapshot({ db, agent: agent!, runId: live!.id });
    console.log(`[health-dip ${stsError}] connection_request("aws"): ${JSON.stringify({ state: requested.state, instruction: requested.instruction })}; current bindingId=${current.bindingId}; digest differs from pin: ${current.digest !== pinnedLive.digest}`);
    expect(requested.state).toBe("ready");
    expect(current.digest).not.toBe(pinnedLive.digest);

    // --- The last step, run once: connection_request through the Runner tool authority inside the live
    // run. It answers that a continuation is queued, and the continuation run gets the tools. ---
    await db.insert(authUsers).values({ id: actor.actorId, name: "TEST user", email: `${actor.actorId}@example.test`, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId: org!.id, principalType: "agent", principalId: agent!.id, status: "active", membershipRole: "member" }).onConflictDoNothing();
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issue!.id }).where(eq(heartbeatRuns.id, live!.id));
    await db.update(issues).set({ executionRunId: live!.id }).where(eq(issues.id, issue!.id));
    const heartbeat = heartbeatService(db);
    const authority = new PaperclipRunnerToolAuthority(db, {
      companyId: org!.id, issueId: issue!.id, runId: live!.id, agentId: agent!.id,
      pinnedMcpDigest: pinnedLive.digest,
      enqueueWakeup: (id, options) => heartbeat.wakeup(id, options as Parameters<typeof heartbeat.wakeup>[1]),
    });
    const viaRunner = await authority.execute({ tool: "connection_request", callId: randomUUID(), arguments: { service: "aws" } }) as { state: string; instruction: string };
    const key = `connection-intent:tools:${live!.id}:${current.digest}`;
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, key));
    console.log(`[health-dip ${stsError}] Runner connection_request("aws") in live run ${live!.id}: ${JSON.stringify(viaRunner)}; wakeup request ${wake?.id} status=${wake?.status}`);
    expect(viaRunner.state).toBe("ready");
    expect(viaRunner.instruction).toContain("A continuation with updated tools is queued");
    expect(wake).toBeDefined();
    // The live run yields: it ends and releases the task.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, live!.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issue!.id));
    await heartbeat.resumeQueuedRuns().catch(() => undefined);
    const deadline = Date.now() + 20_000;
    let cont: typeof heartbeatRuns.$inferSelect | undefined;
    while (Date.now() < deadline) {
      [cont] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, wake!.id));
      if (cont && !(["queued", "running"] as string[]).includes(cont.status)) break;
      if (cont?.status === "queued") await heartbeat.resumeQueuedRuns().catch(() => undefined);
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    const seenCont = captured.find((entry) => entry.runId === cont?.id);
    const snap = (cont?.contextSnapshot ?? {}) as Record<string, unknown>;
    console.log(`[health-dip ${stsError}] continuation run ${cont?.id}: status=${cont?.status} refreshTools=${snap.refreshTools} source=${snap.source} assigned MCP servers=${seenCont?.mcpServers.length}`);
    expect(cont?.status).toBe("succeeded");
    expect(snap.refreshTools).toBe(true);
    expect(seenCont?.mcpServers).toHaveLength(1);

    // --- Run C starts after recovery and has the tools again ---
    const c = await runOnce(agent!.id);
    console.log(`[health-dip ${stsError}] run C ${c.run.id}: assigned MCP servers=${c.seen.mcpServers.length}`);
    expect(c.seen.mcpServers).toHaveLength(1);
  }, 120_000);
});
