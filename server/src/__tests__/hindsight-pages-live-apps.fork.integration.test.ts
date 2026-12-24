// Fork: the read-only memory pages on a box, over whole heartbeats of a Pi conversation whose apps are discovered live.
// Real database, tool gateway, heartbeat, native executor and Pages controller; the box and the provider are in memory.
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { and, eq, like, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { z } from "zod";
import { activityLog, agentConfigRevisions, agents, authUsers, companies, companyMemberships, connectionGrants, createDb, environmentLeases, environments,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, toolApplications, toolCatalogEntries, toolConnectionInstalls, toolConnections,
  toolMcpGateways, toolMcpGatewayTokens, toolPolicies, toolProfileBindings, toolProfileEntries, toolProfiles } from "@paperclipai/db";
import type { NativeSession } from "@paperclipai/paperclip-runner";
import { logger } from "../middleware/logger.js";
import * as executionTargets from "../services/environment-execution-target.js";
import { classifyEnvironmentCapabilities, environmentRuntimeService } from "../services/environment-runtime.js";
import { environmentService } from "../services/environments.js";
import * as githubLaunchers from "../services/heartbeat-github-launchers.js";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { LIVE_APP_CONTRACT } from "../services/native-runtime/app-tool-contract.js";
import { getAssignedMcpGateway, registerAssignedMcpGateway } from "../services/native-runtime/assigned-mcp-tools.js";
import { HINDSIGHT_PAGES_LINE, HINDSIGHT_PAGES_LONGEST_WAIT } from "../services/native-runtime/hindsight-pages-controller.js";
import * as controllerRecovery from "../services/native-runtime/native-controller-recovery.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { removeNativeHarnessBackup } from "../services/native-runtime/native-harness-backup-cleanup.js";
import * as workspaceSync from "../services/native-runtime/native-workspace-sync.js";
import * as runtimeContext from "../services/native-runtime/runtime-context.js";
import { completingBackend } from "./helpers/completing-native-backend.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { hindsightPagesBox, SILENT_DETAIL } from "./helpers/hindsight-pages-box.fork.js";
import { shareWork } from "./helpers/shared-work.fork.js";
import { createTestToolGatewayService } from "./helpers/tool-gateway-service-harness.js";

const support = await getEmbeddedPostgresTestSupport();
const PROGRAM = "# in-memory publisher\n";
const TOKEN = /pcgw_[0-9a-f-]{36}\.[A-Za-z0-9_-]+/;

describe.skipIf(!support.supported)("memory pages for an agent whose apps are connected live (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let pageText = "", calls: string[] = [], pageHeld: Promise<void> | undefined, callRefusal: string | undefined;
  // The memory app: the two page tools, and one more tool the pages step has no business with.
  const memory = createServer(async (req, res) => {
    if (req.method !== "POST") return void res.writeHead(405).end();
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    const message = JSON.parse(Buffer.concat(chunks).toString()) as { id?: unknown; method?: string };
    if (callRefusal && message.method === "tools/call") return void res.writeHead(200, { "content-type": "application/json" })
      .end(JSON.stringify({ jsonrpc: "2.0", id: message.id, error: { code: -32000, message: callRefusal } }));
    const mcp = new McpServer({ name: "memory", version: "1" });
    const text = (value: unknown) => ({ content: [{ type: "text" as const, text: JSON.stringify(value) }] });
    mcp.registerTool("get_knowledge_base_tree", { annotations: { readOnlyHint: true } }, () => {
      calls.push("get_knowledge_base_tree");
      return text({ roots: [{ kind: "folder", id: "kf-1", name: "Team", children: [
        { kind: "page", id: "kp-1", name: "Ways of working", timestamp: createHash("sha256").update(pageText).digest("hex") }] }] });
    });
    mcp.registerTool("get_knowledge_page", { annotations: { readOnlyHint: true }, inputSchema: { page_id: z.string() } }, async () => {
      calls.push("get_knowledge_page");
      await pageHeld;
      return text({ markdown: pageText });
    });
    mcp.registerTool("retain", {}, () => (calls.push("retain"), text({ ok: true })));
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    res.on("close", () => void mcp.close());
    await mcp.connect(transport);
    await transport.handleRequest(req, res, message);
  });
  const PAGE_TOOLS = ["get_knowledge_base_tree", "get_knowledge_page"];

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "pages-live-apps-"));
    const file = join(home, "publisher.py");
    await writeFile(file, PROGRAM);
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    vi.stubEnv("PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS", "pages-box");
    vi.stubEnv("PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE", file);
    vi.stubEnv("PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_SHA256", createHash("sha256").update(PROGRAM).digest("hex"));
    temporary = await startEmbeddedPostgresTestDatabase("pages-live-apps-");
    db = createDb(temporary.connectionString);
    await new Promise<void>(resolve => memory.listen(0, "127.0.0.1", resolve));
  }, 120_000);
  afterAll(async () => {
    await new Promise<void>(resolve => memory.close(() => resolve()));
    await db?.$client.end();
    await temporary?.cleanup();
    vi.unstubAllEnvs();
    if (home) await removeNativeHarnessBackup(home); // it holds immutable instruction bundles
  });
  beforeEach(() => { pageText = "We write short."; calls = []; pageHeld = undefined; callRefusal = undefined; });
  const cleanups: Array<() => unknown> = [];
  afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

  let share: Awaited<ReturnType<typeof shareWork>> | undefined;
  const endShare = async () => { const end = share; share = undefined; await end?.(); };
  async function conversation() {
    const userId = randomUUID(), companyId = randomUUID(), agentId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Pages", issuePrefix: `P${companyId.slice(0, 7)}`, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    const [environmentRow] = await db.insert(environments).values({ name: `Box ${companyId}`, driver: "sandbox", config: { provider: "pages-box" } }).returning();
    const environment = (await environmentService(db).getById(environmentRow!.id))!;
    await db.insert(agents).values({ id: agentId, companyId, name: "Reader", role: "engineer", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "fixture/model" }, defaultEnvironmentId: environment.id });
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
    const [issue] = await db.insert(issues).values({ companyId, title: "Talk", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();

    // One connection with the page tools and one more tool; one other connection without any.
    const [application] = await db.insert(toolApplications).values({ companyId, applicationKey: "memory", name: "Memory", type: "mcp_http", status: "active" }).returning();
    const connect = async (name: string, toolNames: string[]) => {
      const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, name, uid: `test/${randomUUID()}`,
        transport: "mcp_remote", authKind: "none", credentialPolicy: "shared", status: "active", enabled: true, healthStatus: "ok",
        config: { url: "https://8.8.8.8/mcp" } }).returning();
      await db.insert(connectionGrants).values({ companyId, connectionId: connection!.id, kind: "organization", credentialSecretRefs: [], status: "active", isDefault: true });
      await db.insert(toolCatalogEntries).values(toolNames.map(toolName => ({ companyId, applicationId: application!.id, connectionId: connection!.id,
        entryKind: "tool" as const, name: toolName, toolName, title: toolName, status: "active" as const, riskLevel: "read" as const, isReadOnly: true,
        versionHash: randomUUID(), schemaHash: randomUUID() })));
      const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: `app:${connection!.id}`, name, defaultAction: "deny", status: "active" }).returning();
      await db.insert(toolProfileEntries).values({ companyId, profileId: profile!.id, selectorType: "connection", effect: "include",
        applicationId: application!.id, connectionId: connection!.id });
      const scope = { companyId, connectionId: connection!.id, targetType: "agent" as const, targetId: agentId };
      return {
        async give() {
          await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: agentId });
          await db.insert(toolConnectionInstalls).values(scope);
        },
        async take() {
          await db.delete(toolProfileBindings).where(eq(toolProfileBindings.profileId, profile!.id));
          await db.delete(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, connection!.id));
        },
      };
    };
    const pages = await connect("Memory", [...PAGE_TOOLS, "retain"]), other = await connect("Notes", ["read_notes"]);
    await connect("Another agent's memory", PAGE_TOOLS); // never given to this agent

    // The Pages step's own gateway calls carry the key it was given: keep it, to look for it everywhere else.
    const gateway = createTestToolGatewayService(db, { remoteHttpRequest: (_url, init) =>
      fetch(`http://127.0.0.1:${(memory.address() as AddressInfo).port}/mcp`, init as RequestInit) });
    const keys = new Set<string>(), offered: string[][] = [];
    const listing = { held: undefined as Promise<void> | undefined, askedAt: 0 };
    const list = gateway.listToolsForNamedGateway;
    gateway.listToolsForNamedGateway = async input => {
      keys.add(input.bearerToken);
      listing.askedAt = performance.now();
      await listing.held;
      const tools = await list(input);
      offered.push(tools.map(tool => tool.upstreamToolName ?? tool.name).sort());
      return tools;
    };
    registerAssignedMcpGateway(db, gateway);

    const box = hindsightPagesBox(PROGRAM);
    // A resumed box is also asked for its Git context: it has none.
    const runner = { execute: async (input: Parameters<typeof box.runner.execute>[0]) => input.args?.some(arg => arg.includes("PAPERCLIP_GIT_CONTEXT_V1"))
      ? { exitCode: 0, stderr: "", timedOut: false, stdout: "\0PAPERCLIP_GIT_CONTEXT_V1\0\0PAPERCLIP_GIT_CONTEXT_END\0" } : box.runner.execute(input) };
    let acquired = 0;
    const place = { boxId: `box-${companyId}` }, acquisition: { restoredFromSnapshotAt?: string; previousProviderLeaseId?: string } = {}, turns = { outlastPages: true };
    const rowPerRun = { on: false }; // each attempt of a run takes that run's lease row again, as for a box that is kept
    const spies = [
      // The provider in memory keeps no Runner state that a kept session could be restored from.
      vi.spyOn(controllerRecovery, "resolveNativeControllerRecovery").mockResolvedValue({ kind: "no_prior_execution" }),
      vi.spyOn(githubLaunchers, "prepareHeartbeatGitHubLaunchers").mockResolvedValue({ env: {}, cleanupLocation: null } as never),
      vi.spyOn(executionTargets, "resolveEnvironmentExecutionTransport").mockResolvedValue(null as never),
      vi.spyOn(executionTargets, "resolveEnvironmentExecutionTarget").mockImplementation(async input => ({
        kind: "remote", transport: "sandbox", providerKey: "pages-box", remoteCwd: "/workspace", environmentId: environment.id, leaseId: input.leaseId,
        sandboxLeaseAcquisition: { outcome: acquired > 1 ? "resumed" : "created", providerLeaseId: place.boxId, ...acquisition }, runner }) as never),
      vi.spyOn(workspaceSync, "readNativeWorkspaceSyncLocalCwd").mockResolvedValue(home),
      vi.spyOn(workspaceSync, "prepareNativeWorkspaceSync").mockResolvedValue(null as never),
    ];
    const runtime = environmentRuntimeService(db, { drivers: [{ driver: "sandbox",
      acquireRunLease: async input => {
        acquired += 1;
        const [own] = rowPerRun.on ? await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, input.heartbeatRunId!)) : [];
        const before = own?.metadata as { hindsightPages?: unknown; handledProcessRestartKey?: string } | undefined;
        return environmentService(db).acquireLease({ companyId, environmentId: environment.id, heartbeatRunId: input.heartbeatRunId!, issueId: issue!.id,
          reusesReusableLeaseId: own?.id, leasePolicy: rowPerRun.on ? "reuse_by_environment" : "ephemeral", provider: "pages-box", providerLeaseId: place.boxId, metadata: { driver: "sandbox", remoteCwd: "/workspace", agentId,
            // What the server carries over when it writes a run's row again for its next attempt; the restore is not in it once handled.
            ...(before?.hindsightPages ? { hindsightPages: before.hindsightPages } : {}),
            ...(before?.handledProcessRestartKey ? { handledProcessRestartKey: before.handledProcessRestartKey } : {}),
            // As a resume that restored the disk writes it: on the row, where it stays.
            ...(acquisition.restoredFromSnapshotAt ? { restoredFromSnapshotAt: acquisition.restoredFromSnapshotAt, sandboxLeaseAcquisition: { outcome: "resumed", ...acquisition } } : {}) } });
      },
      releaseRunLease: async input => environmentService(db).releaseLease(input.lease.id, input.status),
      resolveCapabilities: async () => classifyEnvironmentCapabilities({}),
      realizeWorkspace: async () => ({ cwd: "/workspace" }) }] });
    const logged: unknown[][] = [];
    for (const level of ["debug", "info", "warn", "error"] as const) {
      const spy = vi.spyOn(logger, level).mockImplementation((...args: unknown[]) => void logged.push(args));
      cleanups.push(() => spy.mockRestore());
    }
    const said = (runId: string, message: string) => logged.map(([fields, text]) => text === message
      ? (fields as { hindsightPages: { runId: string } & Record<string, unknown> }).hindsightPages : null).find(fields => fields?.runId === runId);

    const begun: string[] = [];
    let turn: { runId: string; prompt: string; environment: string; begunAt: number; heldAtStart: string[]; looksAtStart: number } | null = null;
    const complete = completingBackend(db);
    const heartbeat = heartbeatService(db, { environmentRuntime: runtime, nativeSessionBackendFactory: (execution, context) => {
      const backend = complete(execution, context), runId = execution.binding.runId;
      const closed = Promise.withResolvers<never>();
      closed.promise.catch(() => {});
      const during = (session: NativeSession): NativeSession => ({ ...session, close: async options => {
        closed.reject(new Error("provider closed"));
        await session.close(options);
      }, interrupt: async () => closed.reject(new Error("provider stopped")), startTurn: async input => {
        turn = { runId, prompt: JSON.stringify(input), environment: JSON.stringify(context?.runnerEnvironment?.() ?? {}),
          begunAt: performance.now(), heldAtStart: box.held(), looksAtStart: looks(box) };
        begun.push(runId);
        await onFirstInput();
        // The turn lasts until the Pages step has said what it did, its background part included, or until it is stopped.
        if (turns.outlastPages) await Promise.race([closed.promise, vi.waitFor(() =>
          expect(said(runId, "hindsight_pages.skipped") ?? said(runId, "hindsight_pages.background")).toBeTruthy(), { timeout: 60_000 })]);
        await onTurn(runId).catch(error => { failed = error; }); // the test fails with it, not the run
        return session.startTurn(input);
      } });
      return { ...backend, openSession: async input => during(await backend.openSession(input)),
        recoverSession: async (...args) => { const recovered = await backend.recoverSession!(...args); return { ...recovered, session: during(recovered.session!) } as never; } };
    } });
    let onTurn: (runId: string) => Promise<void> = async () => {}, failed: unknown;
    let onFirstInput: () => void | Promise<void> = () => {};
    cleanups.push(async () => {
      await heartbeat.drainActiveRunExecutions();
      await closeIdleWarmNativeSessionsForRestart();
      for (const spy of spies) spy.mockRestore();
    });

    // Where several servers share the work, a run is started by the one that takes it from the queue.
    if (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") {
      await endShare(); // one server process has one share: a case with a second agent goes on with that one's
      share = await shareWork(db, temporary.connectionString, heartbeat);
      cleanups.push(endShare);
    }

    /** One message of the conversation starts a run; `say` follows it to its end. */
    const send = async () => {
      const [message] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "Go on." }).returning();
      const run = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user",
        requestedByActorId: userId, manualUserWake: true, payload: { issueId: issue!.id, commentId: message!.id },
        contextSnapshot: { issueId: issue!.id, taskKey: issue!.id, wakeCommentId: message!.id } });
      return run!.id;
    };
    const say = async (check: (runId: string) => Promise<void> = async () => {}, firstInput: typeof onFirstInput = () => {}) => {
      onTurn = check;
      onFirstInput = firstInput;
      failed = undefined;
      const runId = await send();
      await vi.waitFor(() => expect(heartbeat.getTaskDrainStatus().quiescent).toBe(true), { timeout: 90_000 });
      const [settled] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      if (failed) throw failed;
      expect({ status: settled!.status, error: settled!.error }).toEqual({ status: "succeeded", error: null });
      expect(turn?.runId).toBe(runId);
      const { nativeExecutionInput } = settled!.runnerProfileJson as { nativeExecutionInput: { runtimeContext: { mcp: { assignmentSetId: string } } } };
      const { configFreshness } = (settled!.resultJson ?? {}) as { configFreshness?: { session?: unknown } };
      return { run: settled!, freshness: configFreshness?.session, contract: nativeExecutionInput.runtimeContext.mcp.assignmentSetId, ...turn!, receipt: said(runId, "hindsight_pages.receipt"), skipped: said(runId, "hindsight_pages.skipped") };
    };
    return { companyId, agentId, issueId: issue!.id, box, place, acquisition, turns, rowPerRun, listing, pages, other, keys, offered, logged, begun: () => [...begun], lastTurn: () => turn, said, heartbeat, send, say };
  }

  /** How often the server itself looked at the box's folder, past the publisher. */
  const looks = (box: ReturnType<typeof hindsightPagesBox>) => box.commands.filter(command => command.command === "/bin/sh").length;
  /** The longest wait of a start whose box must lose pages, in this test only. */
  const longestWait = (shorter: number) => {
    const { ms } = HINDSIGHT_PAGES_LONGEST_WAIT;
    HINDSIGHT_PAGES_LONGEST_WAIT.ms = shorter;
    cleanups.push(() => { HINDSIGHT_PAGES_LONGEST_WAIT.ms = ms; });
  };
  /** The run's keys for a tool gateway, as the database holds them (hashed). */
  const keysOf = (runId: string) => db.select().from(toolMcpGatewayTokens).where(eq(toolMcpGatewayTokens.subjectId, runId));
  const gatewaysOf = (companyId: string) => db.select().from(toolMcpGateways).where(eq(toolMcpGateways.companyId, companyId));
  /** While the turn still runs, every gateway key of the run is already revoked. */
  const keysEnded = async (runId: string) => {
    await vi.waitFor(async () => {
      const held = await keysOf(runId);
      expect(held.length).toBeGreaterThan(0);
      expect(held.filter(key => key.revokedAt === null)).toEqual([]);
    }, { timeout: 5_000 });
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status).toBe("running");
  };
  /** Conversations saved before live discovery still run with the assigned gateway. */
  const assignedGatewayForm = () => {
    const build = runtimeContext.buildNativeRuntimeContext;
    const spy = vi.spyOn(runtimeContext, "buildNativeRuntimeContext").mockImplementation(input => build({ ...input, appTools: undefined }));
    cleanups.push(() => spy.mockRestore());
    return () => spy.mockRestore();
  };
  /** A server with a public address writes a turn's opening once the session is open; a run that fails there is tried again. */
  const deployedServer = () => {
    vi.stubEnv("PAPERCLIP_PUBLIC_URL", "https://paperclip.example.test");
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "a secret of this test");
    cleanups.push(() => { vi.stubEnv("PAPERCLIP_PUBLIC_URL", undefined); vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", undefined); });
  };
  /** Everything the server wrote about the company's runs and boxes: log lines, run rows, run events and leases. */
  const recordedOf = async (f: { companyId: string; logged: unknown[][] }) => text([f.logged,
    await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)),
    await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.companyId, f.companyId)),
    await db.select().from(environmentLeases).where(eq(environmentLeases.companyId, f.companyId))]);
  const text = (value: unknown) => JSON.stringify(value, (_key, entry) => entry instanceof Error ? `${entry.stack} ${entry.message}` : entry);

  it("publishes the pages of an agent whose live apps hold the page tools", async () => {
    const f = await conversation();
    await f.pages.give();
    await f.other.give();
    const turn = await f.say();
    expect(turn.contract).toBe(LIVE_APP_CONTRACT);
    expect(turn.skipped).toBeUndefined();
    expect(Object.values(f.box.readable() ?? {})).toEqual(["We write short."]);
    expect(turn.receipt).toMatchObject({ unavailable: null, counts_as_7b_success: true });
    expect(turn.prompt).toContain(HINDSIGHT_PAGES_LINE);
  });

  it("gives the step a key for the page tools only, keeps it on the server and ends it with the step", async () => {
    const f = await conversation();
    await f.pages.give();
    await f.other.give();
    const turn = await f.say(keysEnded);
    expect(turn.contract).toBe(LIVE_APP_CONTRACT);
    expect(await keysOf(turn.runId)).toHaveLength(1);
    // Two tools of one connection, each by name: not the connection's other tool, not the other connection.
    expect(f.offered).toEqual([[...PAGE_TOOLS].sort()]);
    const [gateway] = await gatewaysOf(f.companyId);
    const entries = await db.select().from(toolProfileEntries).where(eq(toolProfileEntries.profileId, gateway!.profileId));
    expect(entries.map(entry => [entry.selectorType, entry.effect])).toEqual([["catalog_entry", "include"], ["catalog_entry", "include"]]);
    expect(new Set(calls)).toEqual(new Set(PAGE_TOOLS));

    const [key] = [...f.keys];
    expect(key).toMatch(TOKEN);
    const recorded = {
      box: f.box.commands, opening: turn.prompt, runner: turn.environment, log: f.logged,
      run: await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, turn.runId)),
      events: await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, turn.runId)),
      activity: await db.select().from(activityLog).where(eq(activityLog.companyId, f.companyId)),
      lease: await db.select().from(environmentLeases).where(eq(environmentLeases.companyId, f.companyId)),
      keys: await keysOf(turn.runId), gateway,
    };
    for (const [place, value] of Object.entries(recorded)) {
      expect(text(value).length, place).toBeGreaterThan(2);
      expect(text(value), place).not.toContain(key!.split(".")[1]);
      expect(text(value), place).not.toMatch(TOKEN);
    }
    expect(turn.environment).not.toContain("PAPERCLIP_NATIVE_MCP");
    expect(turn.prompt).not.toContain(gateway!.gatewayPublicId);
    expect(text(f.box.commands)).not.toContain(gateway!.gatewayPublicId);
  });

  it("publishes nothing, and makes no gateway, for live apps without the page tools", async () => {
    const f = await conversation();
    await f.other.give();
    const turn = await f.say();
    expect(turn.contract).toBe(LIVE_APP_CONTRACT);
    expect(turn.skipped).toMatchObject({ skipped: "no_page_tool_pair" });
    expect(turn.receipt).toBeUndefined();
    expect(f.box.held()).toEqual([]);
    expect(turn.prompt).not.toContain(HINDSIGHT_PAGES_LINE);
    expect(await gatewaysOf(f.companyId)).toEqual([]);
    expect(await keysOf(turn.runId)).toEqual([]);
  });

  it("reads only the agent's own pages where a company policy allows every tool", async () => {
    const f = await conversation();
    await f.pages.give();
    await db.insert(toolPolicies).values({ companyId: f.companyId, name: "Allow all", policyType: "allow", priority: 50, selectors: {} });
    const turn = await f.say(keysEnded);
    expect(turn.receipt).toMatchObject({ unavailable: null });
    expect(Object.values(f.box.readable() ?? {})).toEqual(["We write short."]);
    // One tree before the page and one after it: one memory was read, not the other agent's as well.
    expect(calls).toEqual(["get_knowledge_base_tree", "get_knowledge_page", "get_knowledge_base_tree"]);
  });

  it("wipes the pages when the agent lost them between two live runs", async () => {
    const f = await conversation();
    await f.pages.give();
    await f.other.give();
    await f.say();
    expect(f.box.held()).toEqual(["We write short."]);
    await f.pages.take();
    const after = await f.say();
    expect(after.contract).toBe(LIVE_APP_CONTRACT);
    expect(f.box.readable()).toBeNull();
    expect(f.box.held()).toEqual([]);
    expect(after.prompt).not.toContain(HINDSIGHT_PAGES_LINE);
    expect(await keysOf(after.runId)).toEqual([]);
  });

  it.each(["live", "assigned gateway"])("begins no turn with pages the agent lost while the publisher does not answer (first run: %s)", async form => {
    const f = await conversation();
    await f.pages.give();
    const restore = form === "live" ? () => {} : assignedGatewayForm();
    await f.say();
    expect(f.box.held()).toEqual(["We write short."]);
    restore();
    await f.pages.take();
    f.box.silence.of = "publisher";
    const after = await f.say();
    expect(after.contract).toBe(LIVE_APP_CONTRACT);
    expect(after.heldAtStart).toEqual([]);
    expect(f.box.readable()).toBeNull();
    expect(after.prompt).not.toContain(HINDSIGHT_PAGES_LINE);
    // Every later turn on this box asks the same: the publisher never vouches for it again, and its silence says nothing.
    expect((await f.say()).heldAtStart).toEqual([]);
    expect(await recordedOf(f)).not.toContain(SILENT_DETAIL);
  });

  it("brings the pages back to a box once its publisher answers again and the agent may read them", async () => {
    const f = await conversation();
    await f.pages.give();
    await f.say();
    await f.pages.take();
    f.box.silence.of = "publisher";
    await f.say();
    f.box.silence.of = "none";
    await f.pages.give();
    pageText = "We write again.";
    const back = await f.say(keysEnded);
    expect(back.heldAtStart).toEqual([]); // the box is taken into use again behind the turn, so the start waits for nothing
    expect(back.prompt).not.toContain(HINDSIGHT_PAGES_LINE);
    expect(back.receipt).toMatchObject({ unavailable: null, without_line: true });
    expect(Object.values(f.box.readable() ?? {})).toEqual(["We write again."]);
    expect((await f.say()).prompt).toContain(HINDSIGHT_PAGES_LINE);
  });

  describe.each(["before", "after"])("while nothing can take the lost pages off the box (opening written %s the session opens)", when => {
    const waiting = async () => {
      if (when === "after") deployedServer();
      const f = await conversation();
      await f.pages.give();
      const first = await f.say();
      await f.pages.take();
      f.box.silence.of = "folder";
      const runId = await f.send();
      // Asked more than once, and still no turn beside the old pages.
      await vi.waitFor(() => {
        expect(f.begun()).toEqual([first.runId]);
        expect(f.box.commands.filter(command => command.command === "/bin/sh").length).toBeGreaterThan(1);
      }, { timeout: 15_000 });
      expect(f.box.held()).toEqual(["We write short."]);
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]).toMatchObject({ status: "running" });
      expect(f.said(runId, "hindsight_pages.waiting_for_box")).toBeTruthy();
      return { f, first, runId };
    };
    const newSessions = (issueId: string) => db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), like(issueComments.body, "%New session%")));

    it("holds the turn back, and begins it in the same run and conversation once the box answers", async () => {
      const { f, first, runId } = await waiting();
      f.box.silence.of = "publisher";
      await vi.waitFor(async () => expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0])
        .toMatchObject({ status: "succeeded", nativeSessionId: first.run.nativeSessionId }), { timeout: 30_000 });
      expect(f.begun()).toEqual([first.runId, runId]);
      expect(f.box.held()).toEqual([]);
      expect(await newSessions(f.issueId)).toEqual([]);
      expect(await recordedOf(f)).not.toContain(SILENT_DETAIL);
    });

    it("gives the start up after the longest wait, without a turn and without a new conversation", async () => {
      const { f, first, runId } = await waiting();
      const { ms } = HINDSIGHT_PAGES_LONGEST_WAIT;
      cleanups.push(() => { HINDSIGHT_PAGES_LONGEST_WAIT.ms = ms; });
      const events = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "hindsight_pages.waiting_for_box")));
      expect(events.map(event => event.message)).toEqual([expect.stringMatching(/^Waiting for the computer to answer/)]);
      HINDSIGHT_PAGES_LONGEST_WAIT.ms = 1;
      const row = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then(rows => rows[0]!);
      await vi.waitFor(async () => expect((await row()).status).toBe("failed"), { timeout: 30_000 });
      await vi.waitFor(() => expect(f.heartbeat.getTaskDrainStatus().quiescent).toBe(true), { timeout: 30_000 });
      expect(await row()).toMatchObject({ error: expect.stringMatching(/^The sandbox did not answer/), nativeSessionId: first.run.nativeSessionId });
      expect(f.begun()).toEqual([first.runId]);
      expect(f.box.held()).toEqual(["We write short."]);
      if (when === "after") { // a start that ends here is tried again by the server, in the same run
        f.box.silence.of = "publisher";
        await vi.waitFor(async () => {
          await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) })
            .where(and(eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.phase, "retryable_failure")));
          await f.heartbeat.recoverNativeRunsAfterRestart(new Date(), [runId], { trigger: "same_run_retry" });
          expect(await row()).toMatchObject({ status: "succeeded", nativeSessionId: first.run.nativeSessionId });
        }, { timeout: 60_000, interval: 500 });
        expect(f.begun()).toEqual([first.runId, runId]);
        expect(f.box.held()).toEqual([]);
      }
      expect(await newSessions(f.issueId)).toEqual([]);
      expect(await recordedOf(f)).not.toContain(SILENT_DETAIL);
    }, 120_000);

    it("ends the wait when the run is stopped, without a turn and without a new conversation", async () => {
      const { f, first, runId } = await waiting();
      await f.heartbeat.cancelRun(runId);
      await vi.waitFor(async () => expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status).toBe("cancelled"), { timeout: 30_000 });
      await vi.waitFor(() => expect(f.heartbeat.getTaskDrainStatus().quiescent).toBe(true), { timeout: 30_000 });
      expect(f.begun()).toEqual([first.runId]);
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.nativeSessionId).toBe(first.run.nativeSessionId);
      // Nobody asks the box any more.
      const asked = f.box.commands.length;
      await closeIdleWarmNativeSessionsForRestart();
      expect(f.box.commands.length).toBe(asked);
      expect(await newSessions(f.issueId)).toEqual([]);
    });
  });

  describe("a set the server itself takes off the box", () => {
    /** The first run published a set; then its agent loses the page tools, and the publisher answers no more. */
    const lost = async () => {
      const f = await conversation();
      await f.pages.give();
      const first = await f.say();
      await f.pages.take();
      f.box.silence.of = "publisher";
      return { f, first, set: { generation_id: first.receipt!.generation_id, generation_digest: first.receipt!.generation_digest } };
    };
    const noted = (runId: string) => db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
      eq(heartbeatRunEvents.eventType, "hindsight_pages.sets_removed"))).then(events => events.map(event => event.payload));
    const settled = (f: Awaited<ReturnType<typeof conversation>>, runId: string) => vi.waitFor(async () => {
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]).toMatchObject({ status: "succeeded" });
      expect(f.heartbeat.getTaskDrainStatus().quiescent).toBe(true);
    }, { timeout: 30_000 });
    /** Closed to every new reader and still there, and no turn begins beside it. */
    const closedAndKept = async (f: Awaited<ReturnType<typeof conversation>>, first: string) => {
      const asked = looks(f.box);
      await vi.waitFor(() => expect(looks(f.box)).toBeGreaterThan(asked + 1), { timeout: 15_000 });
      expect(f.box.readable()).toBeNull();
      expect(f.box.held()).toEqual(["We write short."]);
      expect(f.begun()).toEqual([first]);
    };

    it("is named by id and digest in a run before it goes, once", async () => {
      const { f, set } = await lost();
      const after = await f.say(), later = await f.say();
      expect([after.heldAtStart, later.heldAtStart]).toEqual([[], []]);
      expect(await noted(after.runId)).toEqual([expect.objectContaining({ box: f.place.boxId, sets: [set], unconfirmed_runs: [] })]);
      expect(await noted(later.runId)).toEqual([]);
    });

    it("is closed, not deleted, while a process still reads it, and the turn waits for that", async () => {
      const { f, first, set } = await lost();
      f.box.read(true);
      const runId = await f.send();
      await closedAndKept(f, first.runId);
      f.box.read(false);
      await settled(f, runId);
      expect(f.lastTurn()).toMatchObject({ runId, heldAtStart: [] });
      expect(await noted(runId)).toEqual([expect.objectContaining({ sets: [set] })]);
    });

    it("is closed, not deleted, until its id and digest are saved, also when the run that read it could not save its receipt", async () => {
      const f = await conversation();
      await f.pages.give();
      const refuse = (type: string) => db.execute(sql.raw(`alter table heartbeat_run_events add constraint fixture_reject_pages_event check (event_type <> '${type}') not valid`));
      const allow = () => db.execute(sql`alter table heartbeat_run_events drop constraint if exists fixture_reject_pages_event`);
      cleanups.push(allow);
      await refuse("hindsight_pages.receipt");
      const first = await f.say();
      await vi.waitFor(async () => expect((await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first.runId)))[0]!.metadata)
        .toMatchObject({ hindsightPages: { unconfirmedRuns: [first.runId] } }), { timeout: 10_000 });
      await allow();
      await refuse("hindsight_pages.sets_removed");
      await f.pages.take();
      const runId = await f.send(); // the publisher answers, but it may not wipe a set without a receipt
      await closedAndKept(f, first.runId);
      expect(await noted(runId)).toEqual([]);
      await allow();
      await settled(f, runId);
      expect(f.lastTurn()).toMatchObject({ runId, heldAtStart: [] });
      expect(await noted(runId)).toEqual([expect.objectContaining({ unconfirmed_runs: [first.runId], sets: [
        { generation_id: first.receipt!.generation_id, generation_digest: first.receipt!.generation_digest, run_id: first.runId }] })]);
    });

    it("is named with the one before it, which the box keeps beside the selected one", async () => {
      const f = await conversation();
      await f.pages.give();
      const first = await f.say();
      pageText = "We write again.";
      await f.say(keysEnded); // stages the new one, and the next run selects it
      const next = await f.say(keysEnded);
      const set = (receipt: typeof first.receipt) => ({ generation_id: receipt!.generation_id, generation_digest: receipt!.generation_digest });
      expect(set(next.receipt)).not.toEqual(set(first.receipt));
      await f.pages.take();
      f.box.silence.of = "publisher";
      const after = await f.say();
      expect(after.heldAtStart).toEqual([]);
      const [event] = await noted(after.runId);
      expect((event as { sets: unknown[] }).sets).toHaveLength(2);
      expect((event as { sets: unknown[] }).sets).toEqual(expect.arrayContaining([set(first.receipt), set(next.receipt)]));
    });

    it("does not come back by a late write of the box's earlier user, also when the server has no publisher", async () => {
      const f = await conversation();
      await f.pages.give();
      await f.say();
      // What the publication sent to the box, in its order. A slow provider can deliver such a command long after it was given up.
      const late = f.box.commands.filter(command => command.args.some(arg => ["stage", "switch"].includes(arg)));
      expect(late).toHaveLength(2);
      await f.pages.take();
      const file = process.env.PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE!, program = (path: string) => vi.stubEnv("PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE", path);
      program("");
      cleanups.push(() => program(file));
      const after = await f.say(async () => {
        for (const command of late) expect(JSON.parse((await f.box.runner.execute(command)).stdout)).toMatchObject({ ok: false, error: "epoch_mismatch" });
        expect(f.box.held()).toEqual([]);
      });
      expect(after.heldAtStart).toEqual([]);
      // The record went along: with the publisher and the page tools back, the box serves the agent's pages again.
      program(file);
      await f.pages.give();
      await f.say(keysEnded);
      expect((await f.say(keysEnded)).prompt).toContain(HINDSIGHT_PAGES_LINE);
      expect(Object.values(f.box.readable() ?? {})).toEqual(["We write short."]);
    });

    it("is only this company's: another company's records and box of the same name stay as they are", async () => {
      const theirs = await conversation();
      await theirs.pages.give();
      await theirs.say();
      const theirRows = () => db.select().from(environmentLeases).where(eq(environmentLeases.companyId, theirs.companyId));
      const before = await theirRows();
      const f = await conversation();
      f.place.boxId = theirs.place.boxId; // a provider's name for a box is not one company's
      await f.pages.give();
      const first = await f.say();
      await f.pages.take();
      f.box.silence.of = "publisher";
      f.box.read(true);
      const runId = await f.send();
      await closedAndKept(f, first.runId);
      f.box.read(false);
      await settled(f, runId);
      expect(f.box.held()).toEqual([]);
      expect(await noted(runId)).toEqual([expect.objectContaining({ sets: [expect.objectContaining({ generation_id: first.receipt!.generation_id })] })]);
      expect(await theirRows()).toEqual(before);
      expect(Object.values(theirs.box.readable() ?? {})).toEqual(["We write short."]);
      expect(looks(theirs.box)).toBe(0);
    });
  });

  it("replaces the pages a kept box holds from before live discovery, and follows the source from there", async () => {
    const f = await conversation();
    await f.pages.give();
    const restore = assignedGatewayForm();
    const before = await f.say();
    expect(before.contract).toMatch(/^sha256:/);
    expect(Object.values(f.box.readable() ?? {})).toEqual(["We write short."]);
    restore();

    pageText = "We write shorter.";
    const live = await f.say();
    expect(live.contract).toBe(LIVE_APP_CONTRACT);
    expect(f.box.held()).toEqual(["We write shorter."]);
    expect(live.prompt).toContain(HINDSIGHT_PAGES_LINE);

    // A valid generation never waits on the source: a run reads the newest one staged beside the run before it.
    pageText = "We hardly write.";
    const kept = await f.say(keysEnded), next = await f.say(keysEnded);
    expect([kept.run.nativeSessionId, next.run.nativeSessionId]).toEqual([live.run.nativeSessionId, live.run.nativeSessionId]);
    expect(Object.values(f.box.readable() ?? {})).toEqual(["We hardly write."]);
    expect(await gatewaysOf(f.companyId)).toHaveLength(2); // the assigned one from before, and one kept for the step
  });

  it("leaves the assigned gateway's form as it was", async () => {
    const f = await conversation();
    await f.pages.give();
    assignedGatewayForm();
    const turn = await f.say();
    expect(turn.contract).toMatch(/^sha256:/);
    expect(Object.values(f.box.readable() ?? {})).toEqual(["We write short."]);
    expect(turn.prompt).toContain(HINDSIGHT_PAGES_LINE);
    // One gateway and one key: the agent's own, with every assigned tool.
    expect(turn.environment).toContain("PAPERCLIP_NATIVE_MCP_TOKEN");
    expect(f.offered[0]).toEqual(expect.arrayContaining([...PAGE_TOOLS, "retain"]));
    expect(await gatewaysOf(f.companyId)).toHaveLength(1);
    expect(await keysOf(turn.runId)).toHaveLength(1);
  });

  it("says so, and keeps no old pages, when the step's gateway cannot be opened", async () => {
    const f = await conversation();
    await f.pages.give();
    const restore = assignedGatewayForm();
    await f.say();
    expect(f.box.held()).toEqual(["We write short."]);
    restore();
    await db.execute(sql`alter table tool_profile_entries add constraint fixture_reject_new_profile_entries check (false) not valid`);
    cleanups.push(() => db.execute(sql`alter table tool_profile_entries drop constraint if exists fixture_reject_new_profile_entries`));
    const turn = await f.say();
    expect(turn.receipt).toMatchObject({ published: null, unavailable: "gateway_unavailable" });
    expect(f.said(turn.runId, "hindsight_pages.gateway_not_opened")).toEqual({ runId: turn.runId, reason: "23514" }); // the kind, never the message
    expect(turn.prompt).not.toContain(HINDSIGHT_PAGES_LINE);
    expect(f.box.held()).toEqual([]);
  });

  it("lets the first input go within 3 seconds when the listing hangs, behind the guard alone", async () => {
    const f = await conversation();
    await f.pages.give();
    await f.say();
    expect(f.box.held()).toEqual(["We write short."]);
    const answer = Promise.withResolvers<void>();
    cleanups.push(() => answer.resolve());
    f.listing.held = answer.promise;
    pageText = "We write shorter.";
    // The listing answers only once the turn has begun.
    const turn = await f.say(keysEnded, () => answer.resolve());
    expect(turn.begunAt - f.listing.askedAt).toBeLessThan(3_000);
    expect(turn.prompt).not.toContain(HINDSIGHT_PAGES_LINE);
    expect(turn.heldAtStart).toEqual([]); // whose pages the box held was not known in time
    // The publication went on behind the turn, and the next run points at the pages again.
    expect(turn.receipt).toMatchObject({ unavailable: null, without_line: true });
    expect(Object.values(f.box.readable() ?? {})).toEqual(["We write shorter."]);
    f.listing.held = undefined;
    expect((await f.say()).prompt).toContain(HINDSIGHT_PAGES_LINE);
  });

  describe("one limit for the whole step before the first input", () => {
    describe.each(["with page tools", "without page tools"])("a fresh agent %s, whose box never had pages", form => {
      const fresh = async () => {
        const f = await conversation();
        await (form === "with page tools" ? f.pages : f.other).give();
        longestWait(5_000);
        f.box.silence.of = "folder";
        return f;
      };
      const wentAhead = async (f: Awaited<ReturnType<typeof fresh>>, runId: string) => {
        expect(f.said(runId, "hindsight_pages.start_without_pages")).toEqual({ runId, box: f.place.boxId, waited_for: "box" });
        expect(f.said(runId, "hindsight_pages.waiting_for_box")).toBeUndefined();
        await vi.waitFor(async () => expect((await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId),
          eq(heartbeatRunEvents.eventType, "hindsight_pages.start_without_pages")))).map(event => event.message))
          .toEqual(["The turn began without memory pages: they were not ready in time"]), { timeout: 5_000 });
        expect(await recordedOf(f)).not.toContain(SILENT_DETAIL);
      };

      it("begins within 3 seconds, on every turn, when the box refuses every command", async () => {
        const f = await fresh();
        for (let round = 0; round < 2; round += 1) {
          const asked = f.box.askedAt.length;
          const turn = await f.say();
          expect(turn.begunAt - f.box.askedAt[asked]!).toBeLessThan(3_000);
          expect(turn.prompt).not.toContain(HINDSIGHT_PAGES_LINE);
          await wentAhead(f, turn.runId);
        }
      });

      it("begins within 3 seconds when the box gives no reply at all, and goes on once it does", async () => {
        const f = await fresh();
        const reply = Promise.withResolvers<void>();
        f.box.silence.held = reply.promise;
        cleanups.push(() => reply.resolve());
        const runId = await f.send();
        await vi.waitFor(() => expect(f.begun()).toEqual([runId]), { timeout: 10_000 });
        expect(performance.now() - f.box.askedAt[0]!).toBeLessThan(3_500);
        await wentAhead(f, runId);
        reply.resolve();
        await vi.waitFor(async () => expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]).toMatchObject({ status: "succeeded" }), { timeout: 30_000 });
        if (form === "with page tools") { // the publication went on behind the turn, and the next run points at it
          expect(f.said(runId, "hindsight_pages.receipt")).toMatchObject({ unavailable: null, without_line: true });
          expect(Object.values(f.box.readable() ?? {})).toEqual(["We write short."]);
          expect((await f.say()).prompt).toContain(HINDSIGHT_PAGES_LINE);
        }
      });

      it("does not wait for a third look at the folder", async () => {
        const f = await fresh();
        f.box.silence.looks = 2;
        const turn = await f.say();
        expect(turn.looksAtStart).toBeLessThan(3);
        await wentAhead(f, turn.runId);
      });
    });

    it("counts the search for the tools and the box together", async () => {
      const f = await conversation();
      await f.pages.give();
      longestWait(5_000);
      f.box.silence.of = "folder";
      const answer = Promise.withResolvers<void>();
      cleanups.push(() => answer.resolve());
      f.listing.held = answer.promise;
      const turn = await f.say(async () => {}, () => answer.resolve());
      expect(turn.begunAt - f.listing.askedAt).toBeLessThan(3_000);
      expect(f.said(turn.runId, "hindsight_pages.start_without_pages")).toMatchObject({ waited_for: "tools" });
    });

    it("keeps the pages, and points at them, on a silent box whose agent may still read them", async () => {
      const f = await conversation();
      await f.pages.give();
      await f.say();
      f.box.silence.of = "folder";
      const turn = await f.say();
      expect(turn.heldAtStart).toEqual(["We write short."]);
      expect(turn.prompt).toContain(HINDSIGHT_PAGES_LINE);
      expect(f.said(turn.runId, "hindsight_pages.start_without_pages")).toBeUndefined();
    });

    it("does not wait for a silent box to put away old pages the agent may still read", async () => {
      const f = await conversation();
      await f.pages.give();
      await f.say();
      await db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{hindsightPages,accepted,validUntil}', '1')` })
        .where(eq(environmentLeases.companyId, f.companyId));
      longestWait(5_000);
      f.box.silence.of = "folder";
      const turn = await f.say();
      expect(turn.prompt).not.toContain(HINDSIGHT_PAGES_LINE);
      expect(f.said(turn.runId, "hindsight_pages.start_without_pages")).toMatchObject({ waited_for: "box" });
    });

    it("waits past the limit while the box may hold pages the agent lost", async () => {
      const f = await conversation();
      await f.pages.give();
      await f.say();
      await f.pages.take();
      Object.assign(f.box.silence, { of: "folder", looks: 2 }); // the third look comes after the limit
      const turn = await f.say();
      expect(turn.looksAtStart).toBe(3);
      expect(turn.heldAtStart).toEqual([]);
      expect(f.said(turn.runId, "hindsight_pages.waiting_for_box")).toBeTruthy();
      expect(f.said(turn.runId, "hindsight_pages.start_without_pages")).toBeUndefined();
      // Its record is of a wipe that failed: what the box held before is not forgotten with it.
      Object.assign(f.box.silence, { looks: 2 });
      expect((await f.say()).looksAtStart).toBe(6);
    });

    it("waits past the limit while an earlier run may still bring pages onto the box that the agent lost", async () => {
      const f = await conversation();
      await f.pages.give();
      const answer = Promise.withResolvers<void>();
      pageHeld = answer.promise;
      cleanups.push(() => answer.resolve());
      f.turns.outlastPages = false; // the first run ends while its pages are still being read: no record names any yet
      await f.say();
      await vi.waitFor(() => expect(calls).toContain("get_knowledge_page"), { timeout: 5_000 });
      await f.pages.take();
      Object.assign(f.box.silence, { of: "folder", looks: 2 });
      const turn = await f.say();
      expect(turn.looksAtStart).toBe(3);
      expect(turn.heldAtStart).toEqual([]);
    });

    it("waits past the limit on a box restored from a time when it held pages the agent lost, also when they were wiped since", async () => {
      const f = await conversation();
      await f.pages.give();
      await f.say();
      const before = f.box.disk();
      await f.pages.take();
      await f.say();
      expect(f.box.held()).toEqual([]); // proven empty: by the records alone it would not have to be asked
      f.box.putBack(before);
      f.acquisition.restoredFromSnapshotAt = new Date().toISOString();
      Object.assign(f.box.silence, { of: "folder", looks: 2 });
      const turn = await f.say();
      expect(turn.looksAtStart).toBe(3);
      expect(turn.heldAtStart).toEqual([]);
    });

    it.each([
      "the publisher does not answer",
      "the publisher is not there",
      "the agent loses the pages only in between",
      "no record can be saved during the first",
    ])("waits on the second start too on a new box restored from one that held pages, when %s", async how => {
      const f = await conversation();
      await f.pages.give();
      const first = await f.say();
      if (how !== "the agent loses the pages only in between") await f.pages.take();
      // Another box now, with the disk of the one before, on a server that starts a failed run again.
      deployedServer();
      Object.assign(f.acquisition, { restoredFromSnapshotAt: new Date().toISOString(), previousProviderLeaseId: f.place.boxId });
      f.place.boxId = `${f.place.boxId}-restored`;
      f.box.silence.of = "folder";
      if (how === "the publisher is not there") {
        const file = process.env.PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE!;
        vi.stubEnv("PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE", "");
        cleanups.push(() => vi.stubEnv("PAPERCLIP_HINDSIGHT_PAGES_PROGRAM_FILE", file));
      }
      // For an agent that may still read these pages the first start would go ahead at the limit: it ends before that.
      const early = how === "the agent loses the pages only in between";
      if (early) longestWait(1);
      const unsaved = () => db.execute(sql`alter table environment_leases drop constraint if exists fixture_reject_pages_record`);
      if (how === "no record can be saved during the first") {
        await db.execute(sql`alter table environment_leases add constraint fixture_reject_pages_record check (not (metadata ? 'hindsightPages')) not valid`);
        cleanups.push(unsaved);
      }
      const runId = await f.send();
      const row = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then(rows => rows[0]!);
      const attempt = () => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).then(rows => rows[0]);
      await vi.waitFor(() => expect(looks(f.box)).toBe(early ? 1 : 3), { timeout: 15_000 });
      expect(f.begun()).toEqual([first.runId]);
      longestWait(1);
      await vi.waitFor(async () => expect((await attempt())?.phase).toBe("retryable_failure"), { timeout: 15_000 });
      await vi.waitFor(() => expect(f.heartbeat.getTaskDrainStatus().quiescent).toBe(true), { timeout: 30_000 });
      // The server starts it again, and the restart counts as handled: this acquisition names it no more.
      longestWait(60_000);
      delete f.acquisition.restoredFromSnapshotAt;
      delete f.acquisition.previousProviderLeaseId;
      await unsaved();
      if (early) await f.pages.take();
      const before = looks(f.box);
      f.box.silence.looks = 2;
      await vi.waitFor(async () => {
        await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) })
          .where(and(eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.phase, "retryable_failure")));
        await f.heartbeat.recoverNativeRunsAfterRestart(new Date(), [runId], { trigger: "same_run_retry" });
        expect((await row()).status).toBe("succeeded");
      }, { timeout: 60_000, interval: 500 });
      expect(f.begun()).toEqual([first.runId, runId]);
      expect(f.lastTurn()!.heldAtStart).toEqual([]);
      expect(f.lastTurn()!.looksAtStart - before).toBe(3);
    }, 120_000);

    it.each(["proven empty before", "whose wipe had failed before"])("waits on a later attempt of the same run, whose lease row names the restore no more, on a box %s", async how => {
      const f = await conversation();
      await f.pages.give();
      await f.say();
      const old = f.box.disk();
      await f.pages.take();
      await f.say();
      expect(f.box.held()).toEqual([]);
      if (how === "whose wipe had failed before") {
        await f.pages.give();
        f.box.silence.of = "publisher"; // the server's own command answers for the empty box, and its record stays one of a failed wipe
        await f.say();
        await f.pages.take();
      }
      const before = f.begun();
      deployedServer();
      f.rowPerRun.on = true;
      f.box.putBack(old);
      f.acquisition.restoredFromSnapshotAt = new Date().toISOString();
      f.box.silence.of = "folder";
      const asked = looks(f.box);
      const runId = await f.send();
      await vi.waitFor(() => expect(looks(f.box)).toBeGreaterThan(asked), { timeout: 15_000 });
      longestWait(1);
      await vi.waitFor(async () => expect((await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]?.phase).toBe("retryable_failure"), { timeout: 15_000 });
      await vi.waitFor(() => expect(f.heartbeat.getTaskDrainStatus().quiescent).toBe(true), { timeout: 30_000 });
      expect(f.begun()).toEqual(before);
      longestWait(60_000);
      delete f.acquisition.restoredFromSnapshotAt;
      const looked = looks(f.box);
      f.box.silence.looks = 2;
      await vi.waitFor(async () => {
        await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) })
          .where(and(eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.phase, "retryable_failure")));
        await f.heartbeat.recoverNativeRunsAfterRestart(new Date(), [runId], { trigger: "same_run_retry" });
        expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status).toBe("succeeded");
      }, { timeout: 60_000, interval: 500 });
      const rows = await db.select().from(environmentLeases).where(eq(environmentLeases.companyId, f.companyId));
      expect(rows.filter(row => row.heartbeatRunId === runId)).toHaveLength(1);
      expect(text(rows)).not.toContain("restoredFromSnapshotAt"); // no row names it any more
      expect(f.begun()).toEqual([...before, runId]);
      expect(f.lastTurn()!.heldAtStart).toEqual([]);
      expect(f.lastTurn()!.looksAtStart - looked).toBe(3);
    }, 120_000);

    it.each(["over the record of the pages", "after an epoch no record had"])("waits on a box whose failed wipe an earlier build recorded %s, without whose pages it may hold", async how => {
      const f = await conversation();
      await f.pages.give();
      const first = await f.say();
      await f.pages.take();
      const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first.runId));
      const { epoch, box, lease8, rev, owner } = (row!.metadata as { hindsightPages: { epoch: number; box: string; lease8: string; rev: number; owner: object } }).hindsightPages;
      const known = how === "over the record of the pages";
      await db.update(environmentLeases).set({ metadata: { ...row!.metadata as object, hindsightPages: { // every field that build wrote
        schema: 1, box, epoch: epoch + 1, owner: { ...owner, scope: "none" }, lease8, rev: known ? rev + 1 : 1, accepted: null, previous: null, pending: null,
        nextN: 1, isolated: known ? "retire:no_reply:Error" : "retire:no_reply:ETIMEDOUT", unconfirmedRuns: [] } } }).where(eq(environmentLeases.id, row!.id));
      Object.assign(f.box.silence, { of: "folder", looks: 2 });
      const turn = await f.say();
      expect(turn.looksAtStart).toBe(3);
      expect(turn.heldAtStart).toEqual([]);
      expect(f.said(turn.runId, "hindsight_pages.waiting_for_box")).toBeTruthy();
    });

    it.each(["with page tools", "without page tools"])("waits past the limit on a restored box of which nothing is recorded, when no row names the source of its disk (agent %s)", async form => {
      const other = await conversation();
      await other.pages.give();
      await other.say();
      const f = await conversation();
      await (form === "with page tools" ? f.pages : f.other).give();
      f.box.putBack(other.box.disk());
      f.acquisition.restoredFromSnapshotAt = new Date().toISOString();
      Object.assign(f.box.silence, { of: "folder", looks: 2 });
      const turn = await f.say();
      expect(turn.heldAtStart).toEqual([]);
      expect(turn.looksAtStart).toBe(3);
      expect(f.said(turn.runId, "hindsight_pages.waiting_for_box")).toBeTruthy();
    });

    it("does not wait on a restored box for pages that are the agent's own", async () => {
      const f = await conversation();
      await f.pages.give();
      await f.say();
      Object.assign(f.acquisition, { restoredFromSnapshotAt: new Date().toISOString(), previousProviderLeaseId: f.place.boxId });
      f.place.boxId = `${f.place.boxId}-restored`;
      longestWait(5_000);
      f.box.silence.of = "folder";
      const turn = await f.say();
      expect(f.said(turn.runId, "hindsight_pages.start_without_pages")).toMatchObject({ waited_for: "box" });
      expect(turn.prompt).not.toContain(HINDSIGHT_PAGES_LINE);
    });

    it("does not wait any more once a wipe came after the restore", async () => {
      const f = await conversation();
      await f.pages.give();
      await f.say();
      const before = f.box.disk();
      f.box.putBack(before);
      f.acquisition.restoredFromSnapshotAt = new Date().toISOString(); // the provider names it on every later resume as well
      await f.pages.take();
      expect((await f.say()).heldAtStart).toEqual([]);
      await f.pages.give();
      longestWait(5_000);
      f.box.silence.of = "folder";
      const turn = await f.say();
      expect(f.said(turn.runId, "hindsight_pages.start_without_pages")).toMatchObject({ waited_for: "box" });
    });

    it("waits past the limit on a box that named an epoch no record has, and then fell silent", async () => {
      const other = await conversation();
      await other.pages.give();
      await other.say();
      const f = await conversation();
      await f.other.give();
      f.box.putBack(other.box.disk());
      Object.assign(f.box.silence, { of: "folder", answers: 1, looks: 2 });
      const turn = await f.say();
      expect(turn.looksAtStart).toBe(3);
      expect(turn.heldAtStart).toEqual([]);
    });
  });

  it("keeps the conversation when the grant of the page tools changes between its runs", async () => {
    const f = await conversation();
    await f.other.give();
    await f.pages.give();
    const settings = async () => ({
      agent: await db.select({ config: agents.adapterConfig, runtime: agents.runtimeConfig }).from(agents).where(eq(agents.id, f.agentId)),
      revisions: await db.select().from(agentConfigRevisions).where(eq(agentConfigRevisions.agentId, f.agentId)),
    });
    const notices = () => db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId), like(issueComments.body, "%New session%")));
    const first = await f.say(), before = await settings(), noticesBefore = await notices();
    await f.pages.take();
    const without = await f.say();
    await f.pages.give();
    const again = await f.say();
    expect(first.run.nativeSessionId).toBeTruthy();
    expect([without.run.nativeSessionId, again.run.nativeSessionId]).toEqual([first.run.nativeSessionId, first.run.nativeSessionId]);
    expect([first, without, again].map(turn => Object.values(turn.receipt ?? {}).length > 0)).toEqual([true, false, true]); // published, nothing, published
    expect(await notices()).toEqual(noticesBefore);
    for (const turn of [without, again]) expect(turn.freshness).toMatchObject({ reset: false, changedCategories: [] });
    // The step's profile and gateway were made in the first run; they are no setting of the agent.
    expect(await gatewaysOf(f.companyId)).toHaveLength(1);
    expect(await settings()).toEqual(before);
  });

  it.each(["page tool", "publisher"])("puts no free text of a failing %s into the log or the run's events", async which => {
    const f = await conversation();
    await f.pages.give();
    if (which === "page tool") callRefusal = `upstream said: ${SILENT_DETAIL}`;
    else Object.assign(f.box.silence, { of: "publisher", says: `cannot retire: ${SILENT_DETAIL}` });
    const turn = await f.say();
    expect(turn.receipt).toMatchObject({ published: null, unavailable: which === "page tool" ? expect.stringMatching(/^source:[A-Za-z0-9_.-]+$/) : "retire_unverified:publisher_error" });
    expect(await recordedOf(f)).not.toContain(SILENT_DETAIL);
  });

  it("ends the step's key when the step fails", async () => {
    const f = await conversation();
    await f.pages.give();
    pageText = ""; // an empty page is never published
    const turn = await f.say(keysEnded);
    expect(turn.receipt).toMatchObject({ published: null, unavailable: "source:page_unreadable" });
    expect(f.box.readable()).toBeNull();
    expect(await keysOf(turn.runId)).toHaveLength(1);
  });

  it("ends the step's key when the run is stopped in the middle of the step", async () => {
    const f = await conversation();
    await f.pages.give();
    const answer = Promise.withResolvers<void>();
    pageHeld = answer.promise;
    cleanups.push(() => answer.resolve());
    const runId = await f.send();
    await vi.waitFor(() => expect(calls).toContain("get_knowledge_page"), { timeout: 20_000 });
    expect((await keysOf(runId)).map(key => key.revokedAt)).toEqual([null]);
    await f.heartbeat.cancelRun(runId);
    // The page read is still in flight: the key does not wait for it.
    await vi.waitFor(async () => expect((await keysOf(runId)).map(key => key.revokedAt)).toEqual([expect.any(Date)]), { timeout: 20_000 });
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status).toBe("cancelled");
    const [key] = [...f.keys], [gateway] = await gatewaysOf(f.companyId);
    await expect(getAssignedMcpGateway(db).listToolsForNamedGateway({ gatewayPublicId: gateway!.gatewayPublicId, bearerToken: key! })).rejects.toThrow();
    answer.resolve();
    await vi.waitFor(() => expect(f.heartbeat.getTaskDrainStatus().quiescent).toBe(true), { timeout: 30_000 });
    expect(f.box.readable()).toBeNull();
  });

  it("ends the step's key after the listing when nothing will be published through it", async () => {
    const f = await conversation();
    await f.pages.give();
    await db.update(agents).set({ adapterConfig: { provider: "codex", model: "fixture/model" } }).where(eq(agents.id, f.agentId));
    const turn = await f.say(keysEnded);
    expect(turn.skipped).toMatchObject({ skipped: "provider_kind" });
    expect(f.offered).toEqual([[...PAGE_TOOLS].sort()]);
    expect(calls).toEqual([]); // listed, and nothing read
    expect(await keysOf(turn.runId)).toHaveLength(1);
  });

  it("ends the step's key with the run when the step could not end it, and logs the kind of that failure only", async () => {
    const f = await conversation();
    await f.pages.give();
    await db.execute(sql`alter table tool_mcp_gateway_tokens add constraint fixture_reject_revocation check (revoked_at is null) not valid`);
    const restore = () => db.execute(sql`alter table tool_mcp_gateway_tokens drop constraint if exists fixture_reject_revocation`);
    cleanups.push(restore);
    const turn = await f.say(async runId => {
      await vi.waitFor(() => expect(f.said(runId, "hindsight_pages.gateway_close_failed")).toEqual({ runId, reason: "23514" }), { timeout: 5_000 });
      expect((await keysOf(runId)).map(key => key.revokedAt)).toEqual([null]);
      await restore();
    });
    expect(turn.receipt).toMatchObject({ unavailable: null });
    expect((await keysOf(turn.runId)).map(key => key.revokedAt)).toEqual([expect.any(Date)]);
  });

  it("ends the step's key as it comes when it opens after the step gave up on it", async () => {
    const f = await conversation();
    await f.pages.give();
    // Another transaction holds the table of the keys, so the opening waits for it.
    const locked = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const holding = db.transaction(async tx => {
      await tx.execute(sql`lock table tool_mcp_gateway_tokens in share mode`);
      locked.resolve();
      await release.promise;
    });
    cleanups.push(async () => { release.resolve(); await holding; });
    await locked.promise;
    const turn = await f.say(async runId => {
      const none = await keysOf(runId);
      release.resolve();
      expect(none).toEqual([]);
      await keysEnded(runId);
      expect(f.said(runId, "hindsight_pages.gateway_not_opened")).toEqual({ runId, reason: "gateway_timeout" });
    });
    expect(turn.prompt).not.toContain(HINDSIGHT_PAGES_LINE);
    expect(turn.receipt).toMatchObject({ published: null, unavailable: "gateway_unavailable" });
    expect(f.offered).toEqual([]);
    expect(await keysOf(turn.runId)).toHaveLength(1);
  }, 120_000);

  it("opens nothing on a box whose provider carries no pages", async () => {
    vi.stubEnv("PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS", "another-box");
    cleanups.push(() => vi.stubEnv("PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS", "pages-box"));
    const f = await conversation();
    await f.pages.give();
    const turn = await f.say();
    expect(turn.skipped).toMatchObject({ skipped: "provider_not_enabled" });
    expect(await gatewaysOf(f.companyId)).toEqual([]);
    expect(await keysOf(turn.runId)).toEqual([]);
  });
});
