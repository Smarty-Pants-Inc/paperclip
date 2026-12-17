import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { agents, companies, connectionGrants, createDb, heartbeatRuns, issues, toolApplications, toolCatalogEntries,
  toolConnections, toolInvocations, toolProfileBindings, toolProfiles } from "@paperclipai/db";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { unresolvedRecoveryToolInvocation } from "../services/recovery-effect-receipts.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * A run may not repeat a mutation whose earlier outcome is unknown: the earlier
 * call may already have applied. That fence holds only for calls whose outcome
 * is truly unknown, in the runs this run continues. A call the provider refused
 * outright applied nothing, a run that does not continue the earlier one is not
 * its retry, and a review's begin step is a repeatable preflight.
 */
suite("the recovery fence on a repeated tool call", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-recovery-effect-fence-");
    db = createDb(temporary.connectionString);
  }, 60_000);

  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  /** A task an agent works through a tool connection. */
  async function task() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Fence", issuePrefix: `FN${companyId.slice(0, 4)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship it", status: "in_progress", assigneeAgentId: agentId });
    const [application] = await db.insert(toolApplications).values({ companyId, applicationKey: `app-${randomUUID().slice(0, 8)}`,
      name: "Tools", type: "mcp_http", status: "active" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id,
      name: "Connection", uid: `test/${randomUUID()}`, transport: "mcp_remote", status: "active", enabled: true,
      healthStatus: "ok", config: {}, transportConfig: {}, credentialRefs: [], credentialSecretRefs: [] }).returning();
    let minute = 60;
    /** A run on the task, each later than the one before; `retryOf` makes it continue that run. */
    const run = async (status: string, retryOf: string | null = null) => {
      const [row] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status,
        retryOfRunId: retryOf, contextSnapshot: { issueId }, createdAt: new Date(Date.now() - (minute -= 1) * 60_000),
        ...(status === "running" ? {} : { finishedAt: new Date() }) }).returning();
      return row!.id;
    };
    /** A non-read call the run made, and how it ended. */
    const call = async (runId: string, toolName: string, status: string, refusedStatus?: number) => {
      const [row] = await db.insert(toolInvocations).values({ companyId, issueId, runId, agentId,
        connectionId: connection!.id, toolName, riskLevel: "write", status, startedAt: new Date(),
        ...(refusedStatus ? { resultSummary: { summary: "The provider refused the call.", errorStatus: refusedStatus } as never } : {}),
      }).returning();
      return row!.id;
    };
    const fenced = (runId: string, toolName: string, tool: { providerType?: string; upstreamToolName?: string } = {}) =>
      unresolvedRecoveryToolInvocation(db, { companyId, issueId, runId, connectionId: connection!.id, toolName,
        risk: "write", ...tool });
    return { companyId, agentId, issueId, application: application!, connection: connection!, run, call, fenced };
  }

  it("lets a successor run begin a review after an earlier run's begin was refused as superseded", async () => {
    const { run, call, fenced } = await task();
    const earlier = await run("failed");
    // The review owner stopped it; the gateway kept no status for it.
    await call(earlier, "github-bot.reviews:begin_review", "failed");
    const successor = await run("running", earlier);
    expect(await fenced(successor, "github-bot.reviews:begin_review",
      { providerType: "paperclip_github_chat", upstreamToolName: "begin_review" })).toBeNull();
  }, 60_000);

  it("does not fence a new run with a call of a run it does not continue", async () => {
    const { run, call, fenced } = await task();
    const unrelated = await run("failed");
    await call(unrelated, "aws:run_script", "failed");
    // The new run continues a different earlier run, not the one with the refused call.
    const other = await run("failed");
    const next = await run("running", other);
    expect(await fenced(next, "aws:run_script")).toBeNull();
  }, 60_000);

  it("does not fence a retry over a call the provider refused outright, but still fences one it may have applied", async () => {
    const { run, call, fenced } = await task();
    const source = await run("failed");
    await call(source, "aws:run_script", "failed", 422);
    const retry = await run("running", source);
    expect(await fenced(retry, "aws:run_script"), "a definitive refusal applied nothing").toBeNull();
    for (const status of [408, 425, 429]) {
      const again = await run("failed");
      const id = await call(again, `aws:retryable_${status}`, "failed", status);
      expect(await fenced(await run("running", again), `aws:retryable_${status}`), `HTTP ${status} may be retried`).toBe(id);
    }
  }, 60_000);

  it("still fences a retry over a call whose outcome is unknown", async () => {
    const { run, call, fenced } = await task();
    for (const status of ["executing", "timed_out", "failed"]) {
      const source = await run("failed");
      const id = await call(source, `aws:unknown_${status}`, status);
      expect(await fenced(await run("running", source), `aws:unknown_${status}`), status).toBe(id);
    }
  }, 60_000);

  it("records a call the gateway refused outright, so a retry of its run is not fenced", async () => {
    const { companyId, agentId, issueId, application, connection, run, fenced } = await task();
    // The connection points at a link-local address: the gateway refuses the call before any request leaves.
    await db.update(toolConnections).set({ config: { url: "http://169.254.169.254/mcp" },
      transportConfig: { url: "http://169.254.169.254/mcp" } }).where(eq(toolConnections.id, connection.id));
    await db.insert(connectionGrants).values({ companyId, connectionId: connection.id, kind: "organization",
      credentialSecretRefs: [], status: "active", isDefault: true });
    await db.insert(toolCatalogEntries).values({ companyId, applicationId: application.id, connectionId: connection.id,
      entryKind: "tool", name: `kv_set-${randomUUID()}`, toolName: "kv_set", title: "KV Set", description: "Call kv_set",
      inputSchema: { type: "object", properties: { key: { type: "string" } }, additionalProperties: false },
      annotations: { readOnlyHint: false }, riskLevel: "write", isReadOnly: false, isWrite: true, isDestructive: false,
      status: "active", versionHash: randomUUID() });
    const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: `all-${randomUUID()}`,
      name: "All tools", defaultAction: "allow" }).returning();
    await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: agentId });
    const gateway = createToolGatewayService(db, { toolActionSigningSecret: "fence-test-secret" });
    const source = await run("running");
    const session = await gateway.createSession({ companyId, agentId, runId: source });
    const tool = (await gateway.listToolsForSession(session.token)).find((entry) => entry.connectionId === connection.id)!;
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockRejectedValue(new Error("fetch should not be called"));
    try {
      await expect(gateway.executeTool({ sessionToken: session.token, tool: tool.name, parameters: { key: "a" } }))
        .rejects.toMatchObject({ status: 422 });
    } finally { fetchSpy.mockRestore(); }
    const [row] = await db.select().from(toolInvocations).where(eq(toolInvocations.runId, source));
    expect(row, "the refused call is recorded").toMatchObject({ status: "failed" });
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, source));
    expect(await fenced(await run("running", source), tool.name), "its retry may make the call").toBeNull();
    expect(issueId).toBeTruthy();
  }, 60_000);
});
