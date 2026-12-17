import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues, toolApplications, toolConnections, toolInvocations } from "@paperclipai/db";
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
        ...(refusedStatus ? { resultSummary: { summary: "The provider refused the call.", refusedStatus } as never } : {}),
      }).returning();
      return row!.id;
    };
    const fenced = (runId: string, toolName: string, tool: { providerType?: string; upstreamToolName?: string } = {}) =>
      unresolvedRecoveryToolInvocation(db, { companyId, issueId, runId, connectionId: connection!.id, toolName,
        risk: "write", ...tool });
    return { run, call, fenced };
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

  it("does not fence a new run with a tool an unrelated earlier run had refused outright", async () => {
    const { run, call, fenced } = await task();
    const refused = await run("failed");
    await call(refused, "aws:run_script", "failed", 403);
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
    for (const status of [408, 429]) {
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
});
