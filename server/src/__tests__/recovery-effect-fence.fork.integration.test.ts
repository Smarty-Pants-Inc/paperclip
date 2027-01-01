import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues, toolApplications, toolConnections, toolInvocations } from "@paperclipai/db";
import type { ToolInvocationStatus } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { GITHUB_BOT_TOOLS, GITHUB_DURABLE_PUBLICATION_TOOLS } from "../services/chat-github-tools.js";
import { unresolvedRecoveryToolInvocation } from "../services/recovery-effect-receipts.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * A run may not repeat a mutation whose earlier outcome is unknown: the earlier
 * call may already have applied. A review's begin step is a repeatable preflight,
 * not such a mutation.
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
    const call = async (runId: string, toolName: string, status: ToolInvocationStatus, policyExplanation: Record<string, unknown> | null = null) => {
      const [row] = await db.insert(toolInvocations).values({ companyId, issueId, runId, agentId,
        connectionId: connection!.id, toolName, riskLevel: "write", status, policyExplanation, startedAt: new Date() }).returning();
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

  it("exempts exactly the durable GitHub publications and review preflight among write tools", async () => {
    const { run, call, fenced } = await task();
    const source = await run("failed"), successor = await run("running", source);
    const exempt: string[] = [];
    for (const { name, risk } of GITHUB_BOT_TOOLS) {
      if (risk !== "write") continue;
      const toolName = `github_bot:${name}`;
      await call(source, toolName, "failed");
      if (await fenced(successor, toolName, { providerType: "paperclip_github_chat", upstreamToolName: name }) === null) exempt.push(name);
    }
    expect(exempt.sort()).toEqual([...GITHUB_DURABLE_PUBLICATION_TOOLS, "begin_review"].sort());
  });

  it("still fences a retry over a call whose outcome is unknown", async () => {
    const { run, call, fenced } = await task();
    for (const status of ["executing", "timed_out", "failed"] as const) {
      const source = await run("failed");
      const id = await call(source, `aws:unknown_${status}`, status);
      expect(await fenced(await run("running", source), `aws:unknown_${status}`), status).toBe(id);
    }
    // Only the GitHub chat review's begin step is a preflight; another provider's tool of that name is not.
    const source = await run("failed");
    const id = await call(source, "other:begin_review", "failed");
    expect(await fenced(await run("running", source), "other:begin_review",
      { providerType: "mcp_remote_http", upstreamToolName: "begin_review" })).toBe(id);
  }, 60_000);

  it("does not fence a call with files whose action certainly did not run", async () => {
    const { run, call, fenced } = await task();
    const source = await run("failed");
    await call(source, "app:upload", "failed", { mcpFiles: "a", mcpFileAction: "not_run" });
    const successor = await run("running", source);
    expect(await fenced(successor, "app:upload")).toBeNull();
    const unknown = await call(source, "app:upload", "failed", { mcpFiles: "b" });
    expect(await fenced(successor, "app:upload")).toBe(unknown);
  }, 60_000);

});
