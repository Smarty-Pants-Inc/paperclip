// test-budget:allow-standalone-db: fork-only caught RED for paperclip#1718; the owning suite native-agent-blocker.integration.test.ts is an upstream file that fork cases may not extend
// Fork-only (paperclip#1718): for a Pi run, Paperclip's own continuation after an environment or agent blocker keeps
// the task session. Its scheduled retry carries no forceFreshSession, so session preparation does not reset the task
// session for the wake (shouldResetTaskSessionForWake). Other drivers, and the tool-receipt-limit lane, still start fresh.
// Real PostgreSQL, the real materializers; nothing is mocked.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { materializeNativeAgentBlockerContinuation, materializeNativeEnvironmentBlockerRetry,
  materializeNativeToolReceiptLimitContinuation } from "./native-provider-capacity-retry.js";
import { NATIVE_ENVIRONMENT_BLOCKER_CODE } from "./native-environment-blocker.js";
import { NATIVE_AGENT_BLOCKER_CONTINUATION_CODE } from "./native-agent-blocker.js";
import { NATIVE_TOOL_RECEIPT_LIMIT_CODE } from "./native-tool-receipt-limit.js";
import { shouldResetTaskSessionForWake } from "../heartbeat/run-state.js";

describe("native blocker continuation keeps the task session (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-blocker-continuation-session-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Blocker continuation session", issuePrefix: "BCS" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Continuation worker", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "test-model" } });
  });
  afterAll(async () => { await temporary?.cleanup(); });

  // A finished native run of a task whose own context asked for a fresh session (as an assignment wake can).
  async function settledRun(driverKind: string, extra: Record<string, unknown> = {}) {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Bounded task", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", runtimeMode: "native",
      nativeIssueId: issueId, nativeSessionId: randomUUID(), driverKind,
      contextSnapshot: { issueId, taskId: issueId, taskKey: issueId, wakeReason: "issue_assigned", forceFreshSession: true, ...extra } });
    return { issueId, runId };
  }

  async function retryContext(materialize: typeof materializeNativeEnvironmentBlockerRetry, driverKind = "pi_rpc",
    extra: Record<string, unknown> = {}) {
    const { issueId, runId } = await settledRun(driverKind, extra);
    const retryId = await db.transaction(tx => materialize({ tx: tx as unknown as Db, companyId, issueId, runId, agentId }));
    if (!retryId) throw new Error("Expected a blocker continuation");
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, retryId));
    return { retry, context: retry.contextSnapshot as Record<string, unknown> };
  }

  it.each([
    { lane: NATIVE_ENVIRONMENT_BLOCKER_CODE, materialize: materializeNativeEnvironmentBlockerRetry },
    { lane: NATIVE_AGENT_BLOCKER_CONTINUATION_CODE, materialize: materializeNativeAgentBlockerContinuation },
  ])("the $lane continuation of a Pi run resumes the task session; another driver's starts fresh", async ({ lane, materialize }) => {
    const { retry, context } = await retryContext(materialize);
    expect(retry).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: lane });
    expect(context).toMatchObject({ wakeReason: lane, retryReason: lane });
    expect(context).not.toHaveProperty("forceFreshSession");
    expect(shouldResetTaskSessionForWake(context)).toBe(false);
    const other = await retryContext(materialize, "codex_app_server");
    expect(other.context).toMatchObject({ wakeReason: lane, forceFreshSession: true });
    expect(shouldResetTaskSessionForWake(other.context)).toBe(true);
    // A workspace reconstruction chain stays fresh: its dispatch requires forceFreshSession on every run.
    const rebuilt = await retryContext(materialize, "pi_rpc", { workspaceReconstructionActionId: randomUUID() });
    expect(rebuilt.context).toMatchObject({ forceFreshSession: true });
  }, 120_000);

  it("the tool-receipt-limit continuation still starts a fresh session", async () => {
    const { context } = await retryContext(materializeNativeToolReceiptLimitContinuation);
    expect(context).toMatchObject({ wakeReason: NATIVE_TOOL_RECEIPT_LIMIT_CODE, forceFreshSession: true });
    expect(shouldResetTaskSessionForWake(context)).toBe(true);
  }, 120_000);
});
