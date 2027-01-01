import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  activityLog, agents, companies, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { attentionService } from "../services/attention.js";
import { executionControlSchedule } from "../services/execution-control-work.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { reconcileSafeNativeReplacements } from "../services/native-runtime/native-safe-replacement.js";
import { NATIVE_TERMINAL_HOLD_CHECK_GRACE_MS, NATIVE_TERMINAL_HOLD_HANDOFF_MS } from "../services/native-runtime/native-terminal-hold.js";
import { ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/continuation-ledger.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a failed native replacement while fresh continuation is still possible", () => {
  const h = createAttentionServiceHarness();

  // The native-safe-replacement seed, with an unclassified provider failure rather than a known checkpoint error.
  async function seed(status: "in_progress" | "blocked", originalFailureCode = "native_provider_terminal_failed", attempt = 1) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const db = h.db;
    await db.insert(companies).values({ id: companyId, name: "Recovery", issuePrefix: `R${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Executor", role: "engineer", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Read fixture", status, assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      status: "failed", finishedAt: new Date(), contextSnapshot: { issueId, preservedRecoveryContext: true }, runnerProfileJson: {
        recoveryEventInventoryVersion: 1, nativeExecutionInput: { provider: { kind: "codex" }, workspace: { cwd: tmpdir() } },
      } });
    await db.insert(nativeRunFinalizations).values({ companyId, runId, issueId, phase: "terminal_failure", attempt,
      failureCode: "native_provider_terminal_failed", failureDetail: { originalFailureCode } });
    const hold = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))[0]!;
    const cards = async () => (await attentionService(db).list(companyId, { userId: "board-user", view: "company" }))
      .items.filter(item => item.sourceKind === "recovery_action" && item.relatedIssue?.id === issueId);
    await reconcileSafeNativeReplacements(db);
    return { companyId, issueId, runId, hold, cards };
  }

  it.each(["in_progress", "blocked"] as const)("does not ask the board before the fallback decides: %s", async status => {
    const { issueId, runId, hold, cards } = await seed(status);
    expect.soft(await hold()).toMatchObject({ status: "active", cause: "provider_failure_meaning_unverified", ownerType: "system" });
    expect.soft(await cards()).toEqual([]);
    await settleUnrecoverableExecutions(h.db);
    const [task] = await h.db.select().from(issues).where(eq(issues.id, issueId));
    if (status === "blocked") {
      expect(task?.status).toBe("blocked");
      expect(await hold()).toMatchObject({ ownerType: "board", status: "resolved", outcome: "blocked" });
    } else {
      expect(await hold()).toMatchObject({ ownerType: "system", status: "resolved", outcome: "restored",
        evidence: { freshContinuation: { sourceRunId: runId, trigger: "recovery_refused" }, continuationDelivery: "pending" } });
      expect(await cards()).toEqual([]);
    }
  });

  it("hands an unsettled replacement to the board once the system's own check cannot continue it, not while backing off", async () => {
    const { companyId, issueId, hold, cards } = await seed("in_progress", "notification_transport_failed");
    await h.db.insert(activityLog).values(Array.from({ length: 12 }, (_, index) => ({ companyId, actorType: "system",
      actorId: "execution-recovery", action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: issueId,
      details: { outcome: "queued" }, createdAt: new Date(Date.now() + (index < 6 ? -5 : 50) * 60_000) })));
    await settleUnrecoverableExecutions(h.db);
    const pending = await hold();
    expect(pending.evidence).toMatchObject({ freshContinuationCheck: { kind: "backoff" } });
    // The bound ends first; the check that the back-off set still comes after it, so nobody is asked before that.
    const { nextCheckAt } = pending.evidence.freshContinuationCheck as { nextCheckAt: number };
    expect.soft(await executionControlSchedule(h.db).disposition()).toBe(nextCheckAt);
    const due = nextCheckAt + NATIVE_TERMINAL_HOLD_CHECK_GRACE_MS;
    await settleUnrecoverableExecutions(h.db, new Date(pending.createdAt.getTime() + NATIVE_TERMINAL_HOLD_HANDOFF_MS));
    expect.soft(await cards()).toEqual([]);
    await settleUnrecoverableExecutions(h.db, new Date(nextCheckAt - 1));
    expect.soft(await cards()).toEqual([]);
    await settleUnrecoverableExecutions(h.db, new Date(due));
    expect(await hold()).toMatchObject({ id: pending.id, status: "active", ownerType: "board", updatedAt: new Date(due) });
    expect(await cards()).toHaveLength(1);
  });

  it("keeps an exhausted replacement budget on the board", async () => {
    const { hold, cards } = await seed("in_progress", "fixture_checkpoint_unusable", 3);
    expect(await hold()).toMatchObject({ status: "active", cause: "execution_recovery_budget_exhausted", ownerType: "board" });
    expect(await cards()).toHaveLength(1);
  });
});
