// Ours (fork-only): a native turn that ends by asking the person (the agent's request_human_input, then the run
// completes and waits) records a cancelled turn (null error) before the accepted result on a run whose stop reason
// is completed. The execution projection and attention must read "waiting for your answer", never cancelled/failed.
// Real embedded PostgreSQL, real tool authority interaction creation, and the real execution projection / attention
// readers. Controls keep a person's Stop cancelled, an interrupted turn interrupted, and an errored turn failed.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  heartbeatRuns,
  issueThreadInteractions,
  issues,
} from "@paperclipai/db";
import { executionProjectionForRun } from "../services/execution-projection.js";
import { listAttentionExhaustedRuns } from "../services/attention-exhausted-runs.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("an asked turn ending that read as cancelled", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("asked-turn-outcome-");
    db = createDb(temporary.connectionString);
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  async function seed(input: {
    status: "cancelled" | "interrupted" | "failed";
    resultJson: Record<string, unknown>;
    error?: string | null;
  }) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const runId = randomUUID();
    const prefix = `A${companyId.slice(0, 5).toUpperCase()}`;
    await db.insert(companies).values({ id: companyId, name: "Asked Turn", issuePrefix: prefix });
    await db.insert(agents).values({
      id: agentId, companyId, name: "Assistant", status: "idle", adapterType: "paperclip_runner",
    });
    const [issue] = await db.insert(issues).values({
      companyId, title: "Pick a release window", status: "in_progress", assigneeAgentId: agentId,
    }).returning();
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, nativeIssueId: issue!.id, runtimeMode: "native", driverKind: "pi_rpc",
      status: input.status, error: input.error ?? null, errorCode: input.error ? "provider_failed" : null,
      resultJson: input.resultJson,
      startedAt: new Date(Date.now() - 5_000), finishedAt: new Date(),
      contextSnapshot: { issueId: issue!.id, wakeReason: "issue_commented" },
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    return { companyId, agentId, issueId: issue!.id, runId };
  }

  const completedResult = (extra: Record<string, unknown> = {}) => ({
    stopReason: "completed",
    prpRunTerminalState: "succeeded",
    prpTurnTerminalState: "completed",
    terminal: {
      schema: "paperclip.prp.terminal.v1",
      turnTerminalState: "completed",
      runTerminalState: "succeeded",
      reportedWorkDisposition: "yielded",
      stopReason: { schema: "paperclip.prp.stop_reason.v1", code: "completed" },
    },
    ...extra,
  });

  it("reads waiting for your answer, not cancelled, and is not an attention failure", async () => {
    const f = await seed({ status: "cancelled", resultJson: completedResult() });
    // The tool authority binds only to a running run; the turn's own end later
    // settles the run cancelled with the accepted completed result (the bug).
    await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, f.runId));
    // Real tool authority creates the open human-input interaction for this run.
    const authority = new PaperclipRunnerToolAuthority(db, {
      companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: f.runId,
      workMode: "standard", enqueueWakeup: async () => null,
    });
    try {
      const payload = {
        version: 1,
        questions: [{
          id: "window", prompt: "Which window should I use?", selectionMode: "single", required: true,
          options: [{ id: "morning", label: "Morning" }, { id: "evening", label: "Evening" }],
        }],
      };
      const receipt = await authority.execute({
        tool: "request_human_input", callId: randomUUID(),
        arguments: {
          idempotencyKey: randomUUID(), interactionKind: "questions", title: "Pick a release window",
          prompt: "Which window should I use?", continuationPolicy: "wake_assignee", payload,
        },
      }) as { interaction: { id: string; status: string; kind: string } };
      expect(receipt.interaction).toMatchObject({ status: "pending", kind: "ask_user_questions" });
      const [saved] = await db.select().from(issueThreadInteractions)
        .where(eq(issueThreadInteractions.id, receipt.interaction.id));
      expect(saved).toMatchObject({ sourceRunId: f.runId, status: "pending" });
    } finally {
      authority.close();
    }
    await db.update(heartbeatRuns).set({ status: "cancelled", resultJson: completedResult() })
      .where(eq(heartbeatRuns.id, f.runId));

    const projection = await executionProjectionForRun(db, f.companyId, f.runId);
    expect(projection).toMatchObject({ phase: "waiting_for_answer", label: "Waiting for your answer" });
    expect(projection?.label).not.toContain("Cancelled");
    const attention = await listAttentionExhaustedRuns(db, f.companyId);
    expect(attention.map((run) => run.id)).not.toContain(f.runId);
  }, 90_000);

  it("requires effective completion evidence for a cancelled run with an open question", async () => {
    const failed = { runTerminalState: "failed", turnTerminalState: "failed" };
    const acceptedOutcome = { schema: "paperclip.native-accepted-outcome.v1", cause: "transient_provider_refusal_after_finish",
      runTerminalState: "succeeded", turnTerminalState: "completed", providerFailure: { provider: "pi_rpc", category: "unknown" } };
    const f = await seed({ status: "cancelled", resultJson: { terminal: failed, acceptedOutcome: { ...acceptedOutcome, schema: "other" } } });
    await db.insert(issueThreadInteractions).values({
      companyId: f.companyId, issueId: f.issueId, sourceRunId: f.runId, createdByAgentId: f.agentId,
      kind: "ask_user_questions", status: "pending", title: "Pick a release window",
      payload: { version: 1, questions: [] }, addresseeUserId: "local-board",
    });
    const project = () => executionProjectionForRun(db, f.companyId, f.runId);
    expect(await project()).toMatchObject({ phase: "failed", label: "Cancelled" });
    for (const resultJson of [
      { terminal: failed, acceptedOutcome },
      { prpRunTerminalState: "succeeded" },
      { terminal: { runTerminalState: "succeeded", turnTerminalState: "completed" } },
      { terminal: { stopReason: { code: "completed" } } },
    ]) {
      await db.update(heartbeatRuns).set({ resultJson }).where(eq(heartbeatRuns.id, f.runId));
      expect(await project()).toMatchObject({ phase: "waiting_for_answer", label: "Waiting for your answer" });
    }
  });

  it("keeps a person's Stop cancelled even when a card is open", async () => {
    const f = await seed({
      status: "cancelled",
      resultJson: completedResult({
        personStop: { actorType: "user", actorId: "local-board", stoppedAt: new Date().toISOString() },
        personStopped: true,
        cancelledByActorType: "user",
        cancelledByUserId: "local-board",
      }),
    });
    await db.insert(issueThreadInteractions).values({
      companyId: f.companyId, issueId: f.issueId, sourceRunId: f.runId, createdByAgentId: f.agentId,
      kind: "ask_user_questions", status: "pending", title: "Pick a release window",
      payload: { version: 1, questions: [] }, addresseeUserId: "local-board",
    });
    const projection = await executionProjectionForRun(db, f.companyId, f.runId);
    expect(projection).toMatchObject({ phase: "failed", label: "Cancelled" });
  });

  it("keeps an interrupted turn interrupted and an errored cancelled turn failed", async () => {
    const interrupted = await seed({ status: "interrupted", resultJson: { stopReason: "interrupted" } });
    expect(await executionProjectionForRun(db, interrupted.companyId, interrupted.runId))
      .toMatchObject({ phase: "failed", label: "Failed" });

    const errored = await seed({
      status: "cancelled",
      error: "provider failed",
      resultJson: { ...completedResult(), error: { code: "provider_failed", message: "Provider failed" } },
    });
    await db.insert(issueThreadInteractions).values({
      companyId: errored.companyId, issueId: errored.issueId, sourceRunId: errored.runId,
      createdByAgentId: errored.agentId, kind: "request_confirmation", status: "pending",
      title: "Approve the rollout", payload: { version: 1, prompt: "Proceed?" },
    });
    expect(await executionProjectionForRun(db, errored.companyId, errored.runId))
      .toMatchObject({ phase: "failed", label: "Cancelled" });
  });
});
