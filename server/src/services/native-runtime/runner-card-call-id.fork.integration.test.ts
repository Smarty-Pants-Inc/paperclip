import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns, issueThreadInteractions, issues } from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

// A card the model asks for through request_human_input keeps the tool call that made it: the Runner's own call id, saved by the
// server in the card's receipt (never a value the model or any text supplies). The Runner names that call's item event with the same
// id, so the run's events can place the card in the turn (steered-wake-release.ts). Real PostgreSQL and the real tool authority.
describe("the call id a card's receipt keeps", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | null = null;
  let db: ReturnType<typeof createDb>;
  const companyId = "00000000-0000-4000-8000-000000000201";
  const agentId = "00000000-0000-4000-8000-000000000202";
  const issueId = "00000000-0000-4000-8000-000000000203";
  const runId = "00000000-0000-4000-8000-000000000204";

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("runner-card-call-id-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Card calls", issuePrefix: "CCL", issueCounter: 1 });
    await db.insert(agents).values({ id: agentId, companyId, name: "Runner agent", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc" }, runtimeConfig: {}, status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, issueNumber: 1, identifier: "CCL-1", title: "Ask a card",
      status: "in_progress", workMode: "standard", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(and(
      eq(issues.companyId, companyId), eq(issues.assigneeAgentId, agentId), eq(issues.id, issueId),
    ));
  }, 60_000);

  afterAll(async () => { await temporary?.cleanup(); });

  it("keeps the Runner's call id with the card, and a replay under another call id keeps the first", async () => {
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
    const call = { tool: "request_human_input", callId: "pi-call-that-made-the-card",
      arguments: { idempotencyKey: "garden-color", interactionKind: "questions", title: "Garden color", prompt: "Which garden color?",
        continuationPolicy: "wake_assignee",
        payload: { version: 1, questions: [{ id: "color", prompt: "Which garden color?", selectionMode: "single",
          options: [{ id: "blue", label: "Blue" }, { id: "red", label: "Red" }] }] } } };
    const first = await authority.execute(call) as { interaction: { id: string } };
    await authority.execute({ ...call, callId: "pi-a-retried-call" });
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.id, runId),
    ));
    const receipt = (run!.resultJson as { semanticToolReceipts: Record<string, { operationId: string; callId?: string; result: { interaction: { id: string } } }> })
      .semanticToolReceipts["garden-color"]!;
    const cards = await db.select({ id: issueThreadInteractions.id, idempotencyKey: issueThreadInteractions.idempotencyKey })
      .from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, companyId),
        eq(issueThreadInteractions.createdByAgentId, agentId), eq(issueThreadInteractions.issueId, issueId)));
    expect(cards).toEqual([{ id: first.interaction.id, idempotencyKey: "garden-color" }]);
    expect(receipt).toMatchObject({ operationId: "request_human_input", callId: "pi-call-that-made-the-card",
      result: { interaction: { id: first.interaction.id } } });
  }, 60_000);
});
