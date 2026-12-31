// Fork integration test: the real queue, heartbeat, executor, finalizer and Runner. Only the Pi program is scripted.
// After a refused turn the Runner opens the same thread on the listed model.
import { and, asc, eq, sql } from "drizzle-orm";
import { beforeEach, expect, vi } from "vitest";
import { agents, heartbeatRunEvents, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { instanceSettingsService } from "../instance-settings.js";

const OPUS = "example/claude-opus-5-5", SOL = "example/gpt-6.1-sol";

describeEmbeddedPostgres("Pi response models and refusals with the real Runner", () => {
  const open = piConversationFixture();
  // No scheduler runs here, so the finished run itself starts what follows it (heartbeat/runtime-execution.ts).
  beforeEach(() => { vi.stubEnv("HEARTBEAT_SCHEDULER_ENABLED", "false"); });
  realProcessIt("saves the last model Pi named with usage, never the requested model", async () => {
    const t = await open("default-handover");
    expect(t.first.usageJson).toMatchObject({ inputTokens: 12, outputTokens: 3 });
    expect(t.first.runnerProfileJson).not.toHaveProperty("providerResponseModel");

    await t.reportUsage(["first-answer", "last-answer", undefined].map((model, i) => {
      const counts = { inputTokens: 10 * (i + 1), outputTokens: i + 1, providerCostUsd: (i + 1) / 100 };
      return { model, tokenUsage: { total: counts, last: counts, reasoningEffort: { served: "high" } } };
    }));
    const [, run] = await t.wake();
    expect(await t.askedModels()).toEqual(["example/model", "example/model"]);
    expect(run).toMatchObject({ status: "succeeded", usageJson: { inputTokens: 30, outputTokens: 3, costUsd: 0.03 } });
    const usage = await t.db.select({
      seq: heartbeatRunEvents.seq,
      sourceSeq: heartbeatRunEvents.sourceSeq,
      model: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,model}'`,
    }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, run!.id),
      eq(heartbeatRunEvents.eventType, "item.completed"),
      sql`${heartbeatRunEvents.payload} #>> '{prpEvent,payload,kind}' = 'usage'`,
    )).orderBy(asc(heartbeatRunEvents.seq));
    expect(usage).toHaveLength(3);
    expect(run!.runnerProfileJson).toMatchObject({
      providerReasoningEffort: { served: "high", eventSeq: usage[2]!.seq },
      providerResponseModel: { name: "last-answer", sourceSeq: usage[1]!.sourceSeq, eventSeq: usage[1]!.seq },
    });
    expect(usage.map(item => item.model)).toEqual(["first-answer", "last-answer", null]);
  }, 180_000);

  /** One answered turn, then an agent whose model refuses every text. */
  const refusedTask = async (how: { category?: string; answeredBy?: string; calls?: string[] }) => {
    const t = await open();
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [{ from: OPUS, to: SOL, effort: "high" }] } });
    await t.db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: OPUS, lifecycleMode: "per_turn" } }).where(eq(agents.id, t.agentId));
    t.edits.refusedModel = OPUS;
    await t.refusing(how);
    const runs = await t.wake();
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    const lines = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(row => row.body.includes("The work goes on with")).map(row => row.body);
    const events = (runId: string, type: string) => t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, type)))
      .orderBy(asc(heartbeatRunEvents.seq)).then(rows => rows.flatMap(row => (row.payload as { prpEvent?: { payload: Record<string, unknown> } }).prpEvent ?? []).map(event => event.payload));
    return { t, runs, issue: issue!, lines, events };
  };

  realProcessIt("the same thread is resumed on the listed model after two finished calls, and its turn is told of them", async () => {
    const { t, runs, issue, lines, events } = await refusedTask({ calls: ["send_the_letter", "publish_the_branch"] });
    expect(runs.map(run => run.status), JSON.stringify(runs.map(run => run.error))).toEqual(["succeeded", "failed", "succeeded"]);
    expect(new Set(runs.map(run => run.nativeSessionId)).size).toBe(1);
    expect((await t.opens()).slice(1)).toEqual([t.resume, t.resume]);
    expect(await t.askedModels()).toEqual(["example/model", OPUS, SOL]);
    expect((await events(runs[1]!.id, "tool.execution.completed")).map(call => call.name)).toEqual(["send_the_letter", "publish_the_branch"]);
    const inputs = await t.inputs();
    expect(inputs).toHaveLength(3);
    expect(inputs[1]).not.toContain("send_the_letter");
    expect(inputs[2]).toContain("These calls had already finished: send_the_letter (completed), publish_the_branch (completed). Do not make them again.");
    expect(issue.assigneeAdapterOverrides).toEqual({ adapterConfig: { model: SOL, piRpcThinkingLevel: "high" } });
    expect(issue.status).not.toBe("blocked");
    expect(lines).toEqual(["Claude Opus 5.5 refused this turn. The work goes on with gpt-6.1-sol. The whole conversation goes along."]);
  }, 180_000);

  realProcessIt("the Runner passes on the category of a refusal and the model that answered as the driver gave them, beside the failure", async () => {
    const { t, runs, issue, lines, events } = await refusedTask({ category: "reasoning_extraction", answeredBy: "claude-opus-5-6" });
    expect((await events(runs[1]!.id, "turn.failed"))[0]).toMatchObject({ error: { code: "provider_policy_refusal", refusalCategory: "reasoning_extraction", responseModel: "claude-opus-5-6",
      providerFailure: { providerCode: "provider_policy_refusal" } } });
    // That one is never followed by another model.
    expect(await t.askedModels()).toEqual(["example/model", OPUS]);
    expect(issue).toMatchObject({ status: "blocked", assigneeAdapterOverrides: null, unblockDescriptor: { action: expect.stringMatching(/^Claude Opus 5\.6 refused/) } });
    expect(lines).toEqual([]);
  }, 180_000);
});
