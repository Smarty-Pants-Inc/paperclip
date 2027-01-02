// Fork integration test: the real queue, heartbeat, executor, finalizer and Runner. Only the Pi program is scripted.
// After a refused turn the Runner opens the same thread on the listed model.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { routeApp } from "../../__tests__/helpers/route-test-harness.js";
import { issueRoutes } from "../../routes/issues.js";
import { and, asc, eq } from "drizzle-orm";
import { beforeEach, expect, vi } from "vitest";
import { addWorker, installCatalog, mixedGateway, pick } from "../../__tests__/helpers/task-model-protocol.fork.js";
import { agents, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { instanceSettingsService } from "../instance-settings.js";

const OPUS = "example/claude-opus-5-5", SOL = "example/gpt-6.1-sol";

describeEmbeddedPostgres("another model after a refused turn, with the real Runner", () => {
  const open = piConversationFixture();
  // No scheduler runs here, so the finished run itself starts what follows it (heartbeat/runtime-execution.ts).
  beforeEach(() => { vi.stubEnv("HEARTBEAT_SCHEDULER_ENABLED", "false"); });
  realProcessIt("a review turn finishes on the reviewer's connection, not the task assignee's model", async () => {
    const t = await open();
    const gateway = await mixedGateway();
    try {
      const writer = await addWorker(t.db, t.companyId, t.owner, gateway.url, "openai", "Writer");
      const reviewer = await addWorker(t.db, t.companyId, t.owner, gateway.url, "anthropic", "Reviewer");
      await t.db.update(agents).set({ adapterConfig: { ...writer.adapterConfig, lifecycleMode: "per_turn" },
        runtimeConfig: writer.runtimeConfig }).where(eq(agents.id, t.agentId));
      const api = request(routeApp(t.db, { type: "board", source: "session", userId: t.owner, isInstanceAdmin: false,
        companyIds: [t.companyId], memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] }, issueRoutes));
      const setModel = (id: string) => api.patch(`/api/issues/${t.issueId}`).send({ assigneeAdapterOverrides: pick(id) }).expect(200);
      await setModel("gpt-5.4");
      const first = (await t.wake()).at(-1)!;
      expect(first.status, first.error ?? "first model").toBe("succeeded");
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await setModel("gpt-5.2");
      t.edits.reviewer = reviewer.id;
      const second = (await t.wake()).at(-1)!;
      expect(second.status, second.error ?? "changed model").toBe("succeeded");
      expect(second.nativeSessionId).toBe(first.nativeSessionId);
      await t.drain();
      const [run] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, reviewer.id));
      expect(run?.status, run?.error ?? "review turn").toBe("succeeded");
      expect((await t.askedModels()).slice(-3)).toEqual(["paperclip/gpt-5.4", "paperclip/gpt-5.2", "paperclip/claude-sonnet-4-6"]);
      const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
      expect(task).toMatchObject({ assigneeAgentId: t.agentId, assigneeAdapterOverrides: pick("gpt-5.2") });
    } finally { gateway.close(); }
  });

  realProcessIt("a fallback to the other provider uses the new connection's catalog", async () => {
    const t = await open();
    const gateway = await mixedGateway();
    try {
      const source = await addWorker(t.db, t.companyId, t.owner, gateway.url, "anthropic", "First");
      const next = await addWorker(t.db, t.companyId, t.owner, gateway.url, "openai", "Next");
      await installCatalog(t.root);
      vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", t.root);
      const from = "paperclip/claude-sonnet-4-6", to = "paperclip/gpt-5.4";
      const { connectionId } = next.runtimeConfig.aiConnection as { connectionId: string };
      await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [{ from, to, effort: "high", connectionId, contextWindow: 200_000 }] } });
      await t.db.update(agents).set({ adapterConfig: { ...source.adapterConfig, lifecycleMode: "per_turn" },
        runtimeConfig: source.runtimeConfig }).where(eq(agents.id, t.agentId));
      t.edits.refusedModel = from;
      await t.refusing({ turnId: randomUUID() });
      const runs = await t.wake();
      expect(runs.map(run => run.status), JSON.stringify(runs.map(run => run.errorCode))).toEqual(["succeeded", "failed", "succeeded"]);
      expect((await t.askedModels()).slice(-2)).toEqual([from, to]);
      expect(gateway.hits).toContain("/v1/models");
    } finally { gateway.close(); }
  });

  realProcessIt.each(["saved", "new", "unrelated"])("shows only Pi's own catalog explanation at startup: %s", async kind => {
    const model = "paperclip/claude-sonnet-4-6";
    const t = await open(undefined, false, false, undefined, model);
    if (kind === "new") await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
    const detail = `pi_model_not_in_catalog: model set '${model}', routed as 'openai/claude-sonnet-4-6'`;
    const message = `pi_startup_refused: pi_model_unavailable: model not available; ${detail}`;
    await t.refusing({ startupMessage: kind === "unrelated" ? message + " extra upstream words" : message });
    t.edits.refusedModel = model;
    // A refused open has no session to suspend. Read the run after the driver's own close, not a second fixture close.
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId } });
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    const failed = (await t.runs()).at(-1)!;
    expect(failed.status, failed.error ?? "refused start").toBe("failed");
    expect((await t.opens()).at(-1)).toBe(kind === "new" ? "thread/start:-" : t.resume);
    if (kind === "new") {
      expect(failed.errorCode).toBe("provider_session_open_rejected");
      expect(failed.error).toContain("Provider request failed");
    } else {
      expect(failed.errorCode).toBe("native_provider_model_rejected");
      expect(failed.nativeSessionId).toBe(t.first.nativeSessionId);
      expect(failed.error).toContain("native_session_recovery_failed: Pi refused the selected model");
    }
    expect(failed.error).not.toContain("extra upstream words");
    if (kind === "unrelated") expect(failed.error).not.toContain(detail);
    else expect(failed.error).toContain(detail);
  });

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
