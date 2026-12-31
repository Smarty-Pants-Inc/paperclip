import { randomUUID } from "node:crypto";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, chatCompletionDeliveries, chatTaskHandoffs, companies, createDb, heartbeatRuns,
  issueRecoveryActions, issues } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueService } from "../services/issues.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a chat completion turn superseded before it starts", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-completion-superseded-");
    db = createDb(temporary.connectionString);
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true });
    // Every write to the recovery record, in order: a hold resolved a moment later still counts.
    await db.execute(sql`create table hold_probe (at timestamptz not null default clock_timestamp(), op text, source_issue_id uuid,
      status text, kind text, cause text, owner_type text, outcome text, next_action text, fingerprint text, evidence jsonb)`);
    await db.execute(sql.raw(`create function hold_probe_fn() returns trigger language plpgsql as $$ begin
      insert into hold_probe (op, source_issue_id, status, kind, cause, owner_type, outcome, next_action, fingerprint, evidence)
        values (TG_OP, new.source_issue_id, new.status, new.kind, new.cause, new.owner_type, new.outcome, new.next_action,
          new.fingerprint, new.evidence);
      return new; end $$`));
    await db.execute(sql`create trigger hold_probe after insert or update on issue_recovery_actions
      for each row execute function hold_probe_fn()`);
  }, 90_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function chatWithCompletionTurn(adapter: { adapterType: string; adapterConfig: Record<string, unknown> }) {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "idle", ...adapter,
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    const [chat] = await db.insert(issues).values({ companyId, title: "Standing chat", status: "in_progress",
      conversationAgentId: agentId, conversationUserId: "local-board", conversationState: "waiting", assigneeAgentId: agentId,
      responsibleUserId: "local-board" }).returning();
    const [task] = await db.insert(issues).values({ companyId, title: "Completed handoff", status: "done", statusVersion: 2 }).returning();
    await db.insert(chatTaskHandoffs).values({ companyId, taskId: task.id, conversationId: chat.id, agentId, sessionGeneration: 0 });
    const deliveryId = randomUUID();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation",
      triggerDetail: "system", reason: "chat_task_completed", status: "queued", requestedByActorType: "system",
      requestedByActorId: "chat_completion_delivery", idempotencyKey: `chat-completion:${deliveryId}:0` }).returning();
    const [queued] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "queued",
      invocationSource: "automation", triggerDetail: "system", wakeupRequestId: wake.id,
      contextSnapshot: { issueId: chat.id, taskId: chat.id, wakeReason: "chat_task_completed",
        chatCompletionDeliveryIds: [deliveryId], conversationSessionGeneration: 0 } }).returning();
    await db.update(agentWakeupRequests).set({ runId: queued.id }).where(eq(agentWakeupRequests.id, wake.id));
    await db.insert(chatCompletionDeliveries).values({ id: deliveryId, companyId, taskId: task.id,
      statusVersion: task.statusVersion, status: "queued", targetRunId: queued.id, nextAttemptAt: new Date(0) });
    const heartbeat = heartbeatService(db);
    const run = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, queued.id)))[0]!;
    const holds = async () => (await db.execute(sql`select op, status, kind, cause, owner_type, outcome, next_action,
      evidence->>'adapterRecovery' as adapter_recovery from hold_probe where source_issue_id = ${chat.id} order by at`)) as unknown as
      Array<Record<string, string | null>>;
    return { companyId, agentId, chat, task, deliveryId, queued, heartbeat, run, holds };
  }

  // The reset case writes no hold on the base either (a newer conversation session owns the task); it stays as a guard.
  it.each([
    ["reopened", "process"], ["reopened", "paperclip_runner"], ["reset", "process"],
  ] as const)("a completion turn whose delivery was %s before it started (%s) raises no recovery hold",
    async (kind, adapterType) => {
      const t = await chatWithCompletionTurn(adapterType === "process"
        ? { adapterType, adapterConfig: { command: process.execPath, args: ["-e", ""] } }
        : { adapterType, adapterConfig: { provider: "pi_rpc", model: "anthropic/claude-sonnet-4-5" } });
      // A newer delivery replaces this one (the task reopened), or the conversation started a new session.
      if (kind === "reset") await db.update(issues).set({ conversationSessionGeneration: 1 }).where(eq(issues.id, t.chat.id));
      else await issueService(db).update(t.task.id, { status: "todo" });
      await t.heartbeat.resumeQueuedRunsForAgent(t.companyId, t.agentId);
      await t.heartbeat.drainActiveRunExecutions();

      const run = await t.run();
      expect(run).toMatchObject({ status: "cancelled", errorCode: "chat_completion_superseded", runtimeMode: "legacy" });
      expect(run.startedAt).not.toBeNull();
      // The turn was cancelled during preparation, before any adapter or provider work. No recovery record is written for
      // it, not even one resolved a moment later.
      expect(await t.holds()).toEqual([]);
    }, 60_000);

  // Control: the same turn, stopped after its adapter process started, has an unknown outcome and keeps the hold.
  it("a completion turn stopped by the control plane after its process started still raises the recovery hold", async () => {
    const cwd = await mkdtemp(join(tmpdir(), "chat-superseded-control-"));
    const t = await chatWithCompletionTurn({ adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "setTimeout(() => {}, 60000)"], cwd } });
    await t.heartbeat.resumeQueuedRunsForAgent(t.companyId, t.agentId);
    for (let i = 0; i < 400 && !(await t.run()).processPid; i += 1) await new Promise(resolve => setTimeout(resolve, 50));
    expect((await t.run()).processPid).not.toBeNull();
    await t.heartbeat.cancelRun(t.queued.id);
    await t.heartbeat.drainActiveRunExecutions();
    const run = await t.run();
    expect(run).toMatchObject({ status: "cancelled", runtimeMode: "legacy" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.chat.id));
    expect(hold).toMatchObject({ kind: "active_run_watchdog", cause: "legacy_execution_requires_reconciliation",
      ownerType: "board", status: "active" });
    expect(hold!.nextAction).toContain("Paperclip cannot tell which of its last actions took effect");
  }, 60_000);
});
