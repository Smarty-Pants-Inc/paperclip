// Fork: exercise the public queue through the first provider turn. PostgreSQL
// aborts the checkout statement just as it would for a deadlock victim.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, expect, it } from "vitest";
import { crossProcessServer } from "./helpers/cross-process-server.fork.js";
import { agents, authUsers, companyMemberships, createDb, heartbeatRuns, issueComments, issueRecoveryActions,
  issues, issueThreadInteractions, issueTreeHolds } from "@paperclipai/db";
import { INTERRUPTED_PREPARATION_RETRY_MAX_ATTEMPTS } from "../services/execution-recovery-attempt.js";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { completingBackend } from "./helpers/completing-native-backend.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

const first = "Only April, please.";
const second = "Include the last weekend.";
const handoff = 40801;

describeEmbeddedPostgres("database failure before runtime selection", () => {
  const fixture = nativeRestartFixture();
  const servers: (() => Promise<void>)[] = [];
  afterEach(async () => { for (const end of servers.splice(0)) await end(); });

  async function scenario(kind: "comment" | "answer" | "chat" = "comment") {
    const { companyId, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), person = randomUUID();
    const chat = kind === "chat";
    await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
    await db.insert(authUsers).values({ id: person, name: "Reader", email: `${person}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Choose a month", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: person, createdByUserId: person,
      ...(chat ? { conversationAgentId: agentId, conversationUserId: person, conversationState: "active" } : {}) });

    const turns: string[] = [];
    const provider = completingBackend(db, { finishesTask: true });
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: (execution, context) => {
      const backend = provider(execution, context);
      return { ...backend, async openSession(input) {
        const session = await backend.openSession(input);
        return { ...session, async startTurn(turn) {
          turns.push(turn.message.text);
          return session.startTurn(turn);
        } };
      } };
    } });
    servers.push(await crossProcessServer(db, temporary.connectionString, heartbeat));
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId))).orderBy(asc(heartbeatRuns.createdAt));
    const wake = { reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person } as const;
    const context = { issueId, taskId: issueId, wakeReason: wake.reason };
    async function send(body: string) {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user",
        authorUserId: person, body }).returning();
      return heartbeat.wakeup(agentId, { ...wake, source: chat ? "on_demand" : "automation",
        triggerDetail: chat ? "manual" : "system", payload: { issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { ...context, source: "issue.comment", wakeCommentId: comment!.id,
          ...(chat ? { conversationMode: true, conversationSessionGeneration: 0 } : {}) } });
    }
    async function start() {
      if (kind !== "answer") return send(first);
      const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId,
        kind: "ask_user_questions", status: "answered", createdByAgentId: agentId, continuationPolicy: "wake_assignee",
        resolvedByUserId: person, resolvedAt: new Date(), payload: { version: 1, questions: [{ id: "month",
          prompt: "Which month?", selectionMode: "single", required: true, allowOther: true,
          options: [{ id: "may", label: "May" }] }] },
        result: { version: 1, answers: [{ questionId: "month", optionIds: [], otherText: first }] } }).returning();
      const answer = { interactionId: card!.id, interactionKind: card!.kind, interactionStatus: "answered", mutation: "interaction" };
      return heartbeat.wakeup(agentId, { ...wake, source: "automation", triggerDetail: "system",
        payload: { issueId, ...answer }, contextSnapshot: { ...context, ...answer, source: "issue.interaction.respond" } });
    }
    async function settle(now?: Date) {
      await heartbeat.drainActiveRunExecutions();
      await heartbeat.promoteDueScheduledRetries(now);
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
    }
    return { db, companyId, agentId, issueId, turns, runs, start, send, settle, chat };
  }
  type Scenario = Awaited<ReturnType<typeof scenario>>;

  async function fault(s: Scenario, code: "40P01" | "23514" = "40P01", persistent = false) {
    // A statement retry in the same run still fails. On chat, fault only
    // the fast adoption write: unlike full checkout it leaves started_at alone.
    await s.db.execute(sql.raw(`create or replace function fail_checkout() returns trigger as $$ begin
      if new.id = '${s.issueId}' and (${persistent} or new.checkout_run_id =
          (select id from heartbeat_runs where agent_id = '${s.agentId}' order by created_at limit 1))
          and (not ${s.chat} or new.started_at is not distinct from old.started_at) then
        raise exception 'checkout aborted' using errcode = '${code}';
      end if; return new; end $$ language plpgsql`));
    await s.db.execute(sql`create or replace trigger fail_checkout before update of checkout_run_id on issues
      for each row when (new.checkout_run_id is not null and new.checkout_run_id is distinct from old.checkout_run_id)
      execute function fail_checkout()`);
  }

  // The failed run has committed. Hold the following wake receipt update,
  // before completion decides how to retry. Release by committing the lock.
  async function duringFailure(s: Scenario, change: () => Promise<void>) {
    await s.db.execute(sql.raw(`create or replace function hold_receipt() returns trigger as $$ begin
      if new.agent_id = '${s.agentId}' then perform pg_advisory_xact_lock(${handoff}); end if;
      return new; end $$ language plpgsql`));
    await s.db.execute(sql`create or replace trigger hold_receipt before update on agent_wakeup_requests
      for each row when (new.status = 'failed') execute function hold_receipt()`);
    await s.db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(${handoff})`);
      await s.start();
      await expect.poll(async () => (await s.db.execute(sql`select 1 from pg_locks where locktype = 'advisory'
        and objid = ${handoff} and not granted`)).length, { timeout: 30_000 }).toBe(1);
      expect((await s.runs())[0]).toMatchObject({ status: "failed", errorCode: "setup_failed", resultJson: { failureCause: "40P01" } });
      await change();
    });
  }

  it.each(["comment", "answer", "chat"] as const)("starts again immediately and delivers the %s once", async kind => {
    const s = await scenario(kind);
    await fault(s);
    await s.start();
    await s.settle();
    const [failed, ...later] = await s.runs();
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed", runtimeModeResolvedAt: null,
      resultJson: { failureCause: "40P01" } });
    expect(later.map(r => r.status)).toEqual(["succeeded"]);
    expect(later[0]!.retryOfRunId).toBe(failed!.id);
    if (kind === "answer") expect(later[0]!.contextSnapshot).toMatchObject({
      interactionId: failed!.contextSnapshot!.interactionId, mutation: "interaction", wakeReason: "issue_commented",
    });
    await s.settle(new Date(Date.now() + 3600_000));
    expect(await s.runs()).toHaveLength(2);
    expect(s.turns).toEqual([expect.stringContaining(first)]);
    expect(await s.db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, s.issueId),
      eq(issueRecoveryActions.status, "active")))).toEqual([]);
  }, 120_000);

  it.each(["comment", "answer", "chat"] as const)("a second message wins the issue lock after the %s fails; one turn hears both", async kind => {
    const s = await scenario(kind);
    await fault(s);
    let writing: ReturnType<typeof s.send>;
    // Queue the second admission first. Let the failed run finish checking
    // the still unchanged issue, then admit the writer ahead of it.
    await s.db.transaction(async tx => {
      await duringFailure(s, async () => {
        await tx.execute(sql`select id from issues where id = ${s.issueId} for no key update`);
        writing = s.send(second);
        await expect.poll(waiters, { timeout: 30_000 }).toBe(1);
      });
      await expect.poll(waiters, { timeout: 30_000 }).toBe(2);
    });
    async function waiters() {
      return (await s.db.execute(sql`select pid from pg_stat_activity where datname = current_database()
        and wait_event_type = 'Lock' and wait_event <> 'advisory'`)).length;
    }
    await writing!;
    await s.settle();
    await s.settle(new Date(Date.now() + 3600_000));
    expect((await s.runs()).map(r => r.status)).toEqual(["failed", "succeeded"]);
    expect(s.turns).toEqual([expect.stringContaining(first)]);
    expect(s.turns[0]).toContain(second);
  }, 120_000);

  it.each(["pause", "close", "block", "new owner"])("honors a %s after the failure", async change => {
    const s = await scenario();
    await fault(s);
    await duringFailure(s, async () => {
      if (change === "pause") {
        await s.db.insert(issueTreeHolds).values({ companyId: s.companyId, rootIssueId: s.issueId, mode: "pause" });
      } else {
        await s.db.update(issues).set(change === "new owner" ? { assigneeAgentId: fixture.current.agentId }
          : { status: change === "close" ? "done" : "blocked" }).where(eq(issues.id, s.issueId));
      }
    });
    await s.settle(new Date(Date.now() + 3600_000));
    expect((await s.runs()).map(r => r.status)).toEqual(["failed"]);
    expect(s.turns).toEqual([]);
  }, 120_000);

  it("does not retry a constraint violation", async () => {
    const s = await scenario();
    await fault(s, "23514");
    await s.start();
    await s.settle(new Date(Date.now() + 3600_000));
    expect(await s.runs()).toMatchObject([{ status: "failed", errorCode: "setup_failed", resultJson: { failureCause: "23514" } }]);
    expect(s.turns).toEqual([]);
  }, 120_000);

  it("backs off and stops at the preparation limit when every checkout fails", async () => {
    const s = await scenario();
    await fault(s, "40P01", true);
    await s.start();
    await s.settle();
    expect((await s.runs()).map(r => r.status)).toEqual(["failed", "failed", "scheduled_retry"]);
    for (let n = 0; n <= INTERRUPTED_PREPARATION_RETRY_MAX_ATTEMPTS; n++) {
      await s.settle(new Date(Date.now() + 24 * 3600_000));
    }
    const runs = await s.runs();
    expect(runs).toHaveLength(1 + INTERRUPTED_PREPARATION_RETRY_MAX_ATTEMPTS);
    expect(runs.every(r => r.status === "failed" && r.resultJson?.failureCause === "40P01")).toBe(true);
    expect(s.turns).toEqual([]);
  }, 240_000);
});
