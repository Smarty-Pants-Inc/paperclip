// Fork: in a chat a person's start falls before its turn, and the person writes again, at once or after something else has happened there. That start brings
// all of this person's messages that no turn has had. Real queue, worker, PostgreSQL, executor and Runner; sandbox and model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companyMemberships, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { chatCompletionDeliveryService } from "../chat-completion-delivery.js";
import { unansweredHandedInputs } from "../conversation-owed-input.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { hasOwnerChatInstructionAuthority } from "../owner-chat-instruction-authority.js";
import { settleStartupStop } from "../person-stop-before-turn.js";
import { requestTaskRetry } from "../task-retry.js";

const HELD = 340_002;

describeEmbeddedPostgres("a chat message whose start fell before its turn", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, ben: string, falls = 0;
  let A: string, B: string, C: string;
  let releaseWorkspace: Promise<void> | undefined, beforeSelection: (() => Promise<void>) | undefined;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    // A server that is gone is known to be gone after this time, instead of 90 seconds.
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    beforeSelection = undefined;
    const name = expect.getState().currentTestName!;
    t = await refusingSandboxTask(fixture, { codex: name.includes("Codex"),
      beforeNativeRuntimeSelection: async () => { await beforeSelection?.(); },
      beforeRunAttempt: name.includes("busy workspace") ? undefined : async () => { await releaseWorkspace; } });
    // Recovery sweeps the shared database. A turn from another chat must not count as this person's input.
    A = `Check April too. ${t.issueId}`;
    B = `Count the crates. ${t.issueId}`;
    C = `Check May as well. ${t.issueId}`;
    ben = randomUUID();
    await t.db.insert(authUsers).values({ id: ben, name: "Ben", email: `${ben}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: ben, principalType: "user", status: "active", membershipRole: "owner" });
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    t.provider.refusePack = phase => phase === "extract" && falls > 0 && falls-- > 0 && 1;
  });
  afterEach(() => t?.close());

  async function say(who: string, body: string, wakeup: (...wake: Parameters<typeof t.heartbeat.wakeup>) => Promise<unknown> = t.heartbeat.wakeup) {
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: who, body }).returning();
    await wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: who,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id,
        source: "issue.comment", wakeReason: "issue_commented" } });
    return comment!.id;
  }
  /** As the page's chat sends it: with a receipt that lets the agent do what its own person asks for there. */
  async function sayOnThePage(who: string, body: string) {
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: who, body, clientRequestId: randomUUID() }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: who, idempotencyKey: `conversation-comment:${comment!.id}`,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
  }
  const last = async () => (await t.drain()).at(-1)!;
  /** All that the server still does by itself, also an hour from now. */
  const settled = () => expect.poll(async () => { const later = new Date(Date.now() + 3_600_000); await settleUnrecoverableExecutions(t.db, later); await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(later); await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    return (await t.drain()).filter(run => ["queued", "running", "scheduled_retry"].includes(run.status)).length; }, { timeout: 90_000, interval: 1_000 }).toBe(0);
  /** One good turn; then this many starts fall as they unpack a new Runner. */
  async function begun(count: number) {
    await say(t.owner, "Check March.");
    expect(await last()).toMatchObject({ status: "succeeded" });
    await t.upgradePack();
    falls = count;
  }
  async function fell(who: string, body: string) {
    const id = await say(who, body);
    expect((await last()).error).toContain("runner_remote_provider_archive_extract_failed");
    return id;
  }
  /** A task that the chat had handed on is done, and the agent is to report it. */
  async function reports() {
    const taskId = randomUUID();
    await t.db.insert(issues).values({ id: taskId, companyId: t.companyId, title: "Count the ledgers", status: "in_progress", responsibleUserId: t.owner, createdByAgentId: t.agentId });
    await t.db.insert(chatTaskHandoffs).values({ companyId: t.companyId, taskId, conversationId: t.issueId, agentId: t.agentId, sessionGeneration: 0 });
    await issueService(t.db).update(taskId, { status: "done" });
    const [due] = await t.db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.taskId, taskId));
    await chatCompletionDeliveryService(t.db, { wakeup: t.heartbeat.wakeup as never }).deliver(due!.id);
  }
  async function report() {
    await reports();
    const run = await last();
    expect(run.contextSnapshot).toMatchObject({ wakeReason: "chat_task_completed" });
    return run.status;
  }
  /** The database ends one of two transactions that wait for each other, here so many times the one in which a run takes the chat. */
  const deadlocks = (times: number) => t.db.execute(sql.raw(`create sequence deadlocks; create function deadlock() returns trigger language plpgsql as $$ begin
    if nextval('deadlocks') <= ${times} then raise exception 'deadlock detected' using errcode = '40P01'; end if; return new; end $$;
    create trigger deadlock before update on issues for each row when (new.checkout_run_id is not null and new.checkout_run_id is distinct from old.checkout_run_id) execute function deadlock()`));
  const noDeadlocks = () => t.db.execute(sql.raw("drop trigger deadlock on issues; drop function deadlock; drop sequence deadlocks"));
  /** `then` happens while `begin` stands still at its first such write. */
  async function during(write: string, when: string, begin: () => unknown, then: () => unknown) {
    await t.db.execute(sql.raw(`create or replace function holds_write() returns trigger language plpgsql as $$ begin perform pg_advisory_xact_lock(${HELD}); return new; end $$;
      create trigger holds_write before ${write} for each row when (${when}) execute function holds_write()`));
    await t.db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(${HELD})`);
      void begin();
      await expect.poll(async () => [...await t.db.execute(sql`select 1 from pg_locks where locktype = 'advisory' and objid = ${HELD} and not granted`)].length, { timeout: 60_000 }).toBeGreaterThan(0);
      await then();
    });
    await t.db.execute(sql.raw(`drop trigger holds_write on ${write.split(" ").at(-1)}`));
  }
  const waiting = async () => (await t.db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.agentId} = ${t.agentId} and ${agentWakeupRequests.status} = 'deferred_issue_execution'`)).length;
  /** Hold the reply until the server, not just the stand-in, has seen the turn start. */
  async function duringTurn(begin: () => Promise<unknown>, write: (runId: string) => Promise<void>) {
    const known = (await t.turns()).length;
    await t.hold("answer");
    let ended: Promise<unknown> | undefined;
    try {
      ended = begin().then(() => t.drain());
      await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBeGreaterThan(known);
      const atWork = (await t.runs()).find(run => run.status === "running")!;
      await expect.poll(async () => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, atWork.id))).some(e => e.type === "turn.started"), { timeout: 60_000 }).toBe(true);
      await write(atWork.id);
      await t.release("answer");
      await ended;
      expect((await t.runs()).find(run => run.id === atWork.id)?.status).toBe("succeeded");
      return atWork.id;
    } finally { await t.release("answer"); await ended; }
  }
  async function waitsBehind(begin: () => Promise<unknown>, who: string, body: string) {
    // Even a report can take live input. Choose Queue so this case exercises promotion, not steering.
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { chatDelivery: "queue" } } }).where(eq(agents.id, t.agentId));
    const already = await waiting();
    await duringTurn(begin, async () => {
      await say(who, body);
      expect(await waiting()).toBe(already + 1);
    });
    expect((await t.steers()).some(step => step.text?.includes(body))).toBe(false);
  }
  /** The person presses Stop while the next start still sends its files. `givesBack`: the first half of the page's Stop, which returns the messages; the start then falls before the
   * second half, which cancels it. */
  function stopsTheNextStart(givesBack = false) {
    let press: Promise<unknown> | undefined;
    t.provider.refuse = async ({ direction }) => {
      if (direction !== "in" || press) return false;
      press = t.runs().then(async runs => {
        const run = runs.filter(run => run.status === "running").at(-1)!;
        await (givesBack ? settleStartupStop(t.db, run, { userId: t.owner, pressedAt: new Date().toISOString() }) : t.heartbeat.cancelRun(run.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } }));
      });
      await expect.poll(async () => (await t.runs()).some(run => Object.keys(run.resultJson ?? {}).some(key => /ancellation|cancelledBy/.test(key))), { timeout: 20_000 }).toBe(true);
      return true;
    };
  }
  /** Another server claims the run of A and dies, before that run has a sandbox or, `later`, just before the Runner is chosen for it. This one
   * sees it, and `atOnce` happens before it plans its own next start for A. */
  async function diesAtTheClaim(later: boolean, atOnce: () => Promise<unknown>) {
    const other = await t.otherServer(), kill = () => other.child.kill("SIGKILL"), begin = () => say(t.owner, A, other.wakeup).catch(() => undefined);
    await (later ? during("update on heartbeat_runs", "old.runtime_mode = 'legacy' and new.runtime_mode = 'native'", begin, kill) : during("insert on environment_leases", "true", begin, kill));
    let gone = false, passes!: Promise<void>;
    const look = async () => { while (!gone) { await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }); await new Promise(done => setTimeout(done, 250)); } };
    // Admit the next message while the reaper is stopped, but let the reaper release the dead
    // controller's workspace before the carrier tries to use it. Otherwise this tests workspace_busy.
    let release!: () => void;
    releaseWorkspace = new Promise<void>(resolve => { release = resolve; });
    try {
      await during(...(later ? ["update on agent_wakeup_requests", "new.status = 'failed'"] : ["update on heartbeat_runs", "new.status = 'failed' and old.status = 'failed'"]) as [string, string],
        () => { passes = look(); }, async () => { gone = true; await atOnce(); });
      await passes;
    } finally { gone = true; release(); releaseWorkspace = undefined; }
    const runs = await t.runs(), lost = runs.find(run => run.errorCode === "process_lost");
    expect(lost?.runtimeMode).toBe("legacy");
    return runs.find(run => run.retryOfRunId === lost!.id)?.status;
  }
  /** Which of these messages each turn was asked for, in their order there. */
  async function asked() {
    return (await t.turns()).map(turn => [A, B, C].filter(words => turn.text!.includes(words)).sort((a, b) => turn.text!.indexOf(a) - turn.text!.indexOf(b))).filter(words => words.length);
  }
  /** A and C came in one turn, in their order, and never again. Nobody hears another person's words. */
  async function onceTogether(who: string) {
    await settled();
    await say(who, "Thanks.");
    await settled();
    expect((await asked()).filter(words => words[0] !== B)).toEqual([[A, C]]);
  }

  boxIt.each(["another person's start falls", "another person is answered", "the chat's own person writes to another's", "a report comes in", "a report falls"] as const)("is brought along after %s", async what => {
    const [one, two] = what.includes("another's") ? [ben, t.owner] : [t.owner, ben], falling = !what.endsWith("answered") && !what.endsWith("comes in");
    await begun(falling ? 2 : 1);
    await fell(one, A);
    if (what.includes("report")) expect(await report()).toBe(falling ? "failed" : "succeeded");
    else if (falling) await fell(two, B);
    else { await say(two, B); expect((await last()).status).toBe("succeeded"); }
    await say(one, C);
    await onceTogether(one);
  }, 240_000);

  // For Pi the server puts such a message aside by itself, for any other program it doesn't (native-predispatch-input.ts).
  boxIt.each(["Codex, a deadlock at the checkout", "Codex, two deadlocks at the checkout", "Pi, a deadlock at the checkout", "Pi, no sandbox to be had"] as const)("is answered once when its start fell as it was set up: %s", async why => {
    const words = why.includes("two") ? [A, B] : [A], sandbox = why.includes("sandbox");
    if (sandbox) t.provider.refuseAcquire = true;
    else {
      await say(t.owner, "Check March.");
      expect((await last()).status).toBe("succeeded");
      await deadlocks(words.length);
    }
    for (const body of words) { await say(t.owner, body); expect(await last()).toMatchObject({ status: "failed", errorCode: "setup_failed" }); }
    if (!sandbox) await noDeadlocks();
    t.provider.refuseAcquire = false;
    await say(t.owner, C);
    await settled();
    expect(await asked()).toEqual([[...words, C]]);
  }, 240_000);

  boxIt.each(["Codex via the page", "Codex via a comment"])("keeps every message after five failed checkouts: %s", async where => {
    await say(t.owner, "Check March.");
    expect((await last()).status).toBe("succeeded");
    const send = where.endsWith("page") ? sayOnThePage : say;
    const words = [A, B, `Third ${t.issueId}`, `Fourth ${t.issueId}`, `Fifth ${t.issueId}`, C];
    await deadlocks(5);
    try {
      for (const body of words.slice(0, -1)) {
        await send(t.owner, body);
        expect(await last()).toMatchObject({ status: "failed", errorCode: "setup_failed" });
      }
    } finally { await noDeadlocks(); }
    await send(t.owner, C);
    await settled();
    await send(t.owner, "Thanks.");
    await settled();
    const input = (await t.model()).filter(step => step.event === "turn" || step.event === "steer");
    expect(words.map(word => input.filter(step => step.text?.includes(word)).length)).toEqual([1, 1, 1, 1, 1, 1]);
  }, 240_000);

  boxIt.each(["Codex, her own", "Pi, her own", "Codex, another person's"] as const)("goes along with the message that waited behind the start that fell: %s", async whose => {
    const other = whose.includes("another");
    await say(t.owner, "Check March.");
    expect((await last()).status).toBe("succeeded");
    await deadlocks(1);
    let first!: Promise<unknown>;
    await during("update on heartbeat_runs", "old.status = 'running' and new.status = 'failed'", () => { first = say(t.owner, A).then(() => t.drain()); }, async () => {
      await say(other ? ben : t.owner, other ? B : C);
      expect(await t.db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.agentId} = ${t.agentId} and ${agentWakeupRequests.status} = 'deferred_issue_execution'`)).toHaveLength(1);
    });
    await first;
    await settled();
    await noDeadlocks();
    // Another person's message goes alone, and hers comes along with her own next one.
    if (other) { expect(await asked()).toEqual([[B]]); await say(t.owner, C); }
    await onceTogether(t.owner);
  }, 240_000);

  async function beforeReport(what: string) {
    if (what.endsWith("Codex")) {
      await say(t.owner, "Check March.");
      expect((await last()).status).toBe("succeeded");
      await deadlocks(1);
      try {
        const id = await say(t.owner, A);
        expect(await last()).toMatchObject({ status: "failed", errorCode: "setup_failed" });
        return id;
      } finally { await noDeadlocks(); }
    }
    await begun(1);
    return fell(t.owner, A);
  }

  // The run that ends before the waiting message isn't the one that fell, and it ends well.
  boxIt.each(["a report, Pi", "a report, Codex", "another person's turn", "a report, and another person writes", "her own turn"] as const)("goes along with the message that waited behind a turn that ends well: %s", async what => {
    await beforeReport(what);
    if (what === "her own turn") {
      // Her own turn has already taken A along. What waits behind it goes alone.
      await waitsBehind(() => say(t.owner, C), t.owner, B);
      await settled();
      expect(await asked()).toEqual([[A, C], [B]]);
    } else if (what.endsWith("writes")) {
      await waitsBehind(reports, ben, B);
      await settled();
      expect(await asked()).toEqual([[B]]);
      await say(t.owner, C);
    } else await waitsBehind(what.startsWith("another") ? () => say(ben, B) : reports, t.owner, C);
    await onceTogether(t.owner);
  }, 240_000);

  async function checkReplies(reportId: string, messages: string[], answeredBy: string[]) {
    const replies = await t.db.select({ runId: issueComments.createdByRunId }).from(issueComments)
      .where(sql`${issueComments.issueId} = ${t.issueId} and ${issueComments.authorType} = 'agent' and ${issueComments.deletedAt} is null`);
    expect(replies.filter(r => r.runId === reportId)).toHaveLength(1);
    const answers = messages.map(() => [] as string[]);
    for (const { runId } of replies) {
      if (!runId) continue;
      const owed = await unansweredHandedInputs(t.db, t.companyId, t.issueId, messages, runId);
      messages.forEach((id, i) => { if (!owed.includes(id)) answers[i]!.push(runId); });
    }
    expect(answers).toEqual(answeredBy.map(id => [id]));
  }

  const reportCases = ["Pi", "Codex", "Pi after Stop"] as const;
  async function beforeJoin(what: string) {
    if (!what.endsWith("Stop")) return [await beforeReport(what)];
    await begun(0);
    stopsTheNextStart();
    await say(t.owner, A);
    await last();
    return [];
  }

  // The provider acknowledges the steer, but its already prepared report does not answer it.
  // Check the saved replies by run: only the promoted message's reply covers May.
  boxIt.each(reportCases)("answers once when the report takes a live steer: %s", async what => {
    const april = await beforeJoin(what);
    let may!: string;
    const reportId = await duringTurn(reports, async id => {
      may = await say(t.owner, C);
      await expect.poll(async () => (await t.runs()).find(run => run.id === id)?.resultJson?.queuedSteeringAcknowledgements,
        { timeout: 60_000 }).toMatchObject({ [may]: { status: "acknowledged" } });
    });
    await settled();
    await say(t.owner, "Thanks.");
    await settled();
    expect((await t.steers()).filter(step => step.text?.includes(C))).toHaveLength(1);
    expect((await t.steers()).some(step => step.text?.includes(A))).toBe(false);
    expect(await asked()).toEqual(april.length ? [[A, C]] : [[C]]);
    const promoted = (await t.runs()).find(run => run.contextSnapshot?.wakeCommentId === may);
    expect(promoted?.status).toBe("succeeded");
    await checkReplies(reportId, [...april, may], [...april, may].map(() => promoted!.id));
  }, 240_000);

  // May can also arrive before the report opens. Now its saved reply really does cover
  // May, but not the earlier unheard April. Only April can come along with Thanks.
  boxIt.each(reportCases)("answers once when the report opens with the message: %s", async what => {
    const april = await beforeJoin(what);
    let may!: string;
    beforeSelection = async () => {
      beforeSelection = undefined;
      may = await say(t.owner, C);
    };
    await reports();
    await settled();
    const joined = (await t.runs()).find(run => run.contextSnapshot?.wakeReason === "chat_task_completed")!;
    expect(joined.contextSnapshot?.firstTurnQueuedInput).toMatchObject({ commentIds: [may] });
    expect(await asked()).toEqual([[C]]);
    const thanks = await say(t.owner, "Thanks.");
    await settled();
    expect(await asked()).toEqual(april.length ? [[C], [A]] : [[C]]);
    expect((await t.steers()).some(step => step.text?.includes(A) || step.text?.includes(C))).toBe(false);
    const next = (await t.runs()).find(run => run.contextSnapshot?.wakeCommentId === thanks)!;
    await checkReplies(joined.id, [...april, may], [...april.map(() => next.id), joined.id]);
  }, 240_000);

  // What the agent may do for the chat's own person is read from the request of the waiting message, never from the message that comes along.
  boxIt.each([["her own from the page", true], ["her own from elsewhere", false], ["another person's from the page", false]] as const)("leaves the waiting message's own authority as it is, Codex: %s", async (whose, may) => {
    const who = whose.startsWith("another") ? ben : t.owner;
    await say(t.owner, "Check March.");
    expect((await last()).status).toBe("succeeded");
    await deadlocks(1);
    let first!: Promise<unknown>;
    await during("update on heartbeat_runs", "old.status = 'running' and new.status = 'failed'", () => { first = sayOnThePage(who, A).then(() => t.drain()); }, () => (whose.endsWith("page") ? sayOnThePage : say)(who, C));
    await first;
    await settled();
    await noDeadlocks();
    expect(await asked()).toEqual([[A, C]]);
    const run = (await t.runs()).at(-1)!, ask = (userId: string) => hasOwnerChatInstructionAuthority(t.db, { companyId: t.companyId, agentId: t.agentId, runId: run.id, userId });
    expect(run.contextSnapshot?.carriedQuestionCommentIds).toHaveLength(1);
    expect([await ask(t.owner), await ask(ben)]).toEqual([may, false]);
  }, 240_000);

  // The server's own next start for A stands while the start that took A along can still have its turn, and goes on when that one had none.
  boxIt.each(["falls", "falls after the server's own next start came due", "is stopped"] as const)("is answered by the server's own next start when the start that took it along %s", async what => {
    let cameDue = "scheduled_retry";
    await begun(0);
    expect(await diesAtTheClaim(true, async () => {
      if (what === "is stopped") stopsTheNextStart(); else falls = 1;
      let due = what.endsWith("due");
      t.provider.before = async method => {
        if (!due || method !== "environmentExecute") return;
        due = false;
        await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000 }).toBe("scheduled_retry");
        await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
        cameDue = (await t.runs()).at(-1)!.status;
      };
      await say(t.owner, C);
    })).toBe("scheduled_retry");
    await t.drain();
    expect(cameDue).toBe("scheduled_retry");
    expect((await t.runs()).find(run => run.contextSnapshot?.carriedQuestionCommentIds)?.status).toBe("failed");
    await settled();
    expect(await asked()).toEqual([[A]]);
    // C comes with her next message, unless she had stopped it.
    await say(t.owner, "Thanks.");
    await settled();
    expect(await asked()).toEqual(what === "is stopped" ? [[A]] : [[A], [C]]);
  }, 240_000);

  boxIt("keeps both messages when a busy workspace defers the carrier and its replacement falls", async () => {
    await begun(0);
    let may!: string;
    await diesAtTheClaim(true, async () => {
      falls = 1;
      // The server has recorded the failure, but the ended writer's lease is not yet released.
      // Keep its fence live until the carrier sees the occupied workspace.
      const writer = (await t.runs()).find(run => run.errorCode === "process_lost")!;
      const lease = (until: Date | null) => t.db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: until }).where(eq(heartbeatRuns.id, writer.id));
      await lease(new Date(Date.now() + 90_000));
      try {
        may = await say(t.owner, C);
        await expect.poll(async () => (await t.runs()).find(run => run.contextSnapshot?.wakeCommentId === may &&
          !["running", "queued"].includes(run.status))?.errorCode, { timeout: 60_000 }).toBe("workspace_busy");
      } finally { await lease(writer.controllerLeaseExpiresAt); }
    });
    await settled();
    const runs = await t.runs();
    const busy = runs.find(run => run.errorCode === "workspace_busy")!;
    expect(busy).toMatchObject({ status: "cancelled", contextSnapshot: { wakeCommentId: may },
      resultJson: { cancellation: { initiator: { type: "system" } }, executionRecovery: { providerWorkStarted: false } } });
    const retry = runs.find(run => run.retryOfRunId === busy.id);
    expect(retry?.contextSnapshot?.wakeReason).toBe("workspace_busy_retry");
    expect(retry?.error).toContain("runner_remote_provider_archive_extract_failed");
    expect(await asked()).toEqual([[A]]);
    await say(t.owner, "Thanks.");
    await settled();
    expect(await asked()).toEqual([[A], [C]]);
    expect((await t.steers()).some(step => step.text?.includes(A) || step.text?.includes(C))).toBe(false);
  }, 240_000);

  // Her Stop gives both messages back to her: they are hers to send again.
  boxIt("is not sent by the server's own next start when a Stop of the start that took it along gave it back", async () => {
    await begun(0);
    expect(await diesAtTheClaim(true, async () => { stopsTheNextStart(true); await say(t.owner, C); })).toBe("scheduled_retry");
    await t.drain();
    const stopped = (await t.runs()).find(run => run.contextSnapshot?.carriedQuestionCommentIds)!;
    expect((stopped.resultJson?.personStop as { returned?: string[] }).returned).toHaveLength(2);
    await settled();
    await say(t.owner, "Thanks.");
    await settled();
    expect(await asked()).toEqual([]);
  }, 240_000);

  boxIt.each(["at once", "at once, in a new chat", "at once, and the server's own next start comes too", "when the server's own next start is planned"] as const)("is answered once when the server died at its claim and the person writes again %s", async when => {
    const planned = when.endsWith("planned"), later = when.endsWith("too");
    if (!when.endsWith("new chat")) await begun(0);
    expect(await diesAtTheClaim(later, async () => { if (!planned) await say(t.owner, C); })).toBe(planned || later ? "scheduled_retry" : undefined);
    if (!planned) return onceTogether(t.owner);
    await say(t.owner, C);
    await settled();
    expect(await asked()).toEqual([[A], [C]]);
  }, 240_000);

  boxIt.each(["it was stopped", "it was deleted", "a Retry answered it", "a new conversation began", "its turn had begun and was cut",
    "it was stopped and the next one waits behind a report", "/new waits behind a report"] as const)("is not brought along when %s", async what => {
    const cut = what.endsWith("cut"), stopped = what.includes("stopped"), waits = what.endsWith("behind a report"), fresh = what.includes("new conversation");
    await begun(cut || stopped ? 0 : 1);
    if (cut) await t.cutNextTurn();
    if (stopped) {
      stopsTheNextStart();
    }
    if (cut || stopped) { await say(t.owner, A); await last(); }
    else {
      const id = await fell(t.owner, A);
      if (what.includes("deleted")) await t.db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, id));
      if (fresh) await t.db.update(issues).set({ conversationSessionGeneration: 1 }).where(eq(issues.id, t.issueId));
      if (what.includes("Retry")) {
        const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "session", observedRunId: (await last()).id, idempotencyKey: randomUUID() });
        await t.heartbeat.resumeTaskRetry(t.companyId, receipt.requestId!);
        expect((await last()).status).toBe("succeeded");
      }
    }
    if (waits) await waitsBehind(reports, t.owner, stopped ? C : "/new");
    else if (!fresh) await report();
    if (what.startsWith("/new")) await settled();
    if (!waits || !stopped) await say(t.owner, C);
    await settled();
    const heard = (await asked()).flat();
    expect(heard.filter(words => words === A)).toHaveLength(what.includes("Retry") || cut ? 1 : 0);
    expect(heard.filter(words => words === C)).toHaveLength(1);
  }, 240_000);

  boxIt("is brought once when two servers take the next messages at the same time", async () => {
    await begun(2);
    await fell(t.owner, A);
    await fell(ben, "Mind the gap.");
    const other = await t.otherServer();
    await Promise.all([say(t.owner, B), say(t.owner, C, other.wakeup)]);
    await settled();
    expect((await asked()).flat().sort()).toEqual([A, B, C].sort());
  }, 240_000);
});
