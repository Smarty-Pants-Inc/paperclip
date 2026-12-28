// Fork: in a chat a person's start falls before its turn, and the person writes again, at once or after something else has happened there. That start brings
// all of this person's messages that no turn has had. Real queue, worker, PostgreSQL, executor and Runner; sandbox and model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agentWakeupRequests, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companyMemberships, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { chatCompletionDeliveryService } from "../chat-completion-delivery.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { requestTaskRetry } from "../task-retry.js";

const A = "Check April too.", B = "Count the crates.", C = "Check May as well.", HELD = 340_002;

describeEmbeddedPostgres("a chat message whose start fell before its turn", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, ben: string, falls = 0;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    // A server that is gone is known to be gone after this time, instead of 90 seconds.
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    t = await refusingSandboxTask(fixture, { codex: expect.getState().currentTestName!.includes("Codex") });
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
  /** A task that the chat had handed on is done, and the agent reports it. */
  async function report() {
    const taskId = randomUUID();
    await t.db.insert(issues).values({ id: taskId, companyId: t.companyId, title: "Count the ledgers", status: "in_progress", responsibleUserId: t.owner, createdByAgentId: t.agentId });
    await t.db.insert(chatTaskHandoffs).values({ companyId: t.companyId, taskId, conversationId: t.issueId, agentId: t.agentId, sessionGeneration: 0 });
    await issueService(t.db).update(taskId, { status: "done" });
    const [due] = await t.db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.taskId, taskId));
    await chatCompletionDeliveryService(t.db, { wakeup: t.heartbeat.wakeup as never }).deliver(due!.id);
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
  /** Another server claims the run of A and dies, before that run has a sandbox or, `later`, just before the Runner is chosen for it. This one
   * sees it, and `atOnce` happens before it plans its own next start for A. */
  async function diesAtTheClaim(later: boolean, atOnce: () => Promise<unknown>) {
    const other = await t.otherServer(), kill = () => other.child.kill("SIGKILL"), begin = () => say(t.owner, A, other.wakeup).catch(() => undefined);
    await (later ? during("update on heartbeat_runs", "old.runtime_mode = 'legacy' and new.runtime_mode = 'native'", begin, kill) : during("insert on environment_leases", "true", begin, kill));
    let gone = false, passes!: Promise<void>;
    const look = async () => { while (!gone) { await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }); await new Promise(done => setTimeout(done, 250)); } };
    await during(...(later ? ["update on agent_wakeup_requests", "new.status = 'failed'"] : ["update on heartbeat_runs", "new.status = 'failed' and old.status = 'failed'"]) as [string, string],
      () => { passes = look(); }, async () => { gone = true; await atOnce(); });
    await passes;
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

  boxIt.each(["at once", "at once, in a new chat", "at once, and the server's own next start comes too", "when the server's own next start is planned"] as const)("is answered once when the server died at its claim and the person writes again %s", async when => {
    const planned = when.endsWith("planned"), later = when.endsWith("too");
    if (!when.endsWith("new chat")) await begun(0);
    expect(await diesAtTheClaim(later, async () => { if (!planned) await say(t.owner, C); })).toBe(planned || later ? "scheduled_retry" : undefined);
    if (!planned) return onceTogether(t.owner);
    await say(t.owner, C);
    await settled();
    expect(await asked()).toEqual([[A], [C]]);
  }, 240_000);

  boxIt.each(["it was stopped", "it was deleted", "a Retry answered it", "a new conversation began", "its turn had begun and was cut"] as const)("is not brought along when %s", async what => {
    const cut = what.endsWith("cut"), stopped = what.endsWith("stopped"), fresh = what.includes("new conversation");
    await begun(cut || stopped ? 0 : 1);
    if (cut) await t.cutNextTurn();
    if (stopped) {
      // The person presses Stop while the start still sends its files.
      let press: Promise<unknown> | undefined;
      t.provider.refuse = async ({ direction }) => {
        if (direction !== "in" || press) return false;
        press = t.runs().then(runs => t.heartbeat.cancelRun(runs.at(-1)!.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } }));
        await expect.poll(async () => Object.keys((await t.runs()).at(-1)!.resultJson ?? {}).some(key => /ancellation|cancelledBy/.test(key)), { timeout: 20_000 }).toBe(true);
        return true;
      };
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
    if (!fresh) await report();
    await say(t.owner, C);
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
