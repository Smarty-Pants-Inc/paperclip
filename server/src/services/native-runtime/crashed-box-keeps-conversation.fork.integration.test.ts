// Fork: a sandbox crashes in the middle of a turn and is not reachable for so long that the server gives the turn up. Then it is
// back with its disk, and nothing runs in it any more. The turn was never saved; the turns before it are. What follows used to
// begin a new conversation, whether the person wrote or the server went on by itself. Real queue, worker, PostgreSQL, object store,
// executor and Runner; only the provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { existsSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { authUsers, companyMemberships, environmentLeases, environments, heartbeatRunEvents, issueComments, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { startSharedServerWork } from "../../__tests__/helpers/shared-server-work.fork.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Please go on.", CUT = "Your last turn was cut off when the sandbox stopped, and you don't remember it.";
const ELSEWHERE = "it may already have acted elsewhere: comments, pull requests, messages.";
const PERSON = "The agent’s computer stopped in the middle of the last answer. Your agent goes on, but doesn’t remember what it did there. The files are still in place, but some may be half done.";

describeEmbeddedPostgres("a sandbox that crashed in the middle of a turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 4);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    // Nobody else's processes: one that another test file left behind would keep the server from proving that the old Runner has ended.
    t = await refusingSandboxTask(fixture, { ownProcesses: true });
    t.provider.reopenRecordedFolder = true;
    resetBacklogContinuationPacingForTests(t.db);
  });
  afterEach(async () => { await t?.close(); });

  /** One finished turn, saved; then a turn that has begun when every process in the sandbox is gone at once. */
  async function crash(inTheSilence?: () => Promise<unknown>, cold = false, /** Answered after that turn, and in no save. */ unsaved: string[] = []) {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 15_000 }).toContain("current");
    // Nobody wrote for a while: the session was closed. The next turn begins with a Runner of its own, which put the saved one's state away.
    if (cold) expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
    let refused = 0;
    if (unsaved.length) t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/") && ++refused > 0;
    for (const words of unsaved) {
      await t.say(words);
      const answered = (await t.drain()).at(-1)!;
      expect(answered.status, answered.error ?? words).toBe("succeeded");
    }
    if (unsaved.length) await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
    await t.endlessNextTurn();
    void t.say("Check April too.").catch(() => undefined);
    await expect.poll(async () => {
      const run = (await t.runs())[1 + unsaved.length];
      return run ? (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "turn.started")))).length : 0;
    }, { timeout: 60_000 }).toBeGreaterThan(0);
    const [box] = [...t.boxes.values()], cut = async () => (await t.runs())[1 + unsaved.length]!;
    t.provider.outage = true;
    box!.halt();
    box!.cut();
    await expect.poll(async () => (await cut()).status, { timeout: 180_000, interval: 500 }).not.toBe("running");
    expect((await cut()).status).toBe("failed");
    await inTheSilence?.();
    t.provider.outage = false;
    t.provider.refuse = () => false;
    const at = new Date();
    // The provider started the sandbox again, with the same disk.
    t.provider.lastReboot = () => at;
    t.provider.files = () => "whole";
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    return { first: first!, box: box!, at };
  }

  /** The server works by itself until another turn reached the model. Not over ten minutes ahead: then it gives the folder up too, and starts in another sandbox. */
  async function next(ms: number) {
    const before = (await t.turns()).length;
    await serverWorksUntil(t, async () => (await t.turns()).length > before, ms);
    const runs = await t.runs(), opens = await t.opens(), turns = await t.turns();
    const told = (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")))).map(row => row.body);
    return { opens, last: runs.at(-1)!, said: turns.at(-1)!, more: turns.length - before, told, seen: [...runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} `
      + `fresh=${run.contextSnapshot?.forceFreshSession} source=${run.contextSnapshot?.source} ${run.error ?? ""}`),
    ...(await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId))).map(lease => `lease of ${lease.heartbeatRunId} ${lease.status} ${lease.failureReason ?? "-"} box=${lease.providerLeaseId} ${JSON.stringify([lease.metadata?.sandboxLeaseAcquisition, lease.metadata?.remoteExecutionTermination, lease.metadata?.reusableSandboxKeptAfterReplacement, lease.metadata?.reuseLease])}`),
    ...(await t.holds()).map(hold => `hold ${hold.cause} ${hold.status} ${hold.outcome ?? "-"}`), `opens=${JSON.stringify(opens)}`, `told=${JSON.stringify(told)}`].join("\n") };
  }
  const putAside = (box: { outside: (path: string) => string }) => existsSync(box.outside("/box"))
    ? readdirSync(box.outside("/box"), { recursive: true }).map(String).filter(name => /\/sessions\/[0-9a-f]{64}\.[^/]+$/.test(name)) : [];

  const sayAsAnother = async (body: string) => {
    const id = randomUUID();
    await t.db.insert(authUsers).values({ id, name: "Colleague", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "owner" });
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: id, body }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: id,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
  };
  const retry = async () => t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run", failedRunId: (await t.runs())[1]!.id,
    requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId } } as never);

  boxIt.each(["the person writes", "the person wrote in the silence", "the person presses Retry", "nobody writes", "the turn that was cut had begun after a pause", "nobody writes, and the turn that was cut had begun after a pause"])("goes on in the same conversation from the last saved turn when %s", async who => {
    const { first, box, at } = await crash(who === "the person wrote in the silence" ? () => t.say(WORDS) : undefined, who.endsWith("after a pause"));
    // The provider's record does not name every crash. The sandbox itself knows since when it is up.
    if (who === "the person presses Retry") {
      t.provider.lastReboot = () => undefined;
      t.provider.upSince = () => at;
    }
    // The disk is still being loaded at the first look, as it is for about two minutes after a crash.
    let looks = 0;
    if (who === "the person writes") t.provider.files = () => looks++ ? "whole" : "loading";
    // Every file reads right meanwhile, so nobody waits longer than a minute for it.
    if (who === "nobody writes") t.provider.files = () => "loading";
    if (who === "the person writes" || who === "the turn that was cut had begun after a pause") await t.say(WORDS);
    if (who === "the person presses Retry") await retry();
    const { opens, last, said, more, told, seen } = await next(240_000);
    expect(more, seen).toBe(1);
    expect(last.status, seen).toBe("succeeded");
    expect.soft((await t.runs()).filter(run => run.errorCode === "native_continuation_requires_reconciliation"), "at the first try").toEqual([]);
    expect.soft(opens.filter(open => open.event === "start"), seen).toHaveLength(1);
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft(said.before, "it knows the saved turn").toBe(1);
    expect.soft(said.text).toContain(CUT);
    expect.soft(said.text).toContain(ELSEWHERE);
    expect.soft(said.text, "every other turn is saved").not.toContain("before it either");
    expect.soft(said.text, "the words of the turn that was cut").toContain("Check April too.");
    if (who === "the person writes" || who === "the person wrote in the silence") expect.soft(said.text).toContain(WORDS);
    expect.soft(told.filter(body => body === PERSON), seen).toHaveLength(1);
    expect.soft([...t.boxes.values()], "in the same sandbox").toEqual([box]);
    expect.soft(putAside(box), "what the crashed Runner left is kept beside it").toHaveLength(1);
  }, 420_000);

  boxIt.each([["one answer", ["Check February."], "the answer before it either.", " what it did there, or the answer before that. The files"],
    ["two answers", ["Check February.", "Check January."], "the 2 answers before it either.", " what it did there, or the 2 answers before that. The files"]] as const)(
    "names %s before it that no save has either", async (_how, unsaved, agent, person) => {
      await crash(undefined, false, [...unsaved]);
      await t.say(WORDS);
      const { last, said, told, seen } = await next(240_000);
      expect(last.status, seen).toBe("succeeded");
      expect(said.before, "it knows the saved turn").toBe(1);
      expect.soft(said.text).toContain(`${CUT} You don't remember ${agent}`);
      expect.soft(said.text).toContain(ELSEWHERE);
      for (const words of unsaved) expect.soft(said.text, "and what was said in it").toContain(words);
      expect.soft(told.filter(body => body.startsWith("The agent’s computer") && body.includes(person)), seen).toHaveLength(1);
    }, 420_000);

  boxIt.each(["started again", "goes on from the same boot"])("never destroys the sandbox with the turn that was cut, also when its settings change after the next good turn: it %s", async how => {
    const { box } = await crash(), [id] = [...t.boxes.keys()], sameBoot = how !== "started again";
    if (sameBoot) Object.assign(t.provider, { lastReboot: () => undefined, upSince: () => new Date(0) });
    await t.say(WORDS);
    const { last, seen } = await next(240_000);
    expect(last.status, seen).toBe("succeeded");
    expect(last.runnerProfileJson?.lastSavedTurn, seen).toMatchObject({ sandbox: sameBoot ? "reaped" : "restarted" });
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .filter(row => row.status === "current").map(row => row.runId), { timeout: 20_000 }).toEqual([last.id]);
    expect(putAside(box)).toHaveLength(1);
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    await t.say("Now check May.");
    await t.drain();
    expect(await t.heard("Now check May.")).toBe(1);
    expect((await t.turns()).at(-1)!.before, "the conversation goes on").toBe(2);
    expect([...t.boxes.keys()].filter(other => other !== id), "in another sandbox").toHaveLength(1);
    // Days later nobody has come back to it.
    const old = eq(environmentLeases.providerLeaseId, id!);
    await expect.poll(async () => {
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 72 * 60 * 60_000) }).where(old);
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      return t.running.has(id!);
    }, { timeout: 60_000, interval: 1_000 }).toBe(false);
    for (let pass = 0; pass < 3; pass++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    expect(t.boxes.has(id!), "it is stopped, and its disk is there").toBe(true);
    expect(putAside(box)).toHaveLength(1);
  }, 420_000);

  // No restart is on record there. But the Runner and its tools have left a receipt that they ended, and every file is there.
  boxIt.each(["the provider says nothing about a restart", "the sandbox last started before the turn", "the run itself woke the sandbox, says its provider", "the run itself woke the sandbox, says the sandbox"])("goes on from the last saved turn when %s, because the old Runner is proved to have ended", async how => {
    const { first, box, at } = await crash();
    await expect.poll(() => box.runners(), { timeout: 30_000 }).toBe(0);
    if (how === "the provider says nothing about a restart") t.provider.lastReboot = () => undefined;
    if (how === "the sandbox last started before the turn") t.provider.lastReboot = () => new Date(at.getTime() - 3_600_000);
    if (how.startsWith("the run itself woke")) {
      // The sandbox slept. It is up since the run asked for it, a moment before its turn began, and never stopped since: only its Runner did.
      const run = (await t.runs())[1]!;
      const [turn] = await t.db.select({ at: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "turn.started")));
      const woken = new Date((run.startedAt!.getTime() + turn!.at.getTime()) / 2);
      expect(woken.getTime()).toBeGreaterThan(run.startedAt!.getTime());
      t.provider.lastReboot = () => how.endsWith("provider") ? woken : undefined;
      t.provider.upSince = () => woken;
    }
    await t.say(WORDS);
    const { more, last, opens, told, said, seen } = await next(240_000);
    expect(more, seen).toBe(1);
    expect(last.status, seen).toBe("succeeded");
    expect(opens.filter(open => open.event === "start"), seen).toHaveLength(1);
    expect(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect(said.before, "it knows the saved turn").toBe(1);
    expect(said.text).toContain(WORDS);
    expect(said.text, "the words of the turn that was cut").toContain("Check April too.");
    expect(told, seen).toHaveLength(1);
  }, 420_000);

  boxIt.each(["files are missing after the restart",
    "the provider does not say whether every file is there", "files are still loading after a restart that only the sandbox knows of", "another person writes",
    "a history store is ahead of the save"])("begins a new conversation when %s", async how => {
    // Pi would begin no turn there: the store holds what the cut turn did.
    if (how.startsWith("a history store")) await t.db.update(environments).set({ config: sql`${environments.config} || '{"piHistoryConfig":"00000000-0000-4000-8000-000000000001"}'::jsonb` })
      .where(eq(environments.name, `Box ${t.issueId}`));
    const { box, at } = await crash();
    if (how === "files are missing after the restart") t.provider.files = () => "missing";
    if (how === "the provider does not say whether every file is there") t.provider.files = () => undefined;
    if (how.startsWith("files are still loading")) {
      t.provider.lastReboot = () => undefined;
      t.provider.upSince = () => at;
      t.provider.files = () => "loading";
    }
    if (how === "another person writes") await sayAsAnother(WORDS);
    else await t.say(WORDS);
    const { more, last, opens, told, said, seen } = await next(240_000);
    expect(more, seen).toBe(1);
    expect(last.status, seen).toBe("succeeded");
    expect(opens.map(open => open.event), seen).toEqual(["start", "start"]);
    expect(said.text).toContain(WORDS);
    expect(said.text).not.toContain(CUT);
    expect(told.filter(body => body === PERSON)).toEqual([]);
    expect(putAside(box)).toEqual([]);
  }, 420_000);

  // The other side of that: history-step-back.fork.ts.
  boxIt("goes on from the last saved turn when the history store may go back with it", async () => {
    vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "1");
    try {
      await t.stampsHistory();
      await t.db.update(environments).set({ config: sql`${environments.config} || '{"piHistoryConfig":"00000000-0000-4000-8000-000000000001"}'::jsonb` })
        .where(eq(environments.name, `Box ${t.issueId}`));
      const { first, box } = await crash();
      await t.say(WORDS);
      const { more, last, said, opens, told, seen } = await next(240_000);
      expect(more, seen).toBe(1);
      expect(last.status, seen).toBe("succeeded");
      expect(last.nativeSessionId, seen).toBe(first.nativeSessionId);
      expect(said.before, seen).toBe(1);
      expect(last.runnerProfileJson?.historyContinueAfter).toEqual({ sessionId: opens[0]!.thread, runId: first.id, receiptVersionId: `v-${first.id}`,
        box: "kept", boxId: [...t.boxes].find(([, held]) => held === box)![0] });
      expect(told.filter(body => body === PERSON), seen).toHaveLength(1);
    } finally { vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", ""); }
  }, 420_000);

  boxIt.each(["nobody writes", "the person writes again"])("goes back to the same turn once more when the start that went back fell while it opened the conversation: %s", async who => {
    const { first } = await crash(), pinned = async () => (await t.runs()).filter(run => run.runnerProfileJson?.lastSavedTurn);
    await t.holdNextResume();
    await t.say(WORDS);
    await serverWorksUntil(t, async () => (await pinned())[0]?.status === "failed", 240_000);
    const [fallen] = await pinned();
    expect(fallen).toMatchObject({ errorCode: "native_provider_process_crashed", resultJson: { providerCrash: { failedStage: "thread_open" } } });
    expect(await t.heard(WORDS), "no turn began in it").toBe(0);
    if (who === "the person writes again") await t.say("And June, please.");
    const { opens, last, said, more, told, seen } = await next(240_000);
    expect(more, seen).toBe(1);
    expect(last, seen).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId,
      runnerProfileJson: { lastSavedTurn: { savedRunId: first.id, retry: { failedRunId: fallen!.id }, sandbox: "restarted", answers: 0 } } });
    expect.soft(opens.filter(open => open.event === "start"), "one conversation").toHaveLength(1);
    expect.soft(said.before, "it knows the saved turn").toBe(1);
    expect.soft(said.text, "it is told of the turn that was cut").toContain(CUT);
    expect.soft(said.text).toContain("Check April too.");
    expect.soft(said.text).toContain(WORDS);
    if (who === "the person writes again") expect.soft(said.text).toContain("And June, please.");
    expect.soft(told.filter(body => body === PERSON), "the person hears it once").toHaveLength(1);
  }, 420_000);

  boxIt("goes on at the second try when the save did not reach the sandbox at the first", async () => {
    const { first } = await crash();
    let refused = 0;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && refused++ < 1;
    await t.say(WORDS);
    const { opens, last, said, told, seen } = await next(240_000);
    expect(refused, "the save was refused on its way").toBeGreaterThan(0);
    expect(last.status, seen).toBe("succeeded");
    expect(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect(opens.filter(open => open.event === "start"), seen).toHaveLength(1);
    expect(said.before).toBe(1);
    expect(await t.heard(WORDS), seen).toBe(1);
    expect(told.filter(body => body === PERSON), seen).toHaveLength(1);
  }, 420_000);

  // That start has put its own Runner state into the sandbox, where the next one expects the conversation's.
  boxIt.each(["one server process", "several"])("goes on from the last saved turn when a person stopped the first start that went back to it, %s", async processes => {
    const { first } = await crash();
    const several = processes === "several";
    if (several) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const end = several ? await startSharedServerWork(t.db, t.heartbeat, t.pluginWorkerManager, fixture.current.temporary.connectionString) : async () => {};
    try {
      await t.holdNextResume();
      const opened = (await t.opens()).length;
      const saying = t.say("Check May.").catch(() => undefined);
      await serverWorksUntil({ ...t, drain: t.runs }, async () => (await t.opens()).length > opened, 120_000);
      expect((await t.opens()).slice(opened).map(open => open.event)).toEqual(["resume"]);
      const slow = (await t.runs()).at(-1)!;
      const app = express();
      app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never; next(); });
      app.use("/api", express.json(), agentRoutes(t.db));
      expect((await request(app).post(`/api/heartbeat-runs/${slow.id}/cancel`).send({})).status).toBe(200);
      await saying;
      await t.say(WORDS);
      const { opens, last, said, told, seen } = await next(240_000);
      expect(last.status, seen).toBe("succeeded");
      expect(await t.heard(WORDS), seen).toBe(1);
      expect(opens.filter(open => open.event === "start"), seen).toHaveLength(1);
      expect(last.nativeSessionId, seen).toBe(first.nativeSessionId);
      expect(said.before, seen).toBe(1);
      expect(said.text, seen).toContain(CUT);
      expect(told.filter(body => body === PERSON), seen).toHaveLength(1);
    } finally {
      await end();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined);
    }
  }, 480_000);

  boxIt("answers the message in a new conversation when the save can't be opened", async () => {
    await crash();
    // Every copy of the save arrives damaged: in the store and on this server.
    await t.db.update(nativeHarnessBackups).set({ manifestSha256: `sha256:${"0".repeat(64)}` }).where(eq(nativeHarnessBackups.issueId, t.issueId));
    for (const name of readdirSync(t.controller, { recursive: true }).map(String)) {
      if (name.includes("failover-backups") && name.endsWith("runner-state.json")) writeFileSync(join(t.controller, name), "{}");
    }
    await t.say(WORDS);
    const { opens, last, seen } = await next(240_000);
    expect(last.status, seen).toBe("succeeded");
    expect(await t.heard(WORDS), seen).toBe(1);
    expect(opens.map(open => open.event), seen).toEqual(["start", "start"]);
  }, 420_000);

  boxIt.each(["this server still has its own copy", "no copy of a turn is left"])("%s, and the store has none", async copies => {
    const { first } = await crash(), own = copies === "this server still has its own copy";
    await t.db.delete(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
    if (!own) for (const name of readdirSync(t.controller, { recursive: true }).map(String)) {
      if (name.endsWith("failover-backups")) rmSync(join(t.controller, name), { recursive: true });
    }
    await t.say(WORDS);
    const { opens, last, told, seen } = await next(240_000);
    expect(last.status, seen).toBe("succeeded");
    expect(opens.map(open => open.event), seen).toEqual(["start", own ? "resume" : "start"]);
    expect(last.nativeSessionId === first.nativeSessionId, seen).toBe(own);
    expect(told.filter(body => body === PERSON), seen).toHaveLength(own ? 1 : 0);
  }, 420_000);

  // Closing a task takes its sandboxes down. This one is still the one in use: its conversation is saved, and the turn that was cut isn't.
  boxIt.each(["done", "cancelled"])("keeps the sandbox with the turn that was cut when the task is %s", async status => {
    const { first, box } = await crash(), [id] = [...t.boxes.keys()];
    await t.say(WORDS);
    const { last, seen } = await next(240_000);
    expect(last.status, seen).toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .filter(row => row.status === "current").map(row => row.runId), { timeout: 20_000 }).toEqual([last.id]);
    expect(putAside(box)).toHaveLength(1);
    const app = express();
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
      memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never; next(); });
    app.use("/api", express.json(), issueRoutes(t.db, {} as never, { pluginWorkerManager: t.pluginWorkerManager }));
    const set = async (to: string) => expect((await request(app).patch(`/api/issues/${t.issueId}`).send({ status: to })).status, to).toBe(200);
    await set("in_progress");
    await set(status);
    // The route answers first, and then it takes the sandbox down. A sandbox that is only stopped waits for the server's cleanup.
    await expect.poll(async () => {
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      return t.running.has(id!);
    }, { timeout: 60_000, interval: 1_000 }).toBe(false);
    for (let pass = 0; pass < 3; pass++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    expect(t.boxes.has(id!), "it is stopped, and its disk is there").toBe(true);
    expect(putAside(box)).toHaveLength(1);
    // The person opens the task again.
    await set("in_progress");
    await t.say("Now check May.");
    const again = await next(240_000);
    expect(again.last, again.seen).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(again.said.before, "the conversation goes on").toBe(2);
    expect(t.boxes.has(id!), "and its disk is still there").toBe(true);
    expect(putAside(box)).toHaveLength(1);
  }, 420_000);
});
