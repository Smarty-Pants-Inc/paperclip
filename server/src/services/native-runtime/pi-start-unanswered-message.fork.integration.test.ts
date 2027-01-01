import { randomUUID } from "node:crypto";
import { spawnSync } from "node:child_process";
import { mkdirSync, readFileSync } from "node:fs";
import { readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, desc, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, environmentLeases, environments, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt as nativeTest, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation-hq.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { requestTaskRetry } from "../task-retry.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { registerNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { archiveRemoteRunnerAuthorityState } from "./native-session-executor.js";
import { withNativeWorkspaceFinalizationOwnership } from "./native-workspace-finalization-ownership.js";

const parts = 5;
const realProcessIt = inParts(nativeTest, parts);

// Pi gives no answer while it opens the saved conversation, and the start fails. It has already moved the last good
// Runner state aside in the computer and left its own there. What a person asks for next goes on in that conversation. On this line it
// waits for the server's own next start, which takes it along (crash-start-owed.fork.ts), as long as the server still owes that start.
describeEmbeddedPostgres("a person continues after a start that Pi did not answer", () => {
  // What one command takes on the computer's disk. Longer than the server's limit and the command is cut.
  let diskMs = 0;
  const open = piConversationFixture(async ({ root, execution, db }) => {
    // The computer keeps one directory for each conversation. The server begins each start from the last good turn it saved.
    const session = execution.session.normalizedSessionId!, controller = join(root, session);
    const box = join(root, "box", session), runner = join(box, "runner");
    mkdirSync(runner, { recursive: true, mode: 0o700 });
    const [good] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.nativeSessionId, session),
      eq(heartbeatRuns.status, "succeeded"))).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
    if (good) {
      await rm(join(controller, "control-plane"), { recursive: true, force: true });
      expect(await restoreNativeRunnerCheckpoint(db, { ...execution.binding, runId: good.id }, controller, session)).toBeTruthy();
    }
    return {
      runnerStateDirectory: runner,
      controlPlaneRegistration: async authority => {
        await registerNativeRunnerCheckpoint({ db, binding: execution.binding, bootId: (await currentNativeControllerIdentity()).bootId, authority });
        return registerRunnerPrpAuthority({ companyId: execution.binding.companyId, runId: execution.binding.runId, authority });
      },
      readRunnerState: async () => JSON.parse(readFileSync(join(runner, "runner-state.json"), "utf8")),
      archiveExternalRunnerState: archive => archiveRemoteRunnerAuthorityState({ ...archive, current: { db, execution },
        remoteSessionRoot: box, remoteStateDirectory: runner, runner: { async execute({ command, args, timeoutMs }) {
          if (timeoutMs && diskMs > timeoutMs) return { exitCode: null, signal: "SIGKILL", timedOut: true, stdout: "", stderr: "", pid: null, startedAt: null };
          const done = spawnSync(command, args ?? [], { encoding: "utf8", timeout: timeoutMs });
          return { exitCode: done.status, signal: done.signal, timedOut: false, stdout: done.stdout, stderr: done.stderr, pid: done.pid, startedAt: null };
        } } }),
    };
  });

  type Task = Awaited<ReturnType<typeof open>>;
  const stop = (t: Task, runId: string) => t.heartbeat.cancelRun(runId, "Stopped from the board",
    { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
  async function failedStart(scenario?: "chat" | "workspace", during?: (t: Task, runId: string) => Promise<unknown>,
    source: "user" | "agent" | "system" = "user") {
    diskMs = 0;
    const t = await open(scenario, scenario !== "chat"), { db, companyId, agentId, issueId, owner } = t;
    const say = async (body: string, who = owner, context = {}) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: who, body }).returning();
      await t.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
        requestedByActorId: who, payload: { issueId, commentId: comment!.id, mutation: "comment" }, contextSnapshot: { issueId, taskId: issueId,
          wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented", ...context } });
    };
    const fall = async (body: string, whileItHangs?: typeof during) => {
      const opened = (await t.opens()).length;
      await writeFile(t.mode, "timeout");
      if (source === "user") await say(body);
      else {
        const [writer] = source === "agent" ? await db.insert(agents).values({ companyId, name: "Reviewer", role: "engineer",
          adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {} }).returning() : [];
        const [comment] = await db.insert(issueComments).values({ companyId, issueId, body,
          ...(writer ? { authorType: "agent", authorAgentId: writer.id } : { authorType: "user", authorUserId: owner }) }).returning();
        const reason = writer ? "issue_commented" : "issue_continuation_needed";
        await t.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason, requestedByActorType: source,
          requestedByActorId: writer?.id, payload: { issueId, commentId: comment!.id }, contextSnapshot: { issueId, taskId: issueId,
            wakeCommentId: comment!.id, wakeReason: reason, source: writer ? "issue.comment" : "issue.assigned_work_invariant" } });
      }
      const ended = t.drain();
      await waitForCondition("the start waits for Pi", async () => (await t.opens()).length > opened, 60_000);
      await writeFile(t.mode, "ok");
      await whileItHangs?.(t, (await t.runs()).at(-1)!.id);
      return (await ended).at(-1)!;
    };
    const failed = await fall("Check the violet ledger", during);
    expect(failed).toMatchObject({ ...(during === stop ? { status: "cancelled", errorCode: "cancelled" }
      : { status: "failed", errorCode: "native_provider_process_crashed" }), nativeSessionId: t.first.nativeSessionId });
    const heard = async () => ({ first: +(await readFile(join(t.root, "deliveries"), "utf8")).trim().split("\n").at(-1)! > 0,
      next: +(await readFile(join(t.root, "edited"), "utf8")).trim().split("\n").at(-1)! > 0 });
    return { ...t, say, fall, failed, heard, closeHold: () => db.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled",
      resolvedAt: new Date() }).where(eq(issueRecoveryActions.sourceIssueId, issueId)) };
  }
  type Failed = Awaited<ReturnType<typeof failedStart>>;
  const say = (t: Failed) => t.say("Check the orange ledger");
  /** The start that the server owes the task after the fall. */
  const ownStart = async (t: Failed) => {
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
  };
  const sayAndWait = async (t: Failed) => {
    await say(t);
    expect(await t.runs()).toHaveLength(2);
    await ownStart(t);
  };
  /** What takes that start back before it has a run, for example a blocker that a person set meanwhile. */
  const callOff = async (t: Failed) => {
    await settleUnrecoverableExecutions(t.db, new Date());
    const [hold] = await t.holds();
    await t.db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence, continuationDelivery: "invalidated" } }).where(eq(issueRecoveryActions.id, hold!.id));
  };
  const anotherAgentWorked = async (t: Failed) => {
    const [other] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Other", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: {}, runtimeConfig: {} }).returning();
    await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: other!.id, nativeIssueId: t.issueId, status: "succeeded", finishedAt: new Date() });
  };
  const retry = async (t: Failed) => {
    const pressed = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit",
      observedRunId: t.failed.id, idempotencyKey: randomUUID() });
    await t.heartbeat.resumeTaskRetry(t.companyId, pressed.requestId!);
  };

  realProcessIt.each([
    { asks: "a message that waits for the system's start", act: sayAndWait },
    { asks: "a message after the system's wait was cancelled", act: async (t: Failed) => { await t.closeHold(); await say(t); } },
    { asks: "a message once that start was called off", act: async (t: Failed) => { await callOff(t); await say(t); } },
    { asks: "a Retry once that start was called off", next: false, act: async (t: Failed) => { await callOff(t); await retry(t); } },
    { asks: "a message while the disk is slow", act: async (t: Failed) => { diskMs = 11_000; await sayAndWait(t); } },
    // An agent that gets its task back goes on in its own conversation on this line (conversation-keep-rule.fork.ts).
    { asks: "a message after another agent's work", act: async (t: Failed) => { await anotherAgentWorked(t); await say(t); } },
    { asks: "a message in a chat", chat: true, act: async (t: Failed) => { await t.closeHold(); await say(t); } },
    { asks: "a Retry", next: false, act: async (t: Failed) => { await t.closeHold(); await retry(t); } },
    { asks: "nobody, and the system starts by itself", next: false, act: ownStart },
  ])("goes on once in the saved conversation: $asks", async ({ act, chat, next = true }) => {
    const t = await failedStart(chat ? "chat" : undefined);
    await act(t);
    const runs = await t.drain();
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect(runs.map(run => run.status), runs[2]?.error ?? "the next run").toEqual(["succeeded", "failed", "succeeded"]);
    expect(await t.heard()).toEqual({ first: true, next });
  }, 180_000);

  async function anotherPerson(t: Failed) {
    const who = randomUUID();
    await t.db.insert(authUsers).values({ id: who, name: "Colleague", email: `${who}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: who, principalType: "user", status: "active", membershipRole: "owner" });
    return who;
  }

  realProcessIt.each(["same person", "agent", "system", "another person", "/new"] as const)("one reply to a message while the computer is saving files: %s", async scenario => {
    const t = await failedStart("workspace", undefined, scenario === "agent" || scenario === "system" ? scenario : "user");
    const { db, companyId, agentId, failed, heartbeat } = t;
    const author = scenario === "another person" ? await anotherPerson(t) : t.owner;
    // As on a remote computer, the failed run's lease stays occupied through file recovery.
    const [environment] = await db.insert(environments).values({ name: `sandbox-${failed.id}`, driver: "sandbox" }).returning();
    const [lease] = await db.update(environmentLeases).set({ provider: "sandbox", providerLeaseId: randomUUID(),
      environmentId: environment!.id, status: "active", releasedAt: null, cleanupStatus: "pending" })
      .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, failed.id))).returning();
    expect(await withNativeWorkspaceFinalizationOwnership({ db, companyId, runId: failed.id }, async () => {
      await t.say("Check the orange ledger", author, scenario === "/new" ? { forceFreshSession: true } : {});
      expect(await t.runs()).toHaveLength(2);
      const waiting = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId),
        eq(agentWakeupRequests.status, "deferred_issue_execution")));
      expect(waiting).toMatchObject([{ runId: null, requestedByActorId: author,
        payload: { executionWait: { reason: scenario === "/new" ? "remote_cleanup" : "crash_continuation_pending" } } }]);
    })).toMatchObject({ acquired: true });
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
      metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease!, { providerLeaseId: lease!.providerLeaseId, state: "stopped" }) } })
      .where(eq(environmentLeases.id, lease!.id));
    await heartbeat.resumeRemoteStopComments(failed);
    await t.drain();
    await settleUnrecoverableExecutions(db, new Date());
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const runs = await t.drain();
    // Only /new starts by itself. Every other message goes along with the start that the server still owed, in the saved conversation.
    const asked = scenario === "/new";
    expect(runs[2]?.contextSnapshot).toMatchObject(asked ? { explicitUserContinuation: { previousRunId: failed.id }, forceFreshSession: true }
      : { source: "execution.reconciled", requireSameSession: true });
    // A colleague's words stay out of that start, and get a turn of their own right after it.
    const own = scenario === "another person";
    expect.soft(await t.opens()).toEqual(["thread/start:-", t.resume, asked ? "thread/start:-" : t.resume, ...(own ? [t.resume] : [])]);
    expect(runs.map(run => run.status)).toEqual(["succeeded", "failed", "succeeded", ...(own ? ["succeeded"] : [])]);
    if (own) expect(runs.map(run => run.responsibleUserId)).toEqual([t.owner, t.owner, t.owner, author]);
    expect(await readFile(join(t.root, "edited"), "utf8")).toBe(own ? "0\n0\n1\n" : "0\n1\n");
  }, 180_000);

  realProcessIt("goes on in the saved conversation with the next message after a person stopped the start", async () => {
    const t = await failedStart(undefined, stop);
    await say(t);
    expect((await t.drain()).map(run => run.status)).toEqual(["succeeded", "cancelled", "succeeded"]);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect((await t.heard()).next).toBe(true);
  }, 180_000);

  const waitForAnother = async (t: Task) => {
    const [other] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Close February", status: "todo", createdByUserId: t.owner }).returning();
    await issueService(t.db).update(t.issueId, { blockedByIssueIds: [other!.id], status: "blocked", actorUserId: t.owner });
  };
  realProcessIt.each([
    { but: "another person writes", act: async (t: Failed) => t.say("Check the orange ledger", await anotherPerson(t)) },
    { but: "a new conversation is asked for", act: (t: Failed) => t.say("Check the orange ledger", t.owner, { forceFreshSession: true }) },
    { but: "the task waits for another one", during: waitForAnother, act: say },
    { but: "another person writes once the system's start was called off", act: async (t: Failed) => {
      await callOff(t);
      await t.say("Check the orange ledger", await anotherPerson(t));
      expect((await t.drain()).map(run => run.status)).toEqual(["succeeded", "failed", "succeeded"]);
      expect((await t.opens()).at(-1)).toBe("thread/start:-");
    } },
    { but: "the next start fails as well", opened: 2, act: async (t: Failed) => { await t.closeHold(); await t.fall("Check the orange ledger"); await say(t); } },
  ])("does not open the saved conversation once more when $but", async ({ act, during, opened = 1 }) => {
    const t = await failedStart(undefined, during);
    await act(t);
    const runs = await t.drain();
    expect((await t.opens()).filter(call => call === t.resume)).toHaveLength(opened);
    if (opened === 2) {
      expect(runs.map(run => run.status)).toEqual(["succeeded", "failed", "failed", "succeeded"]);
      expect((await t.opens()).at(-1)).toBe("thread/start:-");
      expect((await t.heard()).next).toBe(true);
    }
  }, 240_000);
});

// The same in a sandbox, where the server's own rule for a start that falls again is at work. The agent ends its Runner after each
// turn: for one that keeps it warm, the start after a fallen one is refused before it reaches Pi.
describeEmbeddedPostgres("the second start in a row that Pi does not answer", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? nativeTest : nativeTest.skip, parts);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { await t?.close(); });
  const FIRST = "Check April too.", SECOND = "And May.";

  /** What the server does by itself after a fall: it looks after the saved files, lets in what waited for them, and begins its own start. */
  async function pass({ files = true, own = true } = {}) {
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    if (files) await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      t.heartbeat.resumeRemoteStopComments, true) ?? []);
    if (own) {
      await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60_000));
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    }
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.heartbeat.resumeQueuedRuns();
  }

  /** Two starts get no answer. The second is the server's own, with or without a message that waits for it, or a message's once the
   * server's was called off. `whileItHangs` happens before it falls, and `firstLook` after that, before the server's own passes. */
  async function twoFalls(ask: "message" | "server" | "called off", { chat = false, whileItHangs, firstLook }: { chat?: boolean;
    whileItHangs?: (runId: string) => Promise<unknown>; firstLook?: () => Promise<unknown> } = {}) {
    t.provider.reopenRecordedFolder = true;
    if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    await t.db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "example/first", lifecycleMode: "per_turn" } }).where(eq(agents.id, t.agentId));
    const [answered] = await t.wake();
    expect(answered!.status, answered!.error ?? "the answered turn").toBe("succeeded");
    await t.holdNextResume();
    await t.say(FIRST);
    const fallen = (await t.drain()).at(-1)!;
    expect(fallen, fallen.error ?? "the first fall").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    await t.holdNextResume();
    if (ask === "called off") {
      await t.db.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled", resolvedAt: new Date() })
        .where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.cause, "native_provider_process_crashed")));
    }
    if (ask !== "server") await t.say(SECOND);
    await expect.poll(async () => {
      if ((await t.runs()).length < 3) await pass();
      return (await t.opens()).length > 2 || !!(await t.runs())[2]?.finishedAt;
    }, { timeout: 180_000, interval: 1_000 }).toBe(true);
    expect((await t.opens()).map(open => open.event), (await t.runs())[2]!.error ?? "the second start").toEqual(["start", "resume", "resume"]);
    await whileItHangs?.((await t.runs())[2]!.id);
    await t.drain();
    await firstLook?.();
    await t.drain();
    const opens = async () => (await t.opens()).map(open => open.event), third = { status: (await t.runs())[2]!.status, opens: await opens() };
    // Nobody presses anything. These passes are what the server has left to do.
    for (let round = 0; round < 3; round++) { await pass(); await t.drain(); }
    const [task] = await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId)), runs = await t.runs();
    return { third, status: task!.status, runs: runs.map(run => run.status), why: runs.map(run => run.error).join(" | "),
      opens: await opens(), board: (await t.holds()).filter(hold => hold.status === "active" && hold.ownerType === "board").length,
      heard: [await t.heard(FIRST), await t.heard(SECOND)] };
  }

  // On this line what waited comes back after the server's own start fell, and gets one more try in the saved conversation.
  boxIt.each([{ where: "a task", chat: false }, { where: "a chat", chat: true }])(
    "the server's own start falls too: her messages are answered by themselves, in the saved conversation, in $where", async ({ chat }) => {
    const end = await twoFalls("message", { chat });
    // In a chat each message gets a turn of its own.
    const answers = chat ? 2 : 1;
    expect(end, end.why).toMatchObject({ runs: ["succeeded", "failed", "failed", ...Array(answers).fill("succeeded")],
      opens: ["start", "resume", "resume", ...Array(answers).fill("resume")], heard: [1, 1], board: 0 });
    expect(end.status).not.toBe("blocked");
  }, 400_000);

  boxIt("the server's own start falls too, and nobody wrote since: her first message is answered by itself", async () => {
    const end = await twoFalls("server");
    expect(end, end.why).toMatchObject({ runs: ["succeeded", "failed", "failed", "succeeded"], opens: ["start", "resume", "resume", "resume"], heard: [1, 0], board: 0 });
  }, 400_000);

  // Two looks at the waiting message run side by side, one for each fallen start. Only the later start's says that the conversation is kept.
  boxIt("the server's own start falls too, and the look of the start before it finds her message first: the saved conversation goes on all the same", async () => {
    const agentIs = (status: string) => t.db.update(agents).set({ status }).where(eq(agents.id, t.agentId));
    const end = await twoFalls("server", { whileItHangs: () => agentIs("paused"), firstLook: async () => {
      // Its files are saved first. Nothing is left then that would make the message an explicit continuation.
      for (let round = 0; round < 2; round++) { await pass({ own: false }); await t.drain(); }
      expect(await t.runs(), "a paused agent begins nothing").toHaveLength(3);
      await agentIs("idle");
      await t.heartbeat.resumeRemoteStopComments((await t.runs())[1]!);
    } });
    expect(end, end.why).toMatchObject({ runs: ["succeeded", "failed", "failed", "succeeded"], opens: ["start", "resume", "resume", "resume"], heard: [1, 0], board: 0 });
  }, 400_000);

  boxIt("her own start falls after the server's was called off: the same run answers in a new conversation", async () => {
    const end = await twoFalls("called off");
    expect(end, end.why).toMatchObject({ runs: ["succeeded", "failed", "succeeded"], opens: ["start", "resume", "resume", "start"], heard: [1, 1], board: 0 });
    expect(end.status).not.toBe("blocked");
  }, 400_000);

  boxIt.each([{ start: "the server's own", ask: "message" }, { start: "her own", ask: "called off" }] as const)(
    "opens no new conversation in a start that the person stops: $start", async ({ ask }) => {
    const end = await twoFalls(ask, { whileItHangs: runId => t.heartbeat.cancelRun(runId, "Stopped from the board",
      { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } }) });
    expect(end.third, end.why).toEqual({ status: "cancelled", opens: ["start", "resume", "resume"] });
  }, 400_000);
});
