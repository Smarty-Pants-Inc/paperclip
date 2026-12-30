import { randomUUID } from "node:crypto";
import { spawnSync } from "node:child_process";
import { mkdirSync, readFileSync } from "node:fs";
import { readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, desc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, environmentLeases, environments, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { requestTaskRetry } from "../task-retry.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { registerNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { archiveRemoteRunnerAuthorityState } from "./native-session-executor.js";
import { withNativeWorkspaceFinalizationOwnership } from "./native-workspace-finalization-ownership.js";

// Pi gives no answer while it opens the saved conversation, and the start fails. It has already moved the last good
// Runner state aside in the computer and left its own there. What a person asks for next goes on in that conversation.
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
    expect(failed).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed", nativeSessionId: t.first.nativeSessionId });
    const heard = async () => ({ first: +(await readFile(join(t.root, "deliveries"), "utf8")).trim().split("\n").at(-1)! > 0,
      next: +(await readFile(join(t.root, "edited"), "utf8")).trim().split("\n").at(-1)! > 0 });
    return { ...t, say, fall, failed, heard, closeHold: () => db.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled",
      resolvedAt: new Date() }).where(eq(issueRecoveryActions.sourceIssueId, issueId)) };
  }
  type Failed = Awaited<ReturnType<typeof failedStart>>;
  const say = (t: Failed) => t.say("Check the orange ledger");
  const retry = async (t: Failed) => {
    const pressed = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit",
      observedRunId: t.failed.id, idempotencyKey: randomUUID() });
    await t.heartbeat.resumeTaskRetry(t.companyId, pressed.requestId!);
  };

  realProcessIt.each([
    { asks: "a message while the system still waits", act: say },
    { asks: "a message after the system's wait was cancelled", act: async (t: Failed) => { await t.closeHold(); await say(t); } },
    { asks: "a message after the system's own start was called off", act: async (t: Failed) => {
      await settleUnrecoverableExecutions(t.db, new Date());
      const [hold] = await t.holds();
      await t.db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence, continuationDelivery: "invalidated" } }).where(eq(issueRecoveryActions.id, hold!.id));
      await say(t);
    } },
    { asks: "a message while the computer's disk is slow", act: async (t: Failed) => { diskMs = 11_000; await say(t); } },
    { asks: "a message in a chat", chat: true, act: async (t: Failed) => { await t.closeHold(); await say(t); } },
    { asks: "a Retry", next: false, act: async (t: Failed) => { await t.closeHold(); await retry(t); } },
    { asks: "nobody, and the system starts by itself", next: false, act: async (t: Failed) => {
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    } },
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
      expect(waiting).toMatchObject([{ runId: null, requestedByActorId: author, payload: { executionWait: { reason: "remote_cleanup" } } }]);
    })).toMatchObject({ acquired: true });
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
      metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease!, { providerLeaseId: lease!.providerLeaseId, state: "stopped" }) } })
      .where(eq(environmentLeases.id, lease!.id));
    await heartbeat.resumeRemoteStopComments(failed);
    await t.drain();
    await settleUnrecoverableExecutions(db, new Date());
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const runs = await t.drain();
    expect(runs[2]?.contextSnapshot?.explicitUserContinuation).toMatchObject({ previousRunId: failed.id });
    const same = author === t.owner && scenario !== "/new";
    expect.soft(runs[2]?.contextSnapshot?.forceFreshSession === true).toBe(!same);
    expect.soft(await t.opens()).toEqual(["thread/start:-", t.resume, same ? t.resume : "thread/start:-"]);
    expect(runs.map(run => run.status)).toEqual(["succeeded", "failed", "succeeded"]);
    expect(await readFile(join(t.root, "edited"), "utf8")).toBe("0\n1\n");
  }, 180_000);

  const stop = (t: Task, runId: string) => t.heartbeat.cancelRun(runId, "Stopped from the board",
    { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
  const waitForAnother = async (t: Task) => {
    const [other] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Close February", status: "todo", createdByUserId: t.owner }).returning();
    await issueService(t.db).update(t.issueId, { blockedByIssueIds: [other!.id], status: "blocked", actorUserId: t.owner });
  };
  realProcessIt.each([
    { but: "another person writes", act: async (t: Failed) => t.say("Check the orange ledger", await anotherPerson(t)) },
    { but: "a new conversation is asked for", act: (t: Failed) => t.say("Check the orange ledger", t.owner, { forceFreshSession: true }) },
    { but: "the start was stopped", during: stop, act: say },
    { but: "the task waits for another one", during: waitForAnother, act: say },
    { but: "another agent worked on the task since", act: async (t: Failed) => {
      const [other] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Other", role: "engineer", adapterType: "paperclip_runner",
        adapterConfig: {}, runtimeConfig: {} }).returning();
      await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: other!.id, nativeIssueId: t.issueId, status: "succeeded", finishedAt: new Date() });
      await say(t);
    } },
    { but: "the next start fails as well", opened: 2, act: async (t: Failed) => { await t.fall("Check the orange ledger"); await say(t); } },
  ])("does not open the saved conversation once more when $but", async ({ act, during, opened = 1 }) => {
    const t = await failedStart(undefined, during);
    await act(t);
    const runs = await t.drain();
    expect((await t.opens()).filter(call => call === t.resume)).toHaveLength(opened);
    if (opened === 2) {
      expect(runs.map(run => run.status)).toEqual(["succeeded", "failed", "failed", "succeeded"]);
      expect((await t.opens()).at(-1)).toBe("thread/start:-");
    }
  }, 240_000);
});
