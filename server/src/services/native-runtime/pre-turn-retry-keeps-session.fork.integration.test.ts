import { spawn, spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { expect } from "vitest";
import { issueComments } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { requestTaskRetry } from "../task-retry.js";
import { retireSandboxRunnerPortHolders } from "./sandbox-runner-port-holders.js";

type Task = Awaited<ReturnType<ReturnType<typeof piConversationFixture>>>;

// A live holder with an unsettled outbox. Run both inventory and process probes on the test's own child.
async function refuseRetirement(t: Task, runId: string) {
  const runnerId = t.first.runnerInstanceId!;
  const root = join(t.root, "sandbox");
  const marker = join(root, "sessions", "prior", "runner");
  await mkdir(marker, { recursive: true });
  const child = spawn(process.execPath, ["-e", "process.stdin.resume()", "--", "--runner-id", runnerId]);
  const exit = once(child, "exit");
  try {
    await once(child, "spawn");
    await writeFile(join(marker, "runner-process.identity"), `${randomUUID()}\n${child.pid}\n${new Date().toISOString()}\n${runnerId}\n`);
    await writeFile(join(marker, "runner-state.json"), JSON.stringify({ runId: t.first.id, runnerInstanceId: runnerId,
      outbox: [{}], pendingTerminalDelivery: null }));
    await retireSandboxRunnerPortHolders({ db: t.db, companyId: t.companyId, agentId: t.agentId, runId, runtimeRoot: root,
      ownSessionRoot: join(root, "sessions", "next"), providerLeaseId: randomUUID(), retireInProcess: async () => false,
      runner: { execute: async request => {
        const result = spawnSync(request.command, request.args ?? [], { cwd: root, encoding: "utf8", timeout: request.timeoutMs });
        return { exitCode: result.status, timedOut: !!result.error, stdout: result.stdout, stderr: result.stderr,
          signal: result.signal, pid: result.pid, startedAt: new Date().toISOString() };
      } } });
  } finally {
    child.stdin.end();
    await exit;
  }
}

async function next(t: Task, failedId: string, carrier: string) {
  const { db, heartbeat, companyId, agentId, owner, issueId } = t;
  if (carrier === "system") {
    const decision = await ensureFreshContinuation(db, { companyId, runId: failedId, trigger: "recovery_refused",
      now: new Date(Date.now() + 20 * 60_000) });
    expect(decision).toMatchObject({ kind: "continued", delivery: "recorded" });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
  } else if (carrier === "run Retry") {
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
      failedRunId: failedId, requestedByActorType: "user", requestedByActorId: owner,
      payload: { issueId, taskId: issueId }, contextSnapshot: { actorId: owner, responsibleUserId: owner, triggeredBy: "board" } });
  } else if (carrier === "task Retry") {
    const retry = await requestTaskRetry({ db, companyId, issueId, actorId: owner, actorSource: "local_implicit",
      observedRunId: failedId, idempotencyKey: randomUUID() });
    expect(retry.accepted, JSON.stringify(retry)).toBe(true);
    await heartbeat.resumeTaskRetry(companyId, retry.requestId!);
  } else {
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner,
      body: "Please finish checking April." }).returning();
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment",
        wakeReason: "issue_commented", ...(carrier === "/new" ? { forceFreshSession: true } : {}) } });
  }
  return t.drain();
}

describeEmbeddedPostgres("a failed start never spent a turn of the saved conversation", () => {
  const open = piConversationFixture();
  realProcessIt.each(["system", "task Retry", "run Retry", "comment", "/new"])("unsettled predecessor, then %s", async carrier => {
    const t = await open("chat");
    t.edits.beforeResume = async execution => {
      delete t.edits.beforeResume;
      await refuseRetirement(t, execution.binding.runId);
    };
    const [, failed] = await t.wake();
    expect(failed, failed?.error ?? "retirement").toMatchObject({ status: "failed", errorCode: "adapter_failed",
      resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
    expect(failed!.error).toContain("runner_port_holder_owner_not_settled");
    expect(await t.opens()).toEqual(["thread/start:-"]);
    const runs = await next(t, failed!.id, carrier);
    const continued = runs[2];
    expect(runs).toHaveLength(3);
    expect(await t.opens()).toEqual(["thread/start:-", carrier === "/new" ? "thread/start:-" : t.resume]);
    expect(continued!.status, continued!.error ?? "reply").toBe("succeeded");
    if (carrier !== "/new") expect(continued!.nativeSessionId).toBe(t.first.nativeSessionId);
    expect(await readFile(t.turns, "utf8")).toBe("turn\nturn\n");
  }, 60_000);
});
