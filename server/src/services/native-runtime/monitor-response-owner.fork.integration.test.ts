// test-budget:allow-standalone-db: two controller processes race to present one committed native result
import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, completionContracts, controllerInstances, createDb, heartbeatRuns,
  issueComments, issues, nativeRunFinalizations, nativeRunResults, startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { holdOwnControllerInstanceForClaim } from "../controller-instance-lease.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "../heartbeat/run-lifecycle.js";
import { recordRunPresentationDecision } from "../heartbeat/run-completion.js";
import { resolveHeartbeatRunResponse } from "../heartbeat-run-summary.js";
import { issueService } from "../issues.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse } from "./native-run-finalizer.js";
import { nativeResponsePresentationWork } from "./native-response-presentation-work.js";
import { nativeSha256 } from "./canonical.js";

const summary = "I saved a check and will return to it later.";
const owner = currentControllerBootId();
describe("presentation of a completed monitor turn", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db, peer: ChildProcess;
  type Reply = { bootId?: string; found?: boolean; dueAt: number | null; error?: string };
  function request(input: string | object) {
    return new Promise<Reply>((resolve, reject) => {
      const exit = () => reject(new Error("Response worker exited"));
      peer.once("exit", exit);
      peer.once("message", (reply: Reply) => {
        peer.off("exit", exit);
        if (reply.error) reject(new Error(reply.error)); else resolve(reply);
      });
      peer.send(input);
    });
  }
  beforeAll(async () => {
    pg = await startEmbeddedPostgresTestDatabase("monitor-response-");
    db = createDb(pg.connectionString);
    peer = fork(fileURLToPath(new URL("../../__tests__/helpers/monitor-response-peer.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller" },
    });
    const { bootId } = await request(pg.connectionString);
    expect(bootId).toBeTruthy();
    expect(bootId).not.toBe(owner);
    expect(await db.transaction(holdOwnControllerInstanceForClaim)).toBe(true);
  }, 90_000);
  afterAll(async () => {
    if (peer?.connected) {
      const stopped = once(peer, "disconnect");
      peer.send("stop");
      await stopped;
    }
    await pg?.cleanup();
  });

  async function monitor() {
    const companyId = randomUUID(), issueId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    const contractId = randomUUID(), resultId = randomUUID(), wakeId = randomUUID();
    const scope = { companyId, issueId, runId };
    await db.insert(companies).values({ id: companyId, name: "Monitors", issuePrefix: `M${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Owner", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Bookmark", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(agentWakeupRequests).values({ id: wakeId, agentId, companyId, source: "issue", status: "claimed", payload: { issueId } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", wakeupRequestId: wakeId, contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    await new PaperclipRunnerToolAuthority(db, { ...scope, agentId }).execute({ tool: "set_task_monitor", callId: randomUUID(),
      arguments: { idempotencyKey: "schedule", monitor: { nextCheckAt: new Date(Date.now() + 480_000).toISOString(), notes: "Check again." } } });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" });
    const result = { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary,
      completionClaim: { contractRevision: "test", objectiveSatisfied: false, criteria: [], remainingWork: [{ description: "Check again", blocksCompletion: true }] },
      continuation: { kind: "monitor", summary: "Wait for the check", idempotencyKey: "wait" },
      evidence: [], verification: [], attentionRequests: [], artifacts: [] };
    const terminal = { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "yielded" };
    const canonicalSha256 = `sha256:${nativeSha256({ result, terminal, turnId: null })}`;
    const serverFingerprint = `sha256:${nativeSha256({ runId, completionContractSha256: null, canonicalSha256 })}`;
    const finishedAt = new Date();
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt, completionContractId: contractId }).where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunResults).values({ id: resultId, ...scope, completionContractId: contractId,
      serverFingerprint, canonicalSha256, schemaStatus: "accepted", resultJson: { result, terminal } });
    await db.insert(nativeRunFinalizations).values({ ...scope, phase: "observed", resultId, controllerBootId: owner });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" });
    const comments = () => db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.createdByRunId, runId));
    expect(await comments()).toEqual([]);
    return { scope, comments, finishedAt, agentId, wakeId, result };
  }

  it("leaves the owner's reply to live completion while it is settling the wake", async () => {
    const f = await monitor();
    const lifecycle = createHeartbeatLifecycle(db, {} as HeartbeatLifecycleDependencies);
    let settling: Promise<void> | undefined;
    try {
      await db.transaction(async tx => {
        await tx.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId)).for("update");
        const [gate] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        settling = lifecycle.setWakeupStatus(f.wakeId, "completed", { finishedAt: new Date() });
        await expect.poll(async () => (await db.execute(sql`select 1 from pg_stat_activity
          where ${gate!.pid}::int = any(pg_blocking_pids(pid))`)).length).toBeGreaterThan(0);
        const check = await request(f.scope);
        expect(check.found).toBe(true);
        expect(await f.comments()).toEqual([]);
        expect(check.dueAt).toBe(f.finishedAt.getTime() + 12_000);
        expect((await request(f.scope)).dueAt).toBe(check.dueAt);
      });
    } finally { await settling; }
    const reply = resolveHeartbeatRunResponse({ resultJson: { nativeResult: f.result,
      finalizationPhase: "committed", finalizationReasonCode: "scheduled_monitor_waiting" } });
    const comment = await issueService(db).addComment(f.scope.issueId, reply.text!, { agentId: f.agentId, runId: f.scope.runId },
      { completionReply: true, authorizationReason: "internal_agent_write" });
    await recordRunPresentationDecision(db, { ...f.scope, decision: { ...reply.decision, commentId: comment.id } });
    expect((await request(f.scope)).found).toBe(false);
    expect(await f.comments()).toEqual([{ body: summary }]);
  });

  it("keeps local presentation and direct recovery eligible", async () => {
    const f = await monitor();
    const work = nativeResponsePresentationWork(db);
    const [entry] = await work.load(f.scope);
    expect(await work.check(entry!)).toBeNull();
    expect(await f.comments()).toEqual([{ body: summary }]);
    const direct = await monitor();
    expect(await recoverCommittedNativeChatResponse(db, direct.scope)).toBe(true);
    expect(await direct.comments()).toEqual([{ body: summary }]);
  });

  it.each(["expired grace", "stopped controller"])("recovers once with a live monitor receipt and %s", async mode => {
    const f = await monitor();
    if (mode === "expired grace") await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - 20_000) }).where(eq(heartbeatRuns.id, f.scope.runId));
    else await db.update(controllerInstances).set({ stoppedAt: new Date() }).where(eq(controllerInstances.bootId, owner));
    expect(await request(f.scope)).toMatchObject({ found: true, dueAt: null });
    expect((await request(f.scope)).found).toBe(false);
    expect(await f.comments()).toEqual([{ body: summary }]);
  });
});
