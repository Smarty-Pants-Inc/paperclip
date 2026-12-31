// test-budget:allow-standalone-db: fork-only real-Postgres cases of one proof, with a real live process beside them.
// Fork: a run that only waited for the turn before it carries that turn's process identity, copied when it was admitted. Its
// person's next message must not wait for that process: the next run closes it itself. Anything unclear stays as it was.
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { admitExplicitNativeContinuation } from "../explicit-native-continuation.js";
import { nativeRunOnlyWaitedForPredecessor, PREDECESSOR_WAIT_ENDED, PROCESS_START_REQUESTED, waitedRunActedForWriter } from "../native-local-process-stop.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a message after a run that only waited for the turn before it", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let runner: ChildProcess;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("stopped-waiting-run-");
    db = createDb(database.connectionString);
    // The Runner of the turn before: it still lives, which is why the run after it had to wait.
    runner = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"], { stdio: "ignore" });
    await new Promise((resolve, reject) => runner.once("spawn", () => resolve(undefined)).once("error", reject));
  }, 90_000);
  afterAll(async () => { runner?.kill("SIGKILL"); await db?.$client.end(); await database?.cleanup(); });

  type Shape = { legacy?: boolean; mark?: boolean; launched?: boolean; startedMsLater?: number; otherSession?: boolean; predecessor?: "succeeded" | "running" };

  /** One finished turn whose Runner lives on, and the follow-up a person stopped, on the agent's own machine. */
  async function stoppedFollowUp({ legacy = false, mark = true, launched = false, startedMsLater = 0, otherSession = false, predecessor = "succeeded" }: Shape) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), person = randomUUID();
    const before = randomUUID(), runId = randomUUID(), session = randomUUID(), commentId = randomUUID();
    const at = (minutes: number) => new Date(Date.now() - minutes * 60_000), runnerStartedAt = at(10);
    await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: `W${companyId.replaceAll("-", "").slice(0, 8)}` });
    await db.insert(authUsers).values({ id: person, name: "Avery", email: `${person}@example.test`, createdAt: at(30), updatedAt: at(30) });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc" }, runtimeConfig: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: person });
    const native = { companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native" as const, invocationSource: "automation" as const,
      triggerDetail: "system" as const, runnerInstanceId: randomUUID(), processPid: runner.pid!, contextSnapshot: { issueId } };
    await db.insert(heartbeatRuns).values([
      { ...native, id: before, nativeSessionId: otherSession ? randomUUID() : session, status: predecessor, createdAt: at(11), startedAt: at(11),
        finishedAt: predecessor === "running" ? null : at(9), processStartedAt: runnerStartedAt },
      { ...native, id: runId, nativeSessionId: session, status: "cancelled", createdAt: at(5), startedAt: at(5), finishedAt: at(4), errorCode: "cancelled", responsibleUserId: person,
        processStartedAt: new Date(runnerStartedAt.getTime() + startedMsLater), resultJson: { cancelledByActorType: "user", cancelledByUserId: person,
          executionCancellation: { state: "requested", requestedAt: at(4).toISOString() } },
        // Stopped while it was being prepared: the run had not chosen its runtime, and carries nothing of a session.
        ...(legacy ? { runtimeMode: "legacy" as const, executionStage: "preparing", nativeIssueId: null, nativeSessionId: null, runnerInstanceId: null,
          processPid: null, processStartedAt: null } : {}) },
    ]);
    if (!legacy) await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", attempt: 1,
      failureCode: "native_continuation_requires_reconciliation" });
    await db.insert(environmentLeases).values({ companyId, heartbeatRunId: runId, issueId, provider: "local", leasePolicy: "ephemeral",
      status: "released", releasedAt: at(4), cleanupStatus: "success" });
    const event = (seq: number, eventType: string) => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType, payload: {} });
    if (mark) await event(1, PREDECESSOR_WAIT_ENDED);
    if (launched) await event(2, PROCESS_START_REQUESTED);
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active", ownerType: "board",
      cause: legacy ? "legacy_execution_requires_reconciliation" : "native_continuation_requires_reconciliation", fingerprint: runId, nextAction: "Reconcile", evidence: { runId } });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: person, body: "Only April, please." });
    let wait: string | null = null;
    const admitted = await admitExplicitNativeContinuation({ db, companyId, issueId, agentId, actorType: "user", actorId: person,
      reason: "issue_commented", commentId, successorRunId: randomUUID(), dryRun: true, onBlocked: reason => { wait = reason; } });
    return { companyId, issueId, person, runId, admitted, wait, onlyWaited: await nativeRunOnlyWaitedForPredecessor(db, { companyId, runId }) };
  }

  it("starts although that turn's Runner still lives on this machine", async () => {
    const f = await stoppedFollowUp({});
    expect(f).toMatchObject({ onlyWaited: true, wait: null, admitted: { previousRunId: f.runId } });
  });

  it("starts after a run that was stopped while it was being prepared, before it had chosen its runtime", async () => {
    const f = await stoppedFollowUp({ legacy: true });
    expect(f).toMatchObject({ onlyWaited: true, wait: null, admitted: { previousRunId: f.runId } });
  });

  it.each<[string, Shape]>([
    ["nothing recorded that the run only waited, while it was being prepared", { legacy: true, mark: false }],
    ["the run asked for a Runner of its own, though its row says it was being prepared", { legacy: true, launched: true }],
  ])("is refused as before when %s", async (_why, shape) => {
    expect(await stoppedFollowUp(shape)).toMatchObject({ onlyWaited: false, admitted: null, wait: "previous_execution_unverified" });
  });

  it.each<[string, Shape]>([
    ["nothing recorded that the run only waited", { mark: false }],
    ["the run asked for a Runner of its own", { launched: true }],
    ["the process began at another time than that turn's", { startedMsLater: 1_000 }],
    ["the process belongs to another conversation", { otherSession: true }],
    ["the run it was copied from has not ended", { predecessor: "running" }],
  ])("waits for the process as before when %s", async (_why, shape) => {
    expect(await stoppedFollowUp(shape)).toMatchObject({ onlyWaited: false, admitted: null, wait: "process_running" });
  });

  // The person's own words, asked for by that person: nothing less. With "send now" one person can send another one's waiting
  // message on, and then the words are still the other one's.
  it.each<[string, { asks: "Avery" | "Blake" | "nobody"; wrote?: "Avery" | "Blake" }, boolean]>([
    ["Avery writes herself", { asks: "Avery", wrote: "Avery" }, true],
    ["Blake writes himself", { asks: "Blake", wrote: "Blake" }, false],
    ["Avery sends Blake's waiting message on", { asks: "Avery", wrote: "Blake" }, false],
    ["Blake sends Avery's waiting message on", { asks: "Blake", wrote: "Avery" }, false],
    ["the server goes on by itself", { asks: "nobody" }, true],
    ["the server takes up Blake's words", { asks: "nobody", wrote: "Blake" }, false],
  ])("goes on in the conversation of the person the waiting run acted for, or not: %s", async (_who, { asks, wrote }, goesOn) => {
    const f = await stoppedFollowUp({}), blake = randomUUID();
    await db.insert(authUsers).values({ id: blake, name: "Blake", email: `${blake}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    const id = { Avery: f.person, Blake: blake, nobody: null };
    const [comment] = wrote ? await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: id[wrote], body: "Only June, please." }).returning() : [];
    expect(await waitedRunActedForWriter(db, { companyId: f.companyId, runId: f.runId, byPerson: asks !== "nobody", personId: id[asks],
      commentId: comment?.id ?? null })).toBe(goesOn);
  });
});
