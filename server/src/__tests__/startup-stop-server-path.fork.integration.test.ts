import { afterAll, beforeAll, describe, expect } from "vitest";
import { existsSync, writeFileSync } from "node:fs";
import path from "node:path";
import { eq } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";
import { startServer, terminal, until, type Server } from "./helpers/real-server.fork.js";

// Fork. The real server, started as its own process from this checkout (authenticated mode, its own disposable database), with
// the real runner daemon and the repository's deterministic Codex protocol fixture as the provider. Made-up people sign
// in and drive everything through the server's HTTP routes, as people would:
// - a task's first run ends (the agent keeps a warm Runner, as by default); Avery comments, and presses Stop while the
//   run that comment started is still starting, before the executor claims it;
// - after release, the next message gets the conversation it would get without the Stop
//   (the first run's session, the provider's thread resumed, no "New session" line).
// Controls: (b) a Stop after the turn started, and (c) a Stop while starting followed by another person's comment.
// Where the Stop lands is read, not timed: the test reads the run's coordinator row in the server's own database (read
// only) and holds that row, so the executor's claim waits, until the Stop is recorded.

const providerWork = /^(harness|session|turn|item|provider)\./;

type Case = "own_before_claim" | "after_turn_started" | "other_person_before_claim";

/** One try on a new task: its first run; Avery's comment; Avery's Stop (before the executor's claim, or after the turn
 * started); then the next comment and its run. */
async function stopThenComment(server: Server, kind: Case) {
  const { avery, blake, db, companyId, agents, providerDir, providerLog } = server;
  const runsOf = async (taskId: string) => (await avery<Array<{ runId: string; status: string }>>("list task runs", "GET",
    `/api/issues/${taskId}/runs`));
  const run = (id: string) => avery("read run", "GET", `/api/heartbeat-runs/${id}`);
  const finished = (taskId: string, runId: string) => until("a run to finish", async () => {
    const row = (await runsOf(taskId)).find(r => r.runId === runId);
    return row && terminal.includes(row.status) && !(await runsOf(taskId)).some(r => ["queued", "running"].includes(r.status)) ? run(runId) : null;
  });
  const nextRun = (taskId: string, before: Set<string>) => until("the comment's run", async () =>
    (await runsOf(taskId)).find(r => !before.has(r.runId)), 120_000, 50);
  const coordinator = async (runId: string) => (await db.select({ attempt: nativeRunFinalizations.attempt, boot: nativeRunFinalizations.controllerBootId })
    .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0] ?? null;
  const newSessionLines = async (taskId: string) => (await avery<Array<{ presentation?: { kind?: string } | null; body: string }>>(
    "list comments", "GET", `/api/issues/${taskId}/comments`)).filter(c => c.presentation?.kind === "system_notice" && c.body.startsWith("New session")).length;

  const agentId = kind === "after_turn_started" ? agents.perTurn : agents.warm;
  const taskId = (await avery("create task", "POST", `/api/companies/${companyId}/issues`, { title: "Check the March report",
    description: "Read the made-up March report.", assigneeAgentId: agentId, status: "todo" })).id as string;
  const first = await finished(taskId, (await until("the first run", async () => (await runsOf(taskId))[0])).runId);
  const known = new Set((await runsOf(taskId)).map(r => r.runId));
  if (kind === "after_turn_started") writeFileSync(path.join(providerDir, "HOLD"), "");
  await avery("post comment", "POST", `/api/issues/${taskId}/comments`, { body: "Check April too." });
  const second = await nextRun(taskId, known);
  let atStop: { attempt: number; boot: boolean };
  if (kind === "after_turn_started") {
    await until("the run's turn to start and be held", async () => providerLog().includes("holds its turn")
      && (await avery<Array<{ eventType: string }>>("read run events", "GET", `/api/heartbeat-runs/${second.runId}/events?limit=1000`))
        .some(event => event.eventType === "turn.started"));
    const row = await coordinator(second.runId);
    atStop = { attempt: row?.attempt ?? 0, boot: Boolean(row?.boot) };
    await avery("press Stop", "POST", `/api/heartbeat-runs/${second.runId}/cancel`, {});
  } else {
    // Hold the run's coordinator row from the moment it exists: the executor's claim waits on it until the Stop is recorded.
    await until("the run's coordinator row", () => coordinator(second.runId), 60_000, 5);
    let answer: Promise<unknown> = Promise.resolve();
    atStop = await db.transaction(async tx => {
      const [locked] = await tx.select({ attempt: nativeRunFinalizations.attempt, boot: nativeRunFinalizations.controllerBootId })
        .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.runId)).for("update");
      answer = avery("press Stop", "POST", `/api/heartbeat-runs/${second.runId}/cancel`, {});
      await until("the Stop recorded on the starting run", async () =>
        (await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, second.runId)))[0]?.result
          ?.startupCancellation != null, 30_000, 20);
      return { attempt: locked!.attempt, boot: Boolean(locked!.boot) };
    });
    await answer;
  }
  const stopped = await finished(taskId, second.runId);
  const events = await avery<Array<{ eventType: string }>>("read run events", "GET", `/api/heartbeat-runs/${second.runId}/events?limit=1000`);
  const result = stopped.resultJson ?? {};
  await until("the stopped run's hold to settle", async () =>
    (await avery<{ active: unknown }>("read recovery actions", "GET", `/api/issues/${taskId}/recovery-actions`)).active === null, 120_000);
  const afterStop = new Set((await runsOf(taskId)).map(r => r.runId));
  const logBefore = providerLog().length;
  await (kind === "other_person_before_claim" ? blake : avery)("post comment", "POST", `/api/issues/${taskId}/comments`,
    { body: "Only April, please." });
  const thirdId = (await nextRun(taskId, afterStop)).runId;
  const third = await finished(taskId, thirdId);
  // Reply publication can finish after the run. Wait for the reply, not
  // a specific count: two replies must fail even on the first read.
  const replies = await until("the next run's answer", async () => {
    const comments = await avery<Array<{ createdByRunId: string | null; authorAgentId: string | null }>>(
      "read replies", "GET", `/api/issues/${taskId}/comments`);
    const answers = comments.filter(row => row.createdByRunId === thirdId && row.authorAgentId === agentId);
    return answers.length ? answers : null;
  });
  expect(replies).toHaveLength(1);
  expect((await runsOf(taskId)).filter(row => !afterStop.has(row.runId))).toHaveLength(1);
  return {
    kind,
    stopped: { atStop, status: stopped.status, startupCancellation: Boolean(result.startupCancellation),
      dispatched: result.nativeCancellation?.dispatched, firstTurnReserved: result.firstTurnDispatchCommitted === true,
      providerWork: events.some(event => providerWork.test(event.eventType)) },
    next: { status: third.status, explicitContinuation: third.contextSnapshot?.explicitUserContinuation?.previousRunId === second.runId,
      forceFreshSession: third.contextSnapshot?.forceFreshSession === true, sameNativeSession: third.nativeSessionId === first.nativeSessionId,
      sessionIdBeforeIsPrevious: Boolean(first.sessionIdAfter) && third.sessionIdBefore === first.sessionIdAfter,
      providerCalls: providerLog().slice(logBefore).split("\n").filter(line => /request thread\/(start|resume)/.test(line))
        .map(line => line.replace(/^\d+ request /, "")),
      newSessionLines: await newSessionLines(taskId) },
  };
}

describe("a person's Stop while a run is still starting keeps that person's conversation, on the real server (fork)", () => {
  let server: Server | null = null;
  beforeAll(async () => {
    if (existsSync(defaultCapabilityRunnerdBinary()) && existsSync(fakeCodexAppServer)) server = await startServer();
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);
  const observe = async (kind: Case) => {
    const observed = await stopThenComment(server!, kind);
    process.stdout.write(`OBS ${JSON.stringify(observed)}\n`);
    return observed;
  };
  const beforeClaim = { atStop: { attempt: 0, boot: false }, status: "cancelled", startupCancellation: true, dispatched: false,
    firstTurnReserved: false, providerWork: false };

  realProcessIt("(a) after Avery's Stop before the executor's claim, Avery's next comment continues the same conversation", async () => {
    const observed = await observe("own_before_claim");
    expect(observed.stopped).toEqual(beforeClaim);
    expect(observed.next).toEqual({ status: "succeeded", explicitContinuation: false, forceFreshSession: false, sameNativeSession: true,
      sessionIdBeforeIsPrevious: true, providerCalls: ["thread/resume"], newSessionLines: 0 });
  }, 900_000);

  realProcessIt("(b) control: after Avery's Stop after the turn started, Avery's next comment is an ordinary one", async () => {
    const observed = await observe("after_turn_started");
    expect(observed.stopped).toMatchObject({ status: "cancelled", firstTurnReserved: true, providerWork: true });
    expect(observed.next).toEqual({ status: "succeeded", explicitContinuation: false, forceFreshSession: false, sameNativeSession: true,
      sessionIdBeforeIsPrevious: true, providerCalls: ["thread/resume"], newSessionLines: 0 });
  }, 900_000);

  realProcessIt("(c) another writer gets the conversation an ordinary message would use on this account", async () => {
    const observed = await observe("other_person_before_claim");
    expect(observed.stopped).toEqual(beforeClaim);
    expect(observed.next).toEqual({ status: "succeeded", explicitContinuation: false, forceFreshSession: false, sameNativeSession: true,
      sessionIdBeforeIsPrevious: true, providerCalls: ["thread/resume"], newSessionLines: 0 });
  }, 900_000);
});
