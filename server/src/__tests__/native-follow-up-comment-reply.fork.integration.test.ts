import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, companyMemberships, createDb, heartbeatRuns, issueComments, issues,
  statusDecisions } from "@paperclipai/db";
import type { PrpEvent } from "@paperclipai/paperclip-runner";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { completingBackend } from "./helpers/completing-native-backend.js";
import { holdAgentStarts } from "./helpers/hold-agent-starts.fork.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { nativeResponsePresentationWork } from "../services/native-runtime/native-response-presentation-work.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

const support = await getRecoveryPostgresSupport({});
const ANSWER = "Yes, the report is ready.", SUMMARY = "The report is ready. Shall I send it?", NOTE = "I'm looking at the report.";
const BOTH = `${ANSWER}\n\n${SUMMARY}`;

// A turn ends waiting for a reply. The person's comment is saved first, its wake a moment later. The server's recovery
// can look in between: it sees a comment without an answer and queues a follow-up run. The comment's wake then joins
// that queued run. Its answer is a comment on the task all the same, as if the comment had started the run.
// Real server services and a real database; only the model provider is scripted.
describe.skipIf(!support.supported)("the answer of a run that took a person's comment in shows on the task (fork)", () => {
  const fixture = nativeRestartFixture({});
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let companyId: string, agentId: string, userId: string;
  // What the scripted model does in a turn, and how it closes it.
  let onTurn: (run: { runId: string; issueId: string }) => Promise<void>;
  let closing: string | null;
  let summary: string, checks: boolean;
  let failures: number;

  const backend: () => NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> = () => (execution, context) => {
    const { runId, issueId } = execution.binding;
    const scripted = completingBackend(db, { finishesTask: true })(execution, context);
    let failing = false;
    const script = (session: Awaited<ReturnType<typeof scripted.openSession>>) => ({
      ...session,
      startTurn: async (...args: Parameters<typeof session.startTurn>) => {
        failing = failures-- > 0;
        await onTurn({ runId, issueId });
        return session.startTurn(...args);
      },
      async *events(...args: Parameters<typeof session.events>): AsyncGenerator<PrpEvent> {
        for await (const event of session.events(...args)) {
          if (failing && event.eventType === "turn.completed") yield { ...event, eventType: "turn.failed", payload: {
            status: "failed", error: { message: "The model is gone." } } };
          else if (event.eventType !== "item.completed") yield event;
          else if (closing) yield { ...event, payload: { ...event.payload, text: closing } };
        }
      },
      result: async () => {
        const turn = (await session.result())!;
        if (failing) return { ...turn,
          terminal: { ...turn.terminal, runTerminalState: "failed" as const, turnTerminalState: "failed" as const,
            reportedWorkDisposition: "needs_review" as const },
          result: { ...turn.result, reportedWorkDisposition: "needs_review" as const, summary: "The model is gone.", evidence: [],
            verification: [], attentionRequests: [], completionClaim: { ...turn.result.completionClaim, objectiveSatisfied: false,
              remainingWork: [{ description: "Answer the comment.", blocksCompletion: true }] } } };
        if (checks) return { ...turn,
          terminal: { ...turn.terminal, reportedWorkDisposition: "yielded" as const },
          result: { ...turn.result, reportedWorkDisposition: "yielded" as const, summary, evidence: [], verification: [], attentionRequests: [],
            completionClaim: { ...turn.result.completionClaim, objectiveSatisfied: false,
              remainingWork: [{ description: "Look at the build.", blocksCompletion: true }] },
            continuation: { kind: "monitor" as const, summary: "Look again later.", idempotencyKey: `check-${runId}` } } };
        return { ...turn,
          terminal: { ...turn.terminal, reportedWorkDisposition: "yielded" as const },
          result: { ...turn.result, reportedWorkDisposition: "yielded" as const, summary, evidence: [], verification: [],
            attentionRequests: [], continuation: { kind: "response_wake" as const, summary: "Wait for a reply.",
              idempotencyKey: `reply-${runId}` } } };
      },
    });
    return {
      ...scripted,
      openSession: async input => script(await scripted.openSession(input)),
      recoverSession: async (snapshot, options) => {
        const recovery = await scripted.recoverSession!(snapshot, options);
        return recovery.recovered ? { ...recovery, session: script(recovery.session!) } : recovery;
      },
    };
  };

  beforeEach(async () => {
    ({ companyId, agentId } = fixture.current);
    db = createDb(fixture.current.temporary.connectionString, { maxConnections: 8 });
    onTurn = async () => {};
    closing = ANSWER;
    summary = SUMMARY;
    checks = false;
    failures = 0;
    userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active",
      membershipRole: "owner" });
    await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
    heartbeat = heartbeatService(db, { nativeSessionBackendFactory: backend() });
  });

  afterEach(async () => {
    await heartbeat.drainActiveRunExecutions();
    await closeIdleWarmNativeSessionsForRestart();
    await db.$client.end();
  });

  async function task(title: string) {
    const [issue] = await db.insert(issues).values({ companyId, title, status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId }).returning();
    return issue!.id;
  }
  const assign = (issueId: string) => heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system",
    reason: "issue_assigned", payload: { issueId }, contextSnapshot: { issueId, taskKey: issueId } });
  async function write(issueId: string) {
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Is the report ready?" }).returning();
    return comment!.id;
  }
  // The wake the board's comment route sends (routes/issues.ts).
  const wake = (issueId: string, commentId: string) => heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system",
    reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId,
    payload: { issueId, commentId, mutation: "comment" },
    contextSnapshot: { issueId, taskKey: issueId, commentId, wakeCommentId: commentId, source: "issue.comment",
      wakeReason: "issue_commented" } });
  const runsOf = (issueId: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.issueId, issueId))).orderBy(asc(heartbeatRuns.createdAt));
  const quiet = () => waitForCondition("the runs to settle", async () => heartbeat.getTaskDrainStatus().quiescent &&
    (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
      .every(run => run.status !== "queued" && run.status !== "running"), 30_000);
  const repliesOf = async (runId: string) => (await db.select({ body: issueComments.body }).from(issueComments)
    .where(and(eq(issueComments.companyId, companyId), eq(issueComments.createdByRunId, runId)))
    .orderBy(asc(issueComments.createdAt))).map(row => row.body);

  const uses = (tool: string, args: Record<string, unknown>): typeof onTurn => async run => {
    const tools = new PaperclipRunnerToolAuthority(db, { companyId, agentId, ...run });
    try { await tools.execute({ tool, callId: randomUUID(), arguments: { ...args, idempotencyKey: randomUUID() } }); }
    finally { tools.close(); }
  };
  const posts = (body: string) => uses("report_progress", { body });
  /** Everything the agent's turns have written on the task. */
  const saidOn = async (issueId: string) => (await db.select({ body: issueComments.body }).from(issueComments)
    .where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorAgentId, agentId)))
    .orderBy(asc(issueComments.createdAt))).map(row => row.body);

  /** The task's next run stays queued until `free` is called. */
  async function busy() {
    const start = await holdAgentStarts(db, agentId);
    return async () => { await start(); await heartbeat.resumeQueuedRuns(); };
  }

  /** The server's own recovery looks after the comment is saved and before its wake arrives. */
  async function joinedFollowUp(script: { posts?: string; closing?: string | null }) {
    const issueId = await task("Report");
    await assign(issueId);
    await quiet();
    const [first] = await runsOf(issueId);
    if (script.posts) onTurn = posts(script.posts);
    const free = await busy();
    const look = () => heartbeat.reconcileStrandedAssignedIssues({ issueId });
    // Without a comment the waiting task is left alone.
    expect(await look()).toMatchObject({ continuationRequeued: 0 });
    const commentId = await write(issueId);
    expect(await look()).toMatchObject({ continuationRequeued: 1 });
    await wake(issueId, commentId);
    const followUp = (await runsOf(issueId)).find(run => run.id !== first!.id)!;
    expect(followUp).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentId: commentId } });
    expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, followUp.id)))
      .map(row => [row.reason, row.status, row.requestedByActorType]).sort()).toEqual([
      ["issue_continuation_needed", "queued", "system"], ["issue_execution_same_name", "coalesced", "user"]]);
    closing = script.closing === undefined ? ANSWER : script.closing;
    await free();
    await quiet();
    // One run answers the comment, and none comes after it.
    await look();
    await quiet();
    expect((await runsOf(issueId)).map(run => [run.id, run.status])).toEqual([[first!.id, "succeeded"], [followUp.id, "succeeded"]]);
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, followUp.id));
    expect(decision!.reasonCode).toBe("response_wake_waiting_for_input");
    return followUp.id;
  }

  it("shows the closing message and the question that stands only in the closing summary", async () => {
    expect(await repliesOf(await joinedFollowUp({}))).toEqual([BOTH]);
  }, 90_000);

  it("shows the answer that stands only in the closing summary", async () => {
    expect(await repliesOf(await joinedFollowUp({ closing: null }))).toEqual([SUMMARY]);
  }, 90_000);

  it("shows the closing message once when it holds the summary", async () => {
    const text = `${ANSWER}\n\n${SUMMARY}`;
    expect(await repliesOf(await joinedFollowUp({ closing: text }))).toEqual([text]);
  }, 90_000);

  it("shows both after a progress note", async () => {
    expect(await repliesOf(await joinedFollowUp({ posts: NOTE }))).toEqual([NOTE, BOTH]);
  }, 90_000);

  it("shows only what a longer note of the turn doesn't hold yet", async () => {
    const note = `For you:\n\n${ANSWER}\n\nMore on the page.`;
    expect(await repliesOf(await joinedFollowUp({ posts: note }))).toEqual([note, SUMMARY]);
    const whole = `For you:\n\n${ANSWER}\n\n${SUMMARY}`;
    expect(await repliesOf(await joinedFollowUp({ posts: whole }))).toEqual([whole]);
  }, 90_000);

  it("adds nothing when the saved turns are looked through again", async () => {
    const runId = await joinedFollowUp({ posts: NOTE });
    const work = nativeResponsePresentationWork(db);
    for (let pass = 0; pass < 2; pass++) for (const entry of await work.load({ companyId })) await work.check(entry);
    expect(await repliesOf(runId)).toEqual([NOTE, BOTH]);
  }, 90_000);

  it("shows the answer when the comment joined a queued assignment", async () => {
    const issueId = await task("Report");
    closing = null;
    const free = await busy();
    await assign(issueId);
    await wake(issueId, await write(issueId));
    await free();
    await quiet();
    const runs = await runsOf(issueId);
    expect(runs).toHaveLength(1);
    expect(await repliesOf(runs[0]!.id)).toEqual([SUMMARY]);
  }, 90_000);

  it("answers the next comment on the same task as well", async () => {
    const issueId = await task("Report");
    for (const text of ["The March report is ready.", "The April report is ready, too."]) {
      closing = text;
      const free = await busy();
      await assign(issueId);
      await wake(issueId, await write(issueId));
      await free();
      await quiet();
    }
    expect((await runsOf(issueId)).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    expect(await saidOn(issueId)).toEqual([`The March report is ready.\n\n${SUMMARY}`, `The April report is ready, too.\n\n${SUMMARY}`]);
  }, 90_000);

  // The comment's own turn fails. The server starts the next one by itself; if that fails too, a person presses Retry.
  it.each([{ by: "server", text: ANSWER }, { by: "server", text: null }, { by: "person", text: ANSWER }, { by: "person", text: null }])(
    "shows the answer of a run that was started again: %j", async ({ by, text }) => {
      const issueId = await task("Report");
      closing = text;
      failures = by === "server" ? 1 : 100;
      const failed = await wake(issueId, await write(issueId));
      await quiet();
      // The server's own next try is saved; its background worker starts it.
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
      await quiet();
      if (by === "person") {
        failures = 0;
        const last = (await runsOf(issueId)).at(-1)!;
        const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: userId, actorSource: "session",
          idempotencyKey: randomUUID(), observedRunId: last.id });
        expect(receipt).toMatchObject({ accepted: true });
        await heartbeat.resumeTaskRetry(companyId, receipt.requestId!);
        await quiet();
      }
      const runs = await runsOf(issueId), answered = runs.at(-1)!;
      expect(runs[0]!.id).toBe(failed!.id);
      expect(runs.map(run => run.status)).toEqual([...runs.slice(1).map(() => "failed"), "succeeded"]);
      expect(runs.length).toBeGreaterThan(1);
      expect(await repliesOf(answered.id)).toEqual([text ? BOTH : SUMMARY]);
    }, 90_000);

  it.each([SUMMARY, "The report is ready.\n\nShall I send it?", "For you:\nThe report is ready.\n\nShall I send it?"])(
    "shows an answer once that the failed turn had posted already: %j", async posted => {
    const issueId = await task("Report");
    closing = null;
    failures = 1;
    onTurn = async run => { onTurn = async () => {}; await posts(posted)(run); };
    await wake(issueId, await write(issueId));
    await quiet();
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await quiet();
    expect((await runsOf(issueId)).map(run => run.status)).toEqual(["failed", "succeeded"]);
    expect((await saidOn(issueId)).filter(text => text.includes("Shall I send it?"))).toEqual([posted]);
  }, 90_000);

  it.each([`${ANSWER}\n\nShall I send it?`, `${ANSWER} Shall I send it?`])("shows a closing line once that the summary repeats: %j", async text => {
    summary = text;
    expect(await repliesOf(await joinedFollowUp({}))).toEqual([text]);
  }, 90_000);

  // Short texts and code: another text that only looks alike never stands for them.
  it.each([
    { note: "No. 42 is the report I'm checking.", closing: "No.", summary: "No.", shown: ["No."] },
    { note: NOTE, closing: "No.", summary: "No. 42 is the right report.", shown: ["No.\n\nNo. 42 is the right report."] },
    { note: "I'm checking whether The report is ready. Shall I send it? is right.", closing: null, summary: SUMMARY, shown: [SUMMARY] },
    { note: "```\nif ready:\n  send()\nlog()\n```", closing: null, summary: "```\nif ready:\n  send()\n  log()\n```",
      shown: ["```\nif ready:\n  send()\n  log()\n```"] },
    { note: NOTE, closing: "Done: TOKEN=ab12cd34ef56 is in the vault.", summary: "Done: TOKEN=ab12cd34ef56 is in the vault.",
      shown: ["Done: TOKEN=***REDACTED*** is in the vault."] },
    { note: "not ready:\n```\nmarch.csv\n```", closing: null, summary: "ready:\n```\nmarch.csv\n```", shown: ["ready:\n```\nmarch.csv\n```"] },
    { note: "Set the separator to `a b`.", closing: null, summary: "Set the separator to `a  b`.", shown: ["Set the separator to `a  b`."] },
    { note: NOTE, closing: "ready for the board now", summary: "It is not ready for the board now", shown: ["ready for the board now\n\nIt is not ready for the board now"] },
  ])("never takes another text for the answer: $note then $summary", async scenario => {
    summary = scenario.summary;
    expect(await repliesOf(await joinedFollowUp({ posts: scenario.note, closing: scenario.closing }))).toEqual([scenario.note, ...scenario.shown]);
  }, 90_000);

  // The same text in another form: reflowed, with a link that saving shortens, with a secret that saving masks.
  it.each([
    { note: "The report is ready.\n\nShall I send it?", closing: SUMMARY },
    { note: "The report is ready.\n\nShall I send it?", closing: null },
    { note: "Set `a  b`, please.\n\nShall I send it?", closing: "Set `a  b`, please. Shall I send it?" },
    { note: "It's on [the page](https://paperclip.local/TES/issues/TES-1).", closing: "It's on [the page](https://paperclip.local/TES/issues/TES-1)." },
    { note: "It's on [the page](https://paperclip.local/TES/issues/TES-1).", closing: null },
  ])("says nothing twice that a note of the turn holds: $note then $closing", async ({ note, closing }) => {
    summary = closing ?? (note.includes("page") ? note : SUMMARY);
    expect(await repliesOf(await joinedFollowUp({ posts: note, closing }))).toHaveLength(1);
  }, 90_000);

  it.each(["Checking the build.", "The report is ready.\n\nShall I send it?", "not ready:\n```\nmarch.csv\n```", "Done: TOKEN=ab12cd34ef56 is in the vault."])(
    "shows the answer of the turn after a check that the agent had set, once: %j", async first => {
    const issueId = await task("Report");
    closing = summary = first;
    checks = true;
    onTurn = uses("set_task_monitor", { monitor: { nextCheckAt: new Date(Date.now() + 120_000).toISOString(), notes: "Look at the build." } });
    await wake(issueId, await write(issueId));
    await quiet();
    closing = null;
    const next = first.startsWith("Done") ? first : first.startsWith("not") ? first.slice(4) : SUMMARY;
    summary = next;
    checks = false;
    onTurn = async () => {};
    expect(await heartbeat.tickIssueMonitors(new Date(Date.now() + 180_000))).toMatchObject({ triggered: 1 });
    await quiet();
    const runs = await runsOf(issueId);
    expect(runs.map(run => [run.status, run.resultJson?.finalizationReasonCode])).toEqual([
      ["succeeded", "scheduled_monitor_waiting"], ["succeeded", "response_wake_waiting_for_input"]]);
    expect(await saidOn(issueId)).toHaveLength(first.startsWith("The report") || first.startsWith("Done") ? 1 : 2);
    if (first.startsWith("not") || first.startsWith("Checking")) expect((await saidOn(issueId)).at(-1)).toBe(next);
  }, 90_000);

  it("says nothing for a later turn when the comment was answered already", async () => {
    const issueId = await task("Report");
    await wake(issueId, await write(issueId));
    await quiet();
    closing = null;
    await assign(issueId);
    await quiet();
    const runs = await runsOf(issueId);
    expect(runs).toHaveLength(2);
    expect(await repliesOf(runs[1]!.id)).toEqual([]);
  }, 90_000);

  it("says nothing for a turn that no person's comment belongs to", async () => {
    const issueId = await task("Report");
    closing = null;
    await assign(issueId);
    await quiet();
    const [run] = await runsOf(issueId);
    for (const entry of await nativeResponsePresentationWork(db).load({ companyId })) await nativeResponsePresentationWork(db).check(entry);
    expect(await repliesOf(run!.id)).toEqual([]);
  }, 90_000);
});
