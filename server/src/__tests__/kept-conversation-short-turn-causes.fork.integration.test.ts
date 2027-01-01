// Fork integration test (real Postgres and the real heartbeat; see helpers/settings-change-conversation.fork.ts for the provider).
// A kept conversation holds its task's brief and history. When it wakes, its turn is the short one, which carries what is new.
// Each case makes one ordinary change between two turns and reads the text that the provider received.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { agents, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { REVIEW_PATH_RECOVERY_INSTRUCTION } from "../services/recovery/review-path-recovery.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { NATIVE_AGENT_BLOCKER_HINT } from "../services/native-runtime/native-agent-blocker.js";
import { NATIVE_ENVIRONMENT_BLOCKER_HINT } from "../services/native-runtime/native-environment-blocker.js";
import { deliverReconciledExecutions } from "../services/execution-recovery-resolution.js";
import { issueService } from "../services/issues.js";
import { wakeWaitersOfStalledIssues } from "../services/recovery/blocker-stall-wakeups.js";
import { settingsChangeFixture, support, type Ran, type Seeded } from "./helpers/settings-change-conversation.fork.js";

describe.skipIf(!support.supported)("what makes a kept conversation's turn long (fork)", () => {
  const { seed } = settingsChangeFixture();

  /** The events of a short turn; null for a long one, which carries the whole task again. */
  const short = (ran: Ran) => {
    const opening = JSON.parse(ran.turn!.message) as { events?: string };
    return typeof opening.events === "string" ? JSON.parse(opening.events) as Record<string, any> : null;
  };
  /** Why the server prepared the long turn for a kept conversation, as the run's own events say it. */
  const reasons = async (t: Seeded, ran: Ran) => (await t.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.runId, ran.row.id), eq(heartbeatRunEvents.eventType, "native.long_wake_message")))
    .orderBy(asc(heartbeatRunEvents.seq))).map(event => (event.payload as { reason?: string }).reason);
  /** The person's and other agents' messages of a short turn. The agent's own last answer can stand before them. */
  const said = (ran: Ran) => (short(ran)?.messages as Array<{ body: string }> | undefined)?.map(message => message.body).filter(body => body !== "Done.");
  async function expectShort(t: Seeded, ran: Ran) {
    const events = short(ran);
    expect(events, `the short turn, not the long one (${await reasons(t, ran)})`).not.toBeNull();
    return events!;
  }

  /** A task whose conversation has had its first turn, which is the long one: a new conversation holds nothing yet. */
  async function started(options: Parameters<typeof seed>[0] = {}, prepare?: (t: Seeded) => Promise<unknown>) {
    const t = await seed(options);
    t.gate.accepts = true;
    t.gate.namesResume = true;
    await prepare?.(t);
    const first = await say(t, "Count the green boxes.");
    expect(first.turn!.how).toBe("opened");
    expect(short(first)).toBeNull();
    // A new conversation is long by nature. Nothing has to be explained.
    expect(await reasons(t, first)).toEqual([]);
    return { t, first };
  }
  async function say(t: Seeded, body: string) {
    const ran = await t.message(body);
    expect(ran, body).not.toBeNull();
    expect(ran!.row, JSON.stringify([ran!.row.error, ran!.row.errorCode])).toMatchObject({ status: "succeeded" });
    return ran!;
  }
  /** A wake of the task as the server sends it, without the reset of the task's status that `t.run` makes. */
  async function wake(t: Seeded, reason: string, context: Record<string, unknown> = {}, by: "system" | "agent" = "system", agentId?: string) {
    const before = (await t.runs()).length;
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason, requestedByActorType: by,
      requestedByActorId: agentId ?? "test", payload: { issueId: t.issueId, ...(context.commentId ? { commentId: context.commentId } : {}) },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: reason, ...context } });
    return next(t, before);
  }
  /** The agent closes the task with each result; these wakes are about a task that is still open. */
  const stillOpen = (t: Seeded) => t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
  async function nextRow(t: Seeded, before: number) {
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    const row = (await t.runs())[before]!;
    expect(row, "the wake got a run").toBeTruthy();
    return row;
  }
  async function next(t: Seeded, before: number) {
    const row = await nextRow(t, before);
    expect(row, JSON.stringify([row.error, row.errorCode])).toMatchObject({ status: "succeeded" });
    return { row, session: undefined, turn: t.turns.find(turn => turn.runId === row.id)! } as unknown as Ran;
  }
  function expectSameConversation(first: Ran, second: Ran) {
    expect(second.row.nativeSessionId).toBe(first.row.nativeSessionId);
    expect(second.turn!.how).toBe("recovered");
  }
  async function expectChanged(t: Seeded, first: Ran, ran: Ran, ...parts: string[]) {
    expectSameConversation(first, ran);
    expect(short(ran)).toBeNull();
    expect(await reasons(t, ran)).toEqual(["assignment_changed"]);
    for (const part of parts) expect(ran.turn!.message).toContain(part);
  }
  async function expectNextShort(t: Seeded, first: Ran, body: string) {
    const ran = await say(t, body);
    expectSameConversation(first, ran);
    await expectShort(t, ran);
    expect(said(ran)).toEqual([body]);
    expect(await reasons(t, ran)).toEqual([]);
    return ran;
  }
  // Unlike a person's reopening comment, a note from the other agent leaves the task blocked.
  async function blockedNote(t: Seeded, other: string, body: string) {
    const note = await issueService(t.db).addComment(t.issueId, body, { agentId: other }, { authorType: "agent" });
    return wake(t, "issue_commented", { commentId: note.id, wakeCommentId: note.id, source: "issue.comment" }, "agent", other);
  }
  const helper = async (t: Seeded) => {
    const id = randomUUID();
    await t.db.insert(agents).values({ id, companyId: t.companyId, name: "Helper", role: "engineer", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model" }, runtimeConfig: {}, permissions: {} });
    return id;
  };

  const LONG = `${"Count every box in the hall and write its number down. ".repeat(260)}Report on Friday.`;
  /** Another agent puts a question on the task between two turns: no comment, no new status, no wake of its own. */
  async function otherAsks(t: Seeded) {
    const card = await issueThreadInteractionService(t.db).create({ id: t.issueId, companyId: t.companyId }, { kind: "ask_user_questions",
      continuationPolicy: "wake_assignee", title: "Which hall?", payload: { version: 1, questions: [{ id: "hall", prompt: "Which hall?", selectionMode: "single",
        required: true, options: [{ id: "one", label: "One" }, { id: "two", label: "Two" }] }] } }, { agentId: await helper(t) });
    return card.id;
  }

  it.each(["monitor, long description", "message, edited instructions", "given back after a recovery", "message, nothing else changed", "monitor, nothing else changed"] as const)(
    "CARD: %s", async form => {
    const { t, first } = await started({ instructions: form.includes("instructions") },
      t => t.db.update(issues).set({ description: form.includes("long") ? LONG : "Count them." }).where(eq(issues.id, t.issueId)));
    await stillOpen(t);
    const card = await otherAsks(t);
    if (form.includes("instructions")) await t.editInstructions();
    let second: Ran;
    if (form.startsWith("message")) second = await say(t, "Now the red ones.");
    else { second = form.startsWith("monitor") ? await wake(t, "issue_monitor_due", { source: "issue.monitor" })
      : await wake(t, "issue_recovery_action_restored", { source: "issue.recovery_action_resolution" }); }
    expectSameConversation(first, second);
    expect((await expectShort(t, second)).unresolvedInteractionIds).toEqual([card]);
    expect(await reasons(t, second)).toEqual([]);
  }, 120_000);

  it("an answered card and the other open card both arrive", async () => {
    const { t, first } = await started();
    await stillOpen(t);
    const answered = await otherAsks(t);
    const open = await otherAsks(t);
    await issueThreadInteractionService(t.db).answerQuestions({ id: t.issueId, companyId: t.companyId }, answered,
      { answers: [{ questionId: "hall", optionIds: ["two"] }] }, { userId: t.owner });
    const second = await say(t, "Count that hall.");
    await expectChanged(t, first, second, answered, open, "two");
    // This line closes another agent's question together with the task: that is told once.
    await expectChanged(t, first, await say(t, "And the doors."), open, "issue_closed");
    expect((await expectShort(t, await say(t, "And the gates."))).unresolvedInteractionIds).toBeUndefined();
  }, 120_000);

  it("a long description does not bring the whole task again when new messages don't fit in one turn together", async () => {
    const { t, first } = await started({}, t => t.db.update(issues).set({ description: LONG }).where(eq(issues.id, t.issueId)));
    await stillOpen(t);
    const tables: string[] = [];
    for (let index = 0; index < 4; index += 1) tables.push((await issueService(t.db).addComment(t.issueId, `Table ${index}: ${"t".repeat(100_000)}`, { userId: t.owner })).id);
    const whole = [];
    for (const body of ["Now the red ones.", "And the blue ones."]) {
      const ran = await say(t, body);
      expectSameConversation(first, ran);
      const messages = (await expectShort(t, ran)).messages as Array<{ id: string; bodyTruncated?: boolean }>;
      whole.push(messages.filter(({ id, bodyTruncated }) => tables.includes(id) && !bodyTruncated).map(({ id }) => id));
    }
    expect(whole.flat().sort(), "each whole, once").toEqual([...tables].sort());
  }, 120_000);

  const caution = "The letter to the warehouse may have gone out. Look before you send it again.";
  async function decision(t: Seeded, source: Ran | { row: { id: string } }, outcomeEvidence = caution) {
    const id = randomUUID();
    await t.db.insert(issueRecoveryActions).values({ id, companyId: t.companyId, sourceIssueId: t.issueId, kind: "run_recovery",
      status: "resolved", outcome: "restored", ownerType: "system", cause: "native_session_interrupted", fingerprint: id,
      nextAction: "None", resolvedAt: new Date(), evidence: { runId: source.row.id, freshContinuation: { session: "kept" },
        executionReconciliation: { runId: source.row.id, actorId: "fresh-continuation", providerStopped: true,
          providerStopProof: "isolated", actionOutcome: "mixed", outcomeEvidence, recordedAt: new Date().toISOString() } } });
    return id;
  }
  /** Decided long ago, one a minute. */
  const oldDecision = (t: Seeded, index: number) => {
    const resolvedAt = new Date(Date.UTC(2020, 0, 1, 0, index));
    return t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "run_recovery", status: "resolved", outcome: "restored",
      ownerType: "system", cause: "native_session_interrupted", fingerprint: `old-${index}`, nextAction: "None", resolvedAt,
      evidence: { executionReconciliation: { runId: randomUUID(), actorId: "fresh-continuation", providerStopped: true, providerStopProof: "isolated",
        actionOutcome: "mixed", outcomeEvidence: `Receipt ${index}.`, recordedAt: resolvedAt.toISOString() } } });
  };

  it.each(["a message", "a task given back after a recovery", "a monitor"] as const)("a new decision brings the whole task once: %s", async form => {
    const { t, first } = await started();
    const id = await decision(t, first);
    await stillOpen(t);
    const second = form === "a message" ? await say(t, "Now the red ones.") : form === "a monitor" ? await wake(t, "issue_monitor_due", { source: "issue.monitor" })
      : await wake(t, "issue_recovery_action_restored", { source: "issue.recovery_action_resolution", recoveryActionId: id });
    expectSameConversation(first, second);
    expect(short(second)).toBeNull();
    expect(second.turn!.message).toContain(caution);
    expect(await reasons(t, second)).toEqual(["new_decision"]);
    expect((await expectNextShort(t, first, "And the doors.")).turn!.message).not.toContain(id);
    // The next one is new again, and the same one under its old id when it was decided anew.
    await decision(t, second, "The truck has not left.");
    expect((await say(t, "And the trucks.")).turn!.message).toContain("The truck has not left.");
    await expectNextShort(t, first, "And the gates.");
    await t.db.update(issueRecoveryActions).set({ evidence: { executionReconciliation: { runId: first.row.id, actorId: "fresh-continuation", providerStopped: true,
      providerStopProof: "isolated", actionOutcome: "mixed", outcomeEvidence: "The letter did not go out.", recordedAt: new Date().toISOString() } } }).where(eq(issueRecoveryActions.id, id));
    expect((await say(t, "And the shelves.")).turn!.message).toContain("The letter did not go out.");
    await expectNextShort(t, first, "And the windows.");
  }, 120_000);

  it("a decision that the conversation's first turn had is not new, and an older one that comes into the wake's window later is told once", async () => {
    const { t, first } = await started({}, async t => { for (let index = 0; index < 9; index += 1) await oldDecision(t, index); });
    await expectNextShort(t, first, "Now the red ones.");
    // The wake holds the newest eight. One of them goes, and the ninth comes in.
    await t.db.delete(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.fingerprint, "old-8")));
    expect((await say(t, "And the blue ones.")).turn!.message).toContain("Receipt 0.");
    await expectNextShort(t, first, "And the black ones.");
  }, 120_000);

  // A short turn of an older server left a decision out without a word, though the run's saved wake had it.
  it("a decision that an older server's run had in its wake comes once after the update", async () => {
    const { t, first } = await started();
    const id = await decision(t, first);
    const second = await say(t, "Now the red ones.");
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'nativeToldDecisions'` }).where(eq(heartbeatRuns.id, second.row.id));
    await stillOpen(t);
    const third = await wake(t, "issue_recovery_action_restored", { source: "issue.recovery_action_resolution", recoveryActionId: id });
    expectSameConversation(first, third);
    expect(third.turn!.message).toContain(caution);
    expect(await reasons(t, third)).toEqual(["new_decision"]);
    await expectNextShort(t, first, "And the doors.");
  }, 120_000);

  it("a decision is new by what the conversation was told, not by its time", async () => {
    const { t, first } = await started();
    await oldDecision(t, 0);
    expect((await say(t, "Now the red ones.")).turn!.message).toContain("Receipt 0.");
    await expectNextShort(t, first, "And the blue ones.");
  }, 120_000);

  it("the decision that a wake is about stands in it, also when newer ones fill its window", async () => {
    const { t, first } = await started();
    const id = await decision(t, first);
    for (let index = 0; index < 9; index += 1) await decision(t, first, `Receipt ${index}.`);
    await stillOpen(t);
    const second = await wake(t, "issue_recovery_action_restored", { source: "issue.recovery_action_resolution", recoveryActionId: id });
    expectSameConversation(first, second);
    expect(second.turn!.message).toContain(caution);
    // It took the place of none: the next wakes, which are about no decision, have nothing new.
    await expectNextShort(t, first, "And the doors.");
    await expectNextShort(t, first, "And the trucks.");
  }, 120_000);

  // The server's own worker delivers the oldest of nine decisions, each after another run. The newest eight stand beside it in the full
  // context: whole while there is room, otherwise short, with the call that returns the decision. The prompt has less room (32,000 bytes)
  // and says how many it leaves out.
  it.each([300, 3_600, 4_000, 11_000])("the worker's wake for an older decision displaces none of the newer ones: %i bytes each", async bytes => {
    const { t, first } = await started();
    await stillOpen(t);
    const at = new Date();
    const [failed] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, status: "failed", errorCode: "workspace_setup_failed",
      invocationSource: "automation", startedAt: at, finishedAt: at, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_commented" } }).returning();
    const id = await decision(t, { row: failed! });
    await t.db.update(issueRecoveryActions).set({ kind: "active_run_watchdog", returnOwnerAgentId: t.agentId,
      evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({ continuationDelivery: "pending", freshContinuation: { session: "kept", restartWithoutSavedInput: true } })}::jsonb` }).where(eq(issueRecoveryActions.id, id));
    const receipts = Array.from({ length: 8 }, (_, index) => `Receipt ${index} of the shipment.`);
    for (const receipt of receipts) await decision(t, { row: { id: randomUUID() } }, receipt.padEnd(bytes, " "));
    const before = (await t.runs()).length;
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const second = await next(t, before);
    expectSameConversation(first, second);
    expect((second.row.contextSnapshot as Record<string, any>).recoveryActionId, "the worker's wake").toBe(id);
    const inContext = (second.row.contextSnapshot as Record<string, any>).executionContinuation.recoveryOutcomes as Array<{ recoveryActionId: string; decision: Record<string, string> }>;
    expect(inContext).toHaveLength(9);
    expect(Buffer.byteLength(JSON.stringify(inContext.slice(0, 8))), "the newest eight").toBeLessThanOrEqual(32 * 1024);
    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "agent", source: "agent_key", agentId: t.agentId, companyId: t.companyId } as never;
      next();
    });
    app.use("/api", issueRoutes(t.db, {} as Parameters<typeof issueRoutes>[1]));
    for (const [index, part] of [...receipts, caution].entries()) {
      const { recoveryActionId, decision } = inContext[index]!;
      if (decision.outcomeEvidence) { expect(decision.outcomeEvidence).toContain(part); continue; }
      // Short: what the call in it returns.
      const [, path, params, query] = /operationId "GET (\S+)", pathParams (\{.*?\}), query (\{.*?\})/.exec(decision.readWhole!)!;
      const { status, body } = await request(app).get(path!.replace("{id}", JSON.parse(params!).id)).query(JSON.parse(query!));
      expect(status).toBe(200);
      expect(body.actions.find((action: { id: string }) => action.id === recoveryActionId).evidence.executionReconciliation.outcomeEvidence).toContain(part);
    }
    expect(inContext.filter(({ decision }) => decision.readWhole).length, "short ones").toBe({ 300: 0, 3_600: 0, 4_000: 1, 11_000: 6 }[bytes]);
    const { message } = second.turn!;
    expect(message).toContain(caution);
    for (const { recoveryActionId } of inContext) expect(message, "each is named").toContain(recoveryActionId);
    const omitted = Number(/the decisions of (\d+) older recovery actions are omitted here/.exec(message)?.[1] ?? 0);
    expect(receipts.filter(part => !message.includes(part)).length).toBe(omitted + inContext.filter(({ decision }) => decision.readWhole).length);
    await expectNextShort(t, first, "And the doors.");
    await expectNextShort(t, first, "And the trucks.");
  }, 120_000);

  it.each([[9, 600], [1, 60_000]] as const)("%i new decisions of %i bytes bring the whole task once, though the wake can't hold them whole", async (count, bytes) => {
    const { t, first } = await started();
    for (let index = 0; index < count; index += 1) await decision(t, first, `Receipt ${index}: `.padEnd(bytes, "x"));
    const second = await say(t, "Now the red ones.");
    expect(await reasons(t, second)).toEqual(["new_decision"]);
    await expectNextShort(t, first, "And the blue ones.");
    await expectNextShort(t, first, "And the black ones.");
  }, 120_000);

  async function compact(t: Seeded, first: Ran) {
    const requestId = randomUUID(), before = (await t.runs()).length, { issueId } = t;
    await stillOpen(t);
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "context_compaction", requestedByActorType: "user", requestedByActorId: t.owner,
      allowRunCoalescing: false, manualUserWake: true, payload: { issueId, requestId, intent: "context_compaction" },
      contextSnapshot: { issueId, taskKey: issueId, skipIssueComment: true, resumeIntent: true, contextCompactionRequestId: requestId } });
    const compaction = await nextRow(t, before);
    expect(compaction, JSON.stringify([compaction.error, compaction.errorCode])).toMatchObject({ status: "succeeded", nativeSessionId: first.row.nativeSessionId });
    expect(await reasons(t, { row: compaction } as Ran), "it sends no opening").toEqual([]);
  }

  it("a decision is still new after a compaction and after a turn that the provider did not accept", async () => {
    const { t, first } = await started();
    await decision(t, first);
    await compact(t, first);
    t.gate.accepts = false; // the provider starts a turn, but gives no turn.accepted
    const second = await say(t, "Count again.");
    t.gate.accepts = true;
    const third = await say(t, "And the doors.");
    expectSameConversation(first, third);
    for (const ran of [second, third]) expect(ran.turn!.message).toContain(caution);
    expect((await expectNextShort(t, first, "And the trucks.")).turn!.message).not.toContain(caution);
    await compact(t, first);
    expect((await expectNextShort(t, first, "And the gates.")).turn!.message, "a compaction tells nothing and takes nothing away").not.toContain(caution);
  }, 120_000);

  // A server can die while it opens a run's task. The next one takes the run up from its row alone, with the input saved there. It can find the
  // conversation, or have to open a new one, and it can die as well. The long turn was prepared for the new decision, so each form has it.
  type Row = Ran["row"];
  type Step = readonly [death: "before the send" | "after the send", conversation: "there" | "gone"];

  /** The run's row as the server left it. What that server still does in this process goes to its own row, not to the copy. */
  async function diesAt(t: Seeded, death: Step[0], send: () => Promise<unknown>): Promise<Row> {
    let left: Row | undefined;
    t.gate[death === "before the send" ? "beforeSubmit" : "onSubmit"] = async runId => { left = (await t.runs()).find(run => run.id === runId)!; };
    try { await send(); } finally { delete t.gate.beforeSubmit; delete t.gate.onSubmit; }
    return left!;
  }

  /** Another server finds the run in its queue, as `row` has it. */
  async function takeUp(t: Seeded, row: Row): Promise<Ran> {
    const profile = row.runnerProfileJson!;
    const checkpoint = profile.sessionCheckpoint as { identity: { runId: string } };
    const input = profile.nativeExecutionInput as { binding: { runId: string } };
    const id = randomUUID(), leaseId = randomUUID();
    const environment = row.contextSnapshot!.paperclipEnvironment as { id: string; leaseId: string };
    const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.id, environment.leaseId));
    await stillOpen(t);
    await t.db.insert(heartbeatRuns).values({
      id, companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, scopeKind: "issue", status: "queued",
      runtimeMode: "native", nativeIssueId: row.nativeIssueId, nativeSessionId: row.nativeSessionId, driverKind: row.driverKind,
      runnerInstanceId: randomUUID(), completionContractId: row.completionContractId, completionContractSha256: row.completionContractSha256,
      contextSnapshot: { ...row.contextSnapshot, paperclipEnvironment: { ...environment, leaseId } },
      // The provider's own snapshot keeps the leave to open a new conversation that the server gave with the saved one.
      runnerProfileJson: { ...profile, sessionCheckpoint: { ...checkpoint, providerRecoveryPolicy: "allow_replacement_after_resume_failure",
        identity: { ...checkpoint.identity, runId: id } }, nativeExecutionInput: { ...input, binding: { ...input.binding, runId: id } } },
    });
    await t.db.insert(environmentLeases).values({ id: leaseId, companyId: t.companyId, heartbeatRunId: id, issueId: t.issueId,
      environmentId: environment.id, provider: lease!.provider, metadata: lease!.metadata });
    await t.db.update(issues).set({ executionRunId: id }).where(eq(issues.id, t.issueId));
    const server = t.startServer();
    await server.resumeQueuedRuns();
    await server.drainActiveRunExecutions();
    const resumed = (await t.runs()).find(run => run.id === id)!;
    expect(resumed, JSON.stringify([resumed.error, resumed.errorCode])).toMatchObject({ status: "succeeded" });
    return { row: resumed, turn: t.turns.find(turn => turn.runId === id) ?? null, session: undefined } as Ran;
  }

  it.each([
    [["before the send", "there"]], [["before the send", "gone"]], [["after the send", "there"]], [["after the send", "gone"]],
    [["after the send", "there"], ["after the send", "gone"]], [["after the send", "gone"], ["after the send", "there"]],
    [["before the send", "there"], ["before the send", "gone"]], [["after the send", "gone"], ["after the send", "gone"]],
  ] as ReadonlyArray<readonly Step[]>)("the run's server dies %j %j: the conversation that stays has the new decision, and the next turns are short", async (...steps) => {
    const { t, first } = await started();
    let holds = t.turns.map(turn => turn.message);
    await decision(t, first);
    let row = await diesAt(t, steps[0]![0], () => say(t, "Now the red ones."));
    if (steps[0]![0] !== "before the send") holds.push(t.turns.at(-1)!.message);
    let last!: Ran;
    for (const [index, step] of steps.entries()) {
      const next = steps[index + 1]?.[0];
      t.gate.losesSession = step[1] === "gone";
      const go = async () => { last = await takeUp(t, row); };
      if (next) row = await diesAt(t, next, go); else await go();
      t.gate.losesSession = false;
      if (step[1] === "gone") { expect(last.turn!.how).toBe("opened"); holds = []; }
      if (next !== "before the send") holds.push(last.turn!.message);
    }
    for (const body of ["And the shelves.", "And the trucks."]) {
      const ran = await say(t, body);
      expectSameConversation(last, ran);
      await expectShort(t, ran);
      holds.push(ran.turn!.message);
    }
    for (const part of [caution, "Now the red ones."]) expect(holds.filter(message => message.includes(part)), part).not.toEqual([]);
    expect(holds.some(message => "task" in JSON.parse(message)), "the whole task").toBe(true);
  }, 120_000);

  it.each([
    ["native_environment_blocker", NATIVE_ENVIRONMENT_BLOCKER_HINT],
    ["native_agent_blocker_continuation", NATIVE_AGENT_BLOCKER_HINT],
  ] as const)("the continuation after %s carries its entire instruction", async (reason, instruction) => {
    const { t, first } = await started();
    await stillOpen(t);
    const second = await wake(t, reason, { source: "native_status_decision", livenessContinuationSourceRunId: first.row.id,
      livenessContinuationReason: reason, livenessContinuationInstruction: instruction });
    expectSameConversation(first, second);
    expect((await expectShort(t, second)).livenessContinuation).toMatchObject({ reason, instruction });
  }, 120_000);

  it("a wake's free words never stand in the run's event", async () => {
    const { t, first } = await started();
    await stillOpen(t);
    const second = await wake(t, "look at the blue ledger");
    expectSameConversation(first, second);
    expect(short(second)).toBeNull();
    const events = await t.db.select({ message: heartbeatRunEvents.message, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, second.row.id), eq(heartbeatRunEvents.eventType, "native.long_wake_message")));
    expect(events).toEqual([{ message: "The kept conversation gets the full wake message (unknown).",
      payload: { reason: "unknown", promptChars: expect.any(Number) } }]);
  }, 120_000);

  it("a disposition repair still gives its instruction alongside edited agent instructions", async () => {
    const { t, first } = await started({ instructions: true });
    await stillOpen(t);
    await t.editInstructions();
    const second = await wake(t, "issue_monitor_due", { source: "issue.monitor", reviewPathRecoveryAttempt: 1,
      sourceRunId: first.row.id });
    expectSameConversation(first, second);
    expect(second.turn!.message).toContain("Agent instructions changed");
    expect(second.turn!.message).toContain(REVIEW_PATH_RECOVERY_INSTRUCTION);
  }, 120_000);

  it("an edit of the agent's instructions comes with the new message, and is said once", async () => {
    const { t, first } = await started({ instructions: true });
    await t.editInstructions();
    const second = await say(t, "Now the red ones.");
    expectSameConversation(first, second);
    const events = await expectShort(t, second);
    expect(events.agentInstructionsUpdate).toContain("Agent instructions changed");
    // The whole entry as it is now: the conversation still holds the text that it began with.
    expect(events.agentInstructionsUpdate).toMatch(/# Instructions\nVersion [0-9a-f-]{36}\./);
    expect(said(second)).toEqual(["Now the red ones."]);
    const third = await say(t, "And the blue ones.");
    await expectShort(t, third);
    expect(third.turn!.message).not.toContain("Agent instructions changed");
  }, 120_000);

  it("a task that its agent blocked, and then went on with, gets the full brief for each new status", async () => {
    const { t, first } = await started();
    const blocker = randomUUID(), other = await helper(t);
    await t.db.insert(issues).values({ id: blocker, companyId: t.companyId, identifier: "BOX-9", title: "Repair the scale", status: "in_progress", priority: "medium",
      assigneeAgentId: other, responsibleUserId: t.owner });
    await issueService(t.db).update(t.issueId, { status: "blocked", blockedByIssueIds: [blocker] });
    const second = await blockedNote(t, other, "The scale is back on Friday.");
    await expectChanged(t, first, second, "issue status: blocked", "The scale is back on Friday.",
      "dependency-blocked interaction", "BOX-9 Repair the scale (in_progress)");

    const waiting = await blockedNote(t, other, "The part arrived.");
    expectSameConversation(first, waiting);
    const events = await expectShort(t, waiting);
    expect(said(waiting)).toContain("The part arrived.");
    expect(events.executionScope).toContain("dependency-blocked interaction");

    await t.db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, blocker));
    await issueService(t.db).update(t.issueId, { status: "in_progress" });
    const third = await wake(t, "issue_blockers_resolved", { source: "issue.blockers_resolved" });
    await expectChanged(t, first, third, "issue_blockers_resolved", "issue status: in_progress");
    expect(third.turn!.message).not.toContain("BOX-9 Repair the scale");
    await expectNextShort(t, first, "Weigh it again.");
  }, 120_000);

  it("a parent task's new status comes with the new message", async () => {
    const parentId = randomUUID();
    const { t, first } = await started({}, async t => {
      await t.db.insert(issues).values({ id: parentId, companyId: t.companyId, identifier: "BOX-1", title: "Stocktaking", status: "in_progress", priority: "medium",
        responsibleUserId: t.owner });
      await t.db.update(issues).set({ parentId }).where(eq(issues.id, t.issueId));
    });
    await t.db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, parentId));
    const second = await say(t, "Now the red ones.");
    await expectChanged(t, first, second, "Parent: BOX-1 Stocktaking (done)", "Now the red ones.");
    await expectNextShort(t, first, "Now the yellow ones.");

    // Its title is part of the assignment: another title is another assignment, also with another status beside it.
    await t.db.update(issues).set({ status: "in_progress", completedAt: null, title: "Stocktaking, hall 2 only" }).where(eq(issues.id, parentId));
    const third = await say(t, "And the blue ones.");
    await expectChanged(t, first, third, "Parent: BOX-1 Stocktaking, hall 2 only (in_progress)", "And the blue ones.");
    await expectNextShort(t, first, "And the black ones.");
  }, 120_000);

  it("a long description stays with the conversation, and an edit behind the wake's cut is still noticed", async () => {
    const brief = (last: string) => `${"Count every box in the hall and write its number down. ".repeat(260)}${last}`;
    expect(brief("").length).toBeGreaterThan(12_000);
    const { t, first } = await started({}, t => t.db.update(issues).set({ description: brief("Report on Friday.") }).where(eq(issues.id, t.issueId)));
    expect(first.turn!.message).toContain("Report on Friday.");
    const second = await say(t, "Now the red ones.");
    expectSameConversation(first, second);
    await expectShort(t, second);
    expect(said(second)).toEqual(["Now the red ones."]);
    expect(second.turn!.message).not.toContain("Count every box in the hall");

    await t.db.update(issues).set({ description: brief("Do not report at all.") }).where(eq(issues.id, t.issueId));
    const third = await say(t, "And the blue ones.");
    expect(short(third)).toBeNull();
    expect(third.turn!.message).toContain("Do not report at all.");
    expect(await reasons(t, third)).toEqual(["assignment_changed"]);
  }, 120_000);

  it("a task given back after a recovery goes on in a short turn, with its one instruction", async () => {
    const { t, first } = await started();
    await stillOpen(t);
    const second = await wake(t, "issue_recovery_action_restored", { source: "issue.recovery_action_resolution" });
    expectSameConversation(first, second);
    await expectShort(t, second);
    expect(short(second)!.wake).toEqual({ reason: "issue_recovery_action_restored",
      instruction: "Do not narrate the recovery in your next comment — at most one short sentence; lead with the work." });
  }, 120_000);

  // The saved conversation can be older than a turn that was cut: what only that turn said may be gone, and it may have acted.
  // pre-turn-retired-attachment.fork.integration.test.ts has the restart that says so ("a lost transport").
  it("a task given back after its last turn was cut gets the whole task", async () => {
    const { t, first } = await started();
    await stillOpen(t);
    t.gate.duringTurn = async () => { throw new Error("The connection was lost"); };
    const cut = await t.message("Now the red ones.");
    delete t.gate.duringTurn;
    expect(cut!.row).toMatchObject({ status: "failed", nativeSessionId: first.row.nativeSessionId });
    // The server's own attempts to go on with that run are used up: only the class of its end is set here.
    await t.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", recoveryState: "blocked", leaseOwner: null })
      .where(eq(nativeRunFinalizations.runId, cut!.row.id));
    // A person gives the task back: the hold of the cut run is over, and the page sends this wake (routes/issues.ts).
    await t.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() }).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    await stillOpen(t);
    const second = await wake(t, "issue_recovery_action_restored", { source: "issue.recovery_action_resolution" });
    expectSameConversation(first, second);
    expect(short(second)).toBeNull();
    // Its new messages are counted from the last run that ended well, not from the cut one.
    expect(await reasons(t, second)).toEqual(["delta_of_another_run"]);
    expect(second.turn!.message).toContain("Now the red ones.");
  }, 120_000);

  // stall-told-once.fork.integration.test.ts has the long turn's text for both. A short turn without it would have the agent ask a person again
  // who already has the card.
  it("a stalled dependency names itself and the choices", async () => {
    const { t, first } = await started();
    const blocker = randomUUID(), card: boolean = false, tag = card ? "BOX-71" : "BOX-72";
    await t.db.insert(issues).values({ id: blocker, companyId: t.companyId, identifier: tag, title: "Repair the scale", status: "blocked", priority: "medium",
      responsibleUserId: t.owner });
    await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
    // Tell the conversation that its task is blocked before the dependency stalls.
    await t.db.update(issues).set({ status: "blocked", completedAt: null }).where(eq(issues.id, t.issueId));
    const waiting = await blockedNote(t, await helper(t), "The scale is out of service.");
    await expectChanged(t, first, waiting, "issue status: blocked", "The scale is out of service.");
    await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: blocker, kind: "run_recovery",
      ...(card ? { status: "resolved", outcome: "blocked", ownerType: "board", resolvedAt: new Date() } : { status: "escalated", ownerType: "system" }),
      cause: "native_session_retry_exhausted", fingerprint: "stall", nextAction: "Press Retry on the scale's task" });
    if (!card) {
      // Another agent works on what the stopped task waits for, so no person has to act on it.
      const worker = randomUUID(), part = randomUUID();
      await t.db.insert(agents).values({ id: worker, companyId: t.companyId, name: "Builder", status: "running", role: "engineer", adapterType: "process", adapterConfig: { command: "true" } });
      await t.db.insert(issues).values({ id: part, companyId: t.companyId, title: "Order the part", status: "in_progress", assigneeAgentId: worker });
      await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: worker, issueId: part, status: "running", startedAt: new Date(), contextSnapshot: { issueId: part } });
      await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: part, relatedIssueId: blocker, type: "blocks" });
    }
    const before = (await t.runs()).length;
    expect(await wakeWaitersOfStalledIssues(t.db, (id, options) => t.heartbeat.wakeup(id, options), { companyId: t.companyId })).toMatchObject({ woken: 1 });
    const second = await next(t, before);
    expectSameConversation(first, second);
    await expectShort(t, second);
    expect(short(second)!.wake).toEqual({ reason: "issue_blocker_stalled" });
    const told = String(short(second)!.stalledDependency);
    expect(told).toContain(`Your blocker ${tag} Repair the scale (blocked) cannot continue on its own`);
    for (const choice of ["- Reassign:", "- Block this issue"]) expect(told).toContain(choice);
    expect(told.includes("The user already has a card for it, so do not ask them again.")).toBe(card);
    expect(told.includes("- Escalate:")).toBe(!card);
    expect(told.includes("Press Retry on the scale's task")).toBe(!card);
  }, 120_000);

  it("a run that goes on after the tool-call limit gets its instruction in a short turn", async () => {
    const { t, first } = await started();
    await stillOpen(t);
    const instruction = "Continue from where the previous run stopped.";
    const second = await wake(t, "pi_tool_call_limit_reached", { source: "native_status_decision", livenessContinuationSourceRunId: first.row.id,
      livenessContinuationReason: "pi_tool_call_limit_reached", livenessContinuationInstruction: instruction });
    expectSameConversation(first, second);
    await expectShort(t, second);
    expect(short(second)).toMatchObject({ wake: { reason: "pi_tool_call_limit_reached" },
      livenessContinuation: { sourceRunId: first.row.id, reason: "pi_tool_call_limit_reached", instruction } });
  }, 120_000);

  it("a conversation that could not be resumed is a new one: it starts with the whole task", async () => {
    const { t, first } = await started();
    await issueService(t.db).update(t.issueId, { priority: "high" });
    t.gate.losesSession = true;
    const second = await say(t, "Now the red ones.");
    expect(second.turn!.how).toBe("opened");
    expect(short(second)).toBeNull();
    expect(second.turn!.message).toContain("Now the red ones.");
    expect(second.row.id).not.toBe(first.row.id);
  }, 120_000);

  // The server has the short turn ready, because it still counts on the conversation. Then the conversation cannot be opened,
  // and a new one takes its place in the same run. That one holds nothing, so it needs all that a first turn says.
  it.each(["a message", "edited instructions", "a long description", "a task given back after a recovery"] as const)(
    "the short turn is ready, but the conversation is gone: the new one gets the whole task (%s)", async form => {
    const brief = `${"Count every box in the hall and write its number down. ".repeat(form === "a long description" ? 260 : 1)}Report on Friday.`;
    const { t, first } = await started({ instructions: form === "edited instructions" },
      t => t.db.update(issues).set({ description: brief }).where(eq(issues.id, t.issueId)));
    if (form === "edited instructions") await t.editInstructions();
    if (form === "a task given back after a recovery") await stillOpen(t);
    t.gate.losesSession = true;
    const second = form === "a task given back after a recovery"
      ? await wake(t, "issue_recovery_action_restored", { source: "issue.recovery_action_resolution" }) : await say(t, "Now the red ones.");
    const saved = (await t.runs()).find(run => run.id === second.row.id)!.runnerProfileJson as { nativeExecutionInput?: { continuationPrompt?: unknown } };
    expect(typeof saved.nativeExecutionInput?.continuationPrompt, "the short turn was ready").toBe("string");
    expect(second.turn!.how).toBe("opened");
    expect(second.turn!.message).not.toContain("paperclip.native-continuation.v1");
    for (const part of ["Deploy", brief, "Count the green boxes."]) expect(second.turn!.message).toContain(part);
    if (form !== "a task given back after a recovery") expect(second.turn!.message).toContain("Now the red ones.");
    expect(await reasons(t, second)).toEqual([]);
    // From here on the new conversation is the kept one.
    t.gate.losesSession = false;
    const third = await say(t, "And the blue ones.");
    expectSameConversation(second, third);
    await expectShort(t, third);
    expect(said(third)).toContain("And the blue ones.");
    expect(third.turn!.message).not.toContain("Count the green boxes.");
  }, 120_000);

  // The opening of a long task leaves most of its history out, says so, and records it (opening-history-receipt.ts). Neither
  // a change that the short turn carries nor a long turn between two short ones brings that history back.
  it("a long task's old messages stay told across these changes, and after a long turn", async () => {
    const old = 400;
    const { t, first } = await started({ instructions: true }, async t => {
      const start = Date.now() - (old + 24 * 60) * 60_000;
      await t.db.insert(issueComments).values(Array.from({ length: old }, (_, index) => ({ companyId: t.companyId, issueId: t.issueId,
        body: `Entry ${index}: ${"ledger line ".repeat(80)}`, createdAt: new Date(start + index * 60_000), updatedAt: new Date(start + index * 60_000),
        ...(index % 2 ? { authorType: "agent" as const, authorAgentId: t.agentId } : { authorType: "user" as const, authorUserId: t.owner }) })));
    });
    expect(first.turn!.message).toContain("older messages");
    const onlyNew = async (ran: Ran, body: string) => {
      const events = await expectShort(t, ran);
      expect(said(ran)).toEqual([body]);
      expect(ran.turn!.message).not.toContain("ledger line");
      return events;
    };
    // What the first opening left out of the person's messages follows whole, a few in each turn, until none is left.
    let turns = 0;
    for (let ran = await say(t, "Go on."); said(ran)?.some(body => body.startsWith("Entry ")); ran = await say(t, "Go on.")) expect(++turns).toBeLessThan(5);
    await t.editInstructions();
    expect((await onlyNew(await say(t, "Now the red ones."), "Now the red ones.")).agentInstructionsUpdate).toContain("Agent instructions changed");
    await onlyNew(await say(t, "And the blue ones."), "And the blue ones.");
    // A change that keeps the long turn: the whole task once, and the next turn is short again.
    await t.db.update(issues).set({ title: "Deploy on Monday" }).where(eq(issues.id, t.issueId));
    const long = await say(t, "And the black ones.");
    expect(short(long)).toBeNull();
    expect(await reasons(t, long)).toEqual(["assignment_changed"]);
    await onlyNew(await say(t, "And the white ones."), "And the white ones.");
  }, 240_000);

  it.each([
    ["another priority", "assignment_changed", async (t: Seeded) => { await t.db.update(issues).set({ priority: "high" }).where(eq(issues.id, t.issueId)); }],
    ["another title", "assignment_changed", async (t: Seeded) => { await t.db.update(issues).set({ title: "Deploy on Monday" }).where(eq(issues.id, t.issueId)); }],
  ] as const)("the task's own change keeps the long turn, and the run says why: %s", async (_name, reason, change) => {
    const { t, first } = await started();
    await change(t);
    const second = await say(t, "Now the red ones.");
    expectSameConversation(first, second);
    expect(short(second)).toBeNull();
    expect(second.turn!.message).toContain("Now the red ones.");
    expect(await reasons(t, second)).toEqual([reason]);
    const third = await say(t, "And the blue ones.");
    await expectShort(t, third);
    expect(await reasons(t, third)).toEqual([]);
  }, 120_000);

  it.each([[2, 140_000], [3, 100_000]])("a task that became blocked names its blocker beside %i messages of %i characters", async (count, size) => {
    const { t, first } = await started();
    const blocker = randomUUID(), other = await helper(t), tag = `PASTE-${count}`;
    await t.db.insert(issues).values({ id: blocker, companyId: t.companyId, identifier: tag, title: "Repair the scale", status: "in_progress", priority: "medium",
      assigneeAgentId: other, responsibleUserId: t.owner });
    await issueService(t.db).update(t.issueId, { status: "blocked", blockedByIssueIds: [blocker] });
    const paste = (index: number) => issueService(t.db).addComment(t.issueId, `Paste ${index}: ${"q".repeat(size)}`, { userId: t.owner },
      { clientRequestId: randomUUID(), authorType: "user" });
    for (let index = 1; index < count; index++) await paste(index);
    const last = await paste(count);
    const second = await wake(t, "issue_commented", { commentId: last.id, wakeCommentId: last.id, source: "issue.comment" });
    await expectChanged(t, first, second, "issue status: blocked", `${tag} Repair the scale (in_progress)`, `Paste ${count}: `);
    // What the long turn shortened follows whole. No message is lost by it.
    const whole = new Set<number>(), look = (ran: Ran) => { for (let index = 1; index <= count; index++) if (ran.turn!.message.includes(`Paste ${index}: ${"q".repeat(size)}`)) whole.add(index); };
    look(second);
    for (let turn = 0; turn < 4; turn++) {
      const more = await blockedNote(t, other, "Go on.");
      expectSameConversation(first, more);
      await expectShort(t, more);
      look(more);
      if (whole.size === count) break;
    }
    expect([...whole].sort()).toEqual(Array.from({ length: count }, (_, index) => index + 1));
  }, 120_000);
});
