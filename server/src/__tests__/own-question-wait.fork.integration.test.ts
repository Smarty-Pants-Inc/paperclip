// Fork-only. The agent's own open question beside a native run that a hard server restart cut off.
//
// A real server process on a real database, reached only through its HTTP routes, and its own workers after a hard
// restart: restart recovery, the release that blocks the task, the recovery passes and the fresh-continuation
// fallback. Server A serves while each case's cut run is seeded; it is then killed with SIGKILL and server B starts
// on the same database. Each case has its own company, and nothing is deleted between cases.
//
// Seeded, because no route makes it without a provider: the paperclip_runner agent, the native run with its
// coordinator (naming server A as its controller), its provider events and remote-workspace reference, an earlier
// run of the same agent, and the task's status and execution lock as those runs hold them. Never seeded: a hold, a
// block or a check mark; those are the server's. Every card is raised through the interactions route: the agent's
// own question with the agent's key under the asking run, a board user's card as the board.
//
// The moment every case reads is the question verdict: a check mark of kind person_owned, reason question_pending, on
// a settled hold. R2 asserts what the person should see once the view follows the open question, on every Inbox read
// for at least 60 seconds after that verdict. S2 and the N cases record the base on the first reads after the person's
// act and at the event that act leads to; the head must equal the base there, compared by phase, with identities
// normalized and each check's next time taken relative to the check. The L cases also read that no check mark carries
// the flag `ownQuestionOnly`. The end of a case (the fallback's next check an hour out, a saved wake's fate, the
// answer at the provider's entry) and W1 (each hold followed from its own starting count across that check) are
// followed on the real server by the drive, not waited for here. The reads are written to the probe file
// ($OWN_QUESTION_PROBE, or a file under the temp directory).
//
// Not built here: shape R1 (the cut run's own question, with a completed system save of its files) and the cases made
// from it (S1, S3, N3). That save completes only through a sandbox provider that holds the run's files, and the
// built-in test provider holds none. The card variants (L1 to L5) are made from shape R2 instead, each with the same
// one change. N2's withdrawal is the board's, through the withdraw route.
import { createHash, randomUUID } from "node:crypto";
import { appendFileSync, readFileSync, readlinkSync } from "node:fs";
import { hostname, tmpdir } from "node:os";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { maintenanceDatabaseSupport } from "./helpers/maintenance/environment.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

type Server = Awaited<ReturnType<typeof startMaintenanceServer>>;
type Json = Record<string, any>;

const support = process.platform === "linux" ? await maintenanceDatabaseSupport()
  : { supported: false, reason: "the cut run's controller is named by its Linux process space" };
const describeDatabase = support.supported ? describe : describe.skip;
if (!support.supported) console.warn(`Skipping own-question wait tests: ${support.reason ?? "unsupported environment"}`);

const PROBE = process.env.OWN_QUESTION_PROBE ?? path.join(tmpdir(), `own-question-wait-probe-${process.pid}.jsonl`);
const probe = (event: string, data: unknown) =>
  appendFileSync(PROBE, `${JSON.stringify({ at: new Date().toISOString(), event, ...data as object })}\n`);

/** The process space a server on this host records for its own PIDs: host, kernel boot and PID namespace. */
function processSpace(): string {
  const parts = [hostname(), readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim(), readlinkSync("/proc/self/ns/pid")];
  return createHash("sha256").update(parts.join("\0")).digest("hex").slice(0, 32);
}

/** When a PID started, from the kernel's own record (clock ticks after boot). */
function processStartedAt(pid: number): Date {
  const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
  const ticks = Number(stat.slice(stat.lastIndexOf(")") + 2).split(" ")[19]);
  const bootSeconds = Number(/^btime (\d+)$/m.exec(readFileSync("/proc/stat", "utf8"))![1]);
  return new Date(bootSeconds * 1000 + ticks * 10);
}

/** Polls one read until it holds, with one deadline. */
async function until<T>(label: string, deadlineMs: number, read: () => Promise<T>, done: (value: T) => boolean): Promise<T> {
  const deadline = Date.now() + deadlineMs;
  let last = await read();
  while (!done(last)) {
    if (Date.now() >= deadline) throw new Error(`${label}: not reached in ${deadlineMs} ms; last read ${JSON.stringify(last).slice(0, 4_000)}`);
    await delay(500);
    last = await read();
  }
  return last;
}

const QUESTION = { kind: "ask_user_questions", title: "The finish line", summary: "Which finish line? Pick a or b.",
  payload: { version: 1, title: "The finish line", questions: [{ id: "finish", prompt: "Which finish line?", selectionMode: "single",
    required: true, options: [{ id: "a", label: "A second song" }, { id: "b", label: "The lesson layout" }] }] } };
const CONFIRMATION = { kind: "request_confirmation", title: "Confirm the finish line",
  payload: { version: 1, prompt: "Is the finish line a second song?" } };

/**
 * One case. `cut` is how the assignment run ends at the restart:
 * - `restart`: shape R2's run. It made provider calls on a remote sandbox and left no checkpoint, so restart recovery
 *   cannot prove how its session ended and fails it through its no-claim branch; the release then blocks the task
 *   from In review.
 * - `none`: no run is live at the restart (the question's own run ended first).
 */
type CaseSpec = {
  name: string;
  status: "in_review" | "in_progress";
  cut: "restart" | "none";
  /** The cards on the task when the server restarts, in the order they are raised. */
  cards: Array<"earlier_run_question" | "earlier_run_confirmation" | "earlier_run_question_on_accept"
    | "board_question_naming_cut_run" | "earlier_run_question_to_agent">;
};
const CASES = {
  R2: { name: "R2", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  S2: { name: "S2", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  N1: { name: "N1", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  N2skip: { name: "N2skip", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  N2cancel: { name: "N2cancel", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  N2withdraw: { name: "N2withdraw", status: "in_review", cut: "restart", cards: ["earlier_run_question"] },
  L1: { name: "L1", status: "in_review", cut: "restart", cards: ["earlier_run_confirmation"] },
  L2: { name: "L2", status: "in_review", cut: "restart", cards: ["earlier_run_question_on_accept"] },
  L3: { name: "L3", status: "in_review", cut: "restart", cards: ["board_question_naming_cut_run"] },
  L4: { name: "L4", status: "in_review", cut: "restart", cards: ["earlier_run_question_to_agent"] },
  L5: { name: "L5", status: "in_review", cut: "restart", cards: ["earlier_run_question", "earlier_run_confirmation"] },
  L10a: { name: "L10a", status: "in_review", cut: "restart", cards: [] },
  L10b: { name: "L10b", status: "in_review", cut: "none", cards: ["earlier_run_question"] },
} satisfies Record<string, CaseSpec>;
type CaseName = keyof typeof CASES;
type Seeded = { spec: CaseSpec; companyId: string; agentId: string; issueId: string; cutRunId: string | null;
  earlierRunId: string; cardIds: string[] };

describeDatabase("the agent's own open question beside a native run cut off by a hard restart", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let fixture: ReturnType<typeof createDb> | undefined;
  let server: Server | undefined;
  const seeded = new Map<CaseName, Seeded>();

  /** Raises one card through the interactions route, as its maker does. */
  async function raise(a: Server, s: Omit<Seeded, "cardIds">, card: CaseSpec["cards"][number], token: string, otherAgentId: string) {
    const asAgent = { authorization: `Bearer ${token}`, "x-paperclip-run-id": s.earlierRunId };
    const body = card === "earlier_run_confirmation" ? CONFIRMATION
      : card === "earlier_run_question_on_accept" ? { ...QUESTION, continuationPolicy: "wake_assignee_on_accept" }
      : card === "earlier_run_question_to_agent" ? { ...QUESTION, continuationPolicy: "wake_assignee", addresseeAgentId: otherAgentId }
      : card === "board_question_naming_cut_run" ? { ...QUESTION, continuationPolicy: "wake_assignee", sourceRunId: s.cutRunId }
      : { ...QUESTION, continuationPolicy: "wake_assignee" };
    const created = await a.api<Json>("POST", `/issues/${s.issueId}/interactions`, body,
      card === "board_question_naming_cut_run" ? {} : asAgent);
    return created.id as string;
  }

  /** One case's company, agent, task and runs, made while server A serves; the cut run names A as its controller. */
  async function seed(a: Server, db: ReturnType<typeof createDb>, spec: CaseSpec, controller: { pid: number; startedAt: Date; space: string }) {
    const company = await a.api<Json>("POST", "/companies", { name: `Own question ${spec.name}` });
    const companyId = company.id as string;
    const [agent] = await db.insert(agents).values({ companyId, name: "Task agent", role: "general", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: {}, permissions: {} }).returning();
    const [other] = await db.insert(agents).values({ companyId, name: "Reviewer", role: "general", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: {}, permissions: {} }).returning();
    const key = await a.api<Json>("POST", `/agents/${agent!.id}/keys`, { name: "own-question" });
    const issueId = randomUUID(), cutRunId = spec.cut === "restart" ? randomUUID() : null;
    const now = Date.now();
    await db.insert(issues).values({ id: issueId, companyId, identifier: `${company.issuePrefix}-1`, issueNumber: 1,
      title: `Finish-line card (${spec.name})`, status: "in_progress", priority: "medium", workMode: "standard",
      assigneeAgentId: agent!.id, responsibleUserId: "local-board" });
    // The earlier run of the same agent that raised the question, live while it asks.
    const [earlier] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent!.id, issueId, nativeIssueId: issueId,
      runtimeMode: "native", invocationSource: "assignment", status: "running", responsibleUserId: "local-board",
      startedAt: new Date(now - 12 * 60_000), createdAt: new Date(now - 13 * 60_000),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" } }).returning();
    await db.update(issues).set({ executionRunId: earlier!.id, checkoutRunId: earlier!.id }).where(eq(issues.id, issueId));
    const base = { spec, companyId, agentId: agent!.id, issueId, cutRunId, earlierRunId: earlier!.id };
    const cardIds: string[] = [];
    for (const card of spec.cards.filter(card => card !== "board_question_naming_cut_run"))
      cardIds.push(await raise(a, base, card, key.token as string, other!.id));
    // It succeeded, and the task went to In review.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(now - 6 * 60_000) }).where(eq(heartbeatRuns.id, earlier!.id));
    await db.update(issues).set({ status: spec.status, executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
    if (cutRunId) {
      // The later assignment run, live on a remote sandbox when server A dies: it made provider calls and saved no checkpoint.
      const startedAt = new Date(now - 90_000);
      await db.insert(heartbeatRuns).values({ id: cutRunId, companyId, agentId: agent!.id, status: "running", runtimeMode: "native",
        nativeIssueId: issueId, issueId, invocationSource: "assignment", triggerDetail: "system", startedAt, createdAt: startedAt,
        nativeSessionId: randomUUID(), runnerInstanceId: randomUUID(), responsibleUserId: "local-board",
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" }, resultJson: { firstTurnDispatchCommitted: true },
        runnerProfileJson: { mode: "native", remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId: randomUUID(),
          leaseId: randomUUID(), providerLeaseId: `sandbox://test/${cutRunId}`, remoteCwd: `/workspace/${issueId}`, epoch: 3,
          state: "prepared", snapshotId: null } } } as typeof heartbeatRuns.$inferInsert);
      await db.update(issues).set({ executionRunId: cutRunId, checkoutRunId: cutRunId }).where(eq(issues.id, issueId));
      await db.insert(nativeRunFinalizations).values({ runId: cutRunId, companyId, issueId, phase: "observed", attempt: 1,
        leaseOwner: `runner-instance:${randomUUID()}`, leaseExpiresAt: new Date(now + 30_000), controllerBootId: randomUUID(),
        controllerPid: controller.pid, controllerProcessStartedAt: controller.startedAt, controllerHostHash: controller.space,
        controllerGeneration: 1 });
      await db.insert(heartbeatRunEvents).values([
        { companyId, runId: cutRunId, agentId: agent!.id, seq: 1, eventType: "adapter.invoke", stream: "system", level: "info",
          message: "adapter invoked", payload: {} },
        { companyId, runId: cutRunId, agentId: agent!.id, seq: 2, eventType: "tool.execution.started", stream: "system", level: "info",
          message: "tool started", payload: {} },
      ]);
      await db.update(heartbeatRuns).set({ nextEventSeq: 3 } as Partial<typeof heartbeatRuns.$inferInsert>).where(eq(heartbeatRuns.id, cutRunId));
      if (spec.cards.includes("board_question_naming_cut_run")) cardIds.push(await raise(a, base, "board_question_naming_cut_run", key.token as string, other!.id));
    }
    seeded.set(spec.name as CaseName, { ...base, cardIds });
  }

  beforeAll(async () => {
    await prepareMaintenanceRuntime();
    database = await startEmbeddedPostgresTestDatabase("own-question-wait-");
    fixture = createDb(database.connectionString, { maxConnections: 2 });
    const a = await startMaintenanceServer(database.connectionString);
    try {
      const controller = { pid: a.pid!, startedAt: processStartedAt(a.pid!), space: processSpace() };
      for (const spec of Object.values(CASES)) await seed(a, fixture, spec, controller);
    } finally {
      // A hard restart: server A dies with its runs live.
      process.kill(a.pid!, "SIGKILL");
      await until("server A exit", 30_000, async () => a.signalCode ?? a.exitCode, value => value !== null);
      await a.stop();
    }
    probe("restart", { cases: Object.fromEntries([...seeded].map(([name, s]) => [name, { companyId: s.companyId, issueId: s.issueId,
      cutRunId: s.cutRunId, earlierRunId: s.earlierRunId, cardIds: s.cardIds }])) });
    server = await startMaintenanceServer(database.connectionString);
  }, 600_000);

  afterAll(async () => {
    const errors: unknown[] = [];
    for (const step of [() => server?.stop(), () => fixture?.$client.end({ timeout: 5 }), () => database?.cleanup()]) {
      try { await step(); } catch (error) { errors.push(error); }
    }
    if (errors.length) throw new AggregateError(errors, "own-question wait cleanup failed");
  }, 120_000);

  /** What the person sees, and the hold rows, through the routes a person's Inbox and task page read. */
  async function view(s: Seeded) {
    const feed = await server!.api<Json>("GET", `/companies/${s.companyId}/attention`);
    const task = await server!.api<Json>("GET", `/issues/${s.issueId}`);
    const holds = s.cutRunId ? (await server!.api<Json>("GET", `/issues/${s.issueId}/recovery-actions?inspectSourceRunId=${s.cutRunId}`)).actions as Json[] : [];
    const runs = await server!.api<Json[]>("GET", `/issues/${s.issueId}/runs`);
    const cards = await server!.api<Json>("GET", `/issues/${s.issueId}/interactions`);
    const agent = await server!.api<Json>("GET", `/agents/${s.agentId}`);
    const company = await server!.api<Json>("GET", `/companies/${s.companyId}`);
    const activity = await server!.api<Json[]>("GET", `/issues/${s.issueId}/activity`);
    const items = (feed.items ?? []) as Json[];
    const cardList = (Array.isArray(cards) ? cards : cards.items ?? cards.interactions ?? []) as Json[];
    return {
      // The facts the six conditions rest on that a route shows (saved wakes, deliveries and the caps' counts do not).
      facts: { statusVersion: task.statusVersion, assigneeUserId: task.assigneeUserId ?? null, agentStatus: agent.status,
        companyStatus: company.status, blockedBy: task.blockedBy ?? task.blockedByIssueIds ?? null,
        cards: cardList.map(card => ({ kind: card.kind, status: card.status, continuationPolicy: card.continuationPolicy,
          byAgent: card.createdByAgentId === s.agentId, byUser: Boolean(card.createdByUserId), toAgent: Boolean(card.addresseeAgentId),
          dismissed: Boolean(card.dismissedAt) })),
        block: activity.filter(entry => entry.action === "issue.updated" && entry.details?.status === "blocked")
          .map(entry => ({ previousStatus: entry.details?.previousStatus, reason: entry.details?.reason, unblockOwner: entry.details?.unblockOwner })),
        activity: activity.map(entry => entry.action as string) },
      inbox: items.filter(item => JSON.stringify(item).includes(s.issueId)).map(item => item.sourceKind as string).sort(),
      inboxAll: items.map(item => item.sourceKind as string).sort(),
      failedRunCard: items.some(item => item.sourceKind === "failed_run"),
      status: task.status as string,
      interruption: task.interruption ? { state: task.interruption.state, canRetry: task.interruption.canRetry === true,
        userAction: task.interruption.userAction ?? null } : null,
      executionBlockerCanRetry: task.executionBlocker ? task.executionBlocker.canRetry === true : null,
      canRetry: task.interruption?.canRetry === true,
      flagged: holds.filter(hold => hold.evidence?.freshContinuationCheck?.ownQuestionOnly !== undefined).map(hold => String(hold.fingerprint).split(":")[0]),
      holds: holds.map(hold => ({ fingerprint: String(hold.fingerprint).split(":")[0], cause: hold.cause, ownerType: hold.ownerType,
        status: hold.status, outcome: hold.outcome, replay: hold.evidence?.automaticRecovery?.replay ?? null,
        check: hold.evidence?.freshContinuationCheck ? { kind: hold.evidence.freshContinuationCheck.kind,
          reason: hold.evidence.freshContinuationCheck.reason,
          nextCheckInMinutes: Math.round((hold.evidence.freshContinuationCheck.nextCheckAt - hold.evidence.freshContinuationCheck.checkedAt) / 60_000) } : null,
        continuationRunId: hold.evidence?.freshContinuation?.continuationRunId ?? null })),
      runs: runs.map(run => ({ id: (run.runId ?? run.id) as string, status: run.status as string, errorCode: (run.errorCode ?? null) as string | null,
        startedAt: (run.startedAt ?? null) as string | null, createdAt: run.createdAt as string,
        retryOfRunId: (run.retryOfRunId ?? null) as string | null })),
    };
  }
  type View = Awaited<ReturnType<typeof view>>;

  /** The question verdict: a check mark of kind person_owned, reason question_pending, on a settled hold. */
  const isVerdict = (hold: View["holds"][number]) => hold.status === "resolved" && hold.outcome === "blocked" && hold.replay === "blocked"
    && hold.check?.kind === "person_owned" && hold.check.reason === "question_pending";
  async function afterCheckMark(name: CaseName) {
    const s = seeded.get(name)!;
    const seen = await until(`${name} question verdict`, 120_000, () => view(s), current => current.holds.some(isVerdict));
    probe("after_check_mark", { case: name, ...seen });
    return { s, seen };
  }

  /** The runs made since a person's act, labelled by their place, not their ids. */
  function runsSince(before: View, after: View, cutRunId: string | null) {
    const known = new Set(before.runs.map(run => run.id));
    return after.runs.filter(run => !known.has(run.id)).map(run => ({ status: run.status, errorCode: run.errorCode,
      started: run.startedAt !== null, retryOfCutRun: run.retryOfRunId !== null && run.retryOfRunId === cutRunId }));
  }

  const verdictHold = [expect.objectContaining({ fingerprint: "native-restart", cause: "native_restart_recovery_blocked",
    ownerType: "board", status: "resolved", outcome: "blocked", replay: "blocked",
    check: { kind: "person_owned", reason: "question_pending", nextCheckInMinutes: 60 } })];

  it("R2: shows only the question, with no blocker item and no Retry, on every read for 60 seconds after the verdict", async () => {
    const { s, seen } = await afterCheckMark("R2");
    // The cut run: failed by restart recovery's no-claim branch; the task blocked from In review; the hold settled.
    expect(seen.runs.find(run => run.id === s.cutRunId)).toMatchObject({ status: "failed", errorCode: "native_restart_recovery_blocked" });
    expect(seen.status).toBe("blocked");
    expect(seen.holds).toEqual(verdictHold);
    // The Problem beside the question is the bare blocker item, not a card that option F leaves alone.
    expect(seen.inboxAll.filter(kind => ["failed_run", "recovery_action"].includes(kind))).toEqual([]);
    // Every read of the person's view from the verdict until at least 60 seconds later.
    const reads: Array<{ at: string; inbox: string[]; canRetry: boolean }> = [];
    const firstAt = Date.now();
    await until("R2 Inbox reads across 60 seconds", 120_000, async () => {
      const current = await view(s);
      reads.push({ at: new Date().toISOString(), inbox: current.inbox, canRetry: current.canRetry });
      return current;
    }, () => Date.now() - firstAt >= 60_000);
    probe("r2_reads", { case: "R2", reads });
    expect.soft(reads.filter(read => read.inbox.includes("blocker_attention")).length).toBe(0);
    expect.soft(reads.filter(read => read.canRetry).length).toBe(0);
    expect(reads.every(read => read.inbox.includes("issue_thread_interaction"))).toBe(true);
  }, 300_000);

  it("S2, R2 answered: the runs, holds and task status in the 150 seconds after the answer are the base's", async () => {
    const { s, seen } = await afterCheckMark("S2");
    await server!.api("POST", `/issues/${s.issueId}/interactions/${s.cardIds[0]}/respond`,
      { answers: [{ questionId: "finish", optionIds: ["a"] }] });
    // The answer's delivery is recorded; then the first started run of the assignee, or the deadline.
    await until("S2 answer delivered", 60_000, () => server!.api<Json[]>("GET", `/issues/${s.issueId}/activity`),
      activity => activity.some(entry => entry.action === "issue.question_response_delivered"));
    let started = true;
    const after = await until("S2 started run since the answer", 150_000, () => view(s),
      current => runsSince(seen, current, s.cutRunId).some(run => run.started)).catch(error => { started = false; return error; });
    const atRest = started ? await until("S2 runs ended", 150_000, () => view(s),
      current => !current.runs.some(run => ["queued", "running", "scheduled_retry"].includes(run.status))) : await view(s);
    const record = { started, runsSinceAnswer: runsSince(seen, atRest, s.cutRunId), holds: atRest.holds, status: atRest.status,
      inbox: atRest.inbox, interruption: atRest.interruption, executionBlockerCanRetry: atRest.executionBlockerCanRetry };
    probe("s2_record", { case: "S2", record, view: atRest, lastWait: started ? null : String(after) });
    // The base's own record (f0ebde60): the answer is saved behind the stop checks and starts no run in this time.
    expect(record).toEqual({ started: false, runsSinceAnswer: [], status: "blocked", inbox: ["blocker_attention"],
      interruption: { state: "failed", canRetry: true, userAction: null }, executionBlockerCanRetry: true, holds: verdictHold });
  }, 600_000);

  /** Ends the question without an answer through its route, and reads the person's view at once. */
  async function endWithoutAnswer(name: CaseName, ending: "dismiss" | "skip" | "cancel" | "withdraw") {
    const { s, seen } = await afterCheckMark(name);
    await server!.api("POST", `/issues/${s.issueId}/interactions/${s.cardIds[0]}/${ending}`, ending === "dismiss" ? {} : { reason: "Not needed now." });
    const atOnce = await view(s);
    probe("ending_at_once", { case: name, ending, view: atOnce, runsSince: runsSince(seen, atOnce, s.cutRunId) });
    return { s, seen, atOnce };
  }

  it("N1, R2 dismissed: at once the base's view comes back, the blocker item and the Retry with it", async () => {
    const { atOnce } = await endWithoutAnswer("N1", "dismiss");
    expect({ status: atOnce.status, inbox: atOnce.inbox, interruption: atOnce.interruption, holds: atOnce.holds }).toEqual({
      status: "blocked", inbox: ["blocker_attention"], interruption: { state: "failed", canRetry: true, userAction: null }, holds: verdictHold });
  }, 300_000);

  it("N2, R2 skipped: the cut run continues from saved work, and nothing is left for the person", async () => {
    const { s } = await endWithoutAnswer("N2skip", "skip");
    const continued = await until("N2 skip: continuation started", 120_000, () => view(s),
      current => current.runs.some(run => run.retryOfRunId === s.cutRunId && run.startedAt !== null));
    probe("ending_continued", { case: "N2skip", view: continued });
    expect(continued.holds).toEqual([expect.objectContaining({ fingerprint: "native-restart", status: "resolved", outcome: "restored" })]);
    expect(continued.facts.activity).toContain("issue.thread_interaction_skipped");
  }, 300_000);

  it("N2, R2 cancelled by the person: at once the blocker item stays, and the settled hold keeps its verdict", async () => {
    const { atOnce } = await endWithoutAnswer("N2cancel", "cancel");
    expect({ status: atOnce.status, inbox: atOnce.inbox, holds: atOnce.holds }).toEqual({
      status: "blocked", inbox: ["blocker_attention"], holds: verdictHold });
  }, 300_000);

  it("N2, R2 withdrawn by the board: at once the blocker item stays, and the settled hold keeps its verdict", async () => {
    const { atOnce } = await endWithoutAnswer("N2withdraw", "withdraw");
    expect({ status: atOnce.status, inbox: atOnce.inbox, holds: atOnce.holds }).toEqual({
      status: "blocked", inbox: ["blocker_attention"], holds: verdictHold });
  }, 300_000);

  /** L cases: shape R2 with one thing changed. The person's view and the hold rows are the base's. */
  async function settled(name: CaseName) {
    const s = seeded.get(name)!;
    const seen = await until(`${name} verdict`, 120_000, () => view(s),
      current => current.holds.some(hold => hold.check && hold.check.kind !== "exact_recovery_pending")
        || current.holds.some(hold => hold.status === "resolved" && hold.outcome === "restored"));
    probe("l_case", { case: name, ...seen });
    // The L line: no check that applies carries the flag (on the base none ever does).
    expect(seen.flagged).toEqual([]);
    return seen;
  }
  const settledHold = (reason: string) => [expect.objectContaining({ fingerprint: "native-restart", cause: "native_restart_recovery_blocked",
    ownerType: "board", status: "resolved", outcome: "blocked", replay: "blocked",
    check: { kind: "person_owned", reason, nextCheckInMinutes: 60 } })];

  it("L1: a confirmation in place of the question keeps the blocker item and the Retry", async () => {
    const seen = await settled("L1");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention", "issue_thread_interaction"], canRetry: true, status: "blocked", holds: settledHold("question_pending") });
  }, 180_000);

  it("L2: a question that wakes only on acceptance keeps the blocker item and the Retry", async () => {
    const seen = await settled("L2");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention", "issue_thread_interaction"], canRetry: true, status: "blocked", holds: settledHold("question_pending") });
  }, 180_000);

  it("L3: a board user's question that names the cut run keeps the blocker item and the Retry", async () => {
    const seen = await settled("L3");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention", "issue_thread_interaction"], canRetry: true, status: "blocked", holds: settledHold("question_pending") });
  }, 180_000);

  it("L4: a question addressed to an agent keeps the blocker item and the Retry", async () => {
    const seen = await settled("L4");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention"], canRetry: true, status: "blocked", holds: settledHold("question_pending") });
  }, 180_000);

  it("L5: a confirmation beside the question keeps the blocker item and the Retry", async () => {
    const seen = await settled("L5");
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["blocker_attention", "issue_thread_interaction", "issue_thread_interaction"], canRetry: true, status: "blocked",
      holds: settledHold("question_pending") });
  }, 180_000);

  it("L10a control: with no question, the cut run continues in a fresh run from saved work", async () => {
    const s = seeded.get("L10a")!;
    const seen = await until("L10a continuation started", 120_000, () => view(s),
      current => current.runs.some(run => run.id !== s.cutRunId && run.retryOfRunId === s.cutRunId && run.startedAt !== null));
    probe("l_case", { case: "L10a", ...seen });
    // The continuation itself fails on this box (no provider), so only these lasting facts are read.
    expect(seen.holds).toEqual([expect.objectContaining({ fingerprint: "native-restart", status: "resolved", outcome: "restored" })]);
  }, 180_000);

  it("L10b control: a question whose run ended before the restart shows only the question", async () => {
    const s = seeded.get("L10b")!;
    const seen = await view(s);
    probe("l_case", { case: "L10b", ...seen });
    expect({ inbox: seen.inbox, canRetry: seen.canRetry, status: seen.status, holds: seen.holds }).toEqual({
      inbox: ["issue_thread_interaction"], canRetry: false, status: "in_review", holds: [] });
  }, 60_000);
});
