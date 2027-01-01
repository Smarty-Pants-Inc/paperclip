// test-budget:allow-standalone-db: the restart fixture owns the Runner, the controller and the session database.
import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, ne, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, documentRevisions, heartbeatRuns, issueComments, issueDocuments, issues,
  issueRecoveryActions, issueThreadInteractions, statusDecisionEffects, statusDecisions } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { prepareIssueMonitorUpdate, setTaskMonitorSchema } from "../issue-monitors.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary,
  type PrpStructuredRunResult } from "../../vendor/paperclip-runner/index.js";
import { logger } from "../../middleware/logger.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { documentService } from "../documents.js";
import { heartbeatService } from "../heartbeat.js";
import { nativeCompletionFeedback } from "./native-completion-feedback.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

const PLAN = "1. Read the March report.\n2. List the gaps.";
const MODEL = "example/model";

// Real heartbeat, runnerd, PRP and settle. The provider command is the process boundary: a proxy that gives the fake
// app server's answers the shape of the Pi driver's, and counts the turns that reach the provider.
describeEmbeddedPostgres("a Plan-mode task on a native Pi agent", () => {
  const fixture = nativeRestartFixture();

  type Report = { artifacts?: { kind: string; ref: string }[]; reportedWorkDisposition: string;
    continuation?: { kind: string; summary: string; idempotencyKey: string } };
  type Task = { title: string; report: Report; provider?: "pi_rpc" | "codex"; workMode?: "standard" | "ask" | "planning";
    /** The turn in which the agent saves the plan with its document tool, before it reports. */
    savedInTurn?: number;
    /** The agent ends its turn without a call of the report tool. */
    unreported?: boolean;
    /** The report says itself that work is left which the task needs. */
    workLeft?: boolean;
    /** The agent sets the task a timer in every turn. It's due by the time the turn has ended. */
    ownTimer?: boolean;
    /** In its first turn, outside Plan mode, the agent sets the task a timer with its own tool and waits for it. The tool isn't there in Plan mode. */
    toolTimer?: boolean;
    /** A person sets the task to Plan while the agent works. */
    planChosenMeanwhile?: boolean;
    /** Whose the review card is by the time the report reads it. */
    cardOf?: "another company" | "another task";
    /** A report the agent makes first, once its plan is saved. */
    first?: (result: PrpStructuredRunResult, agentId: string) => Partial<PrpStructuredRunResult>;
    /** The task is in its approval stage, and this agent is the one who decides it, when it makes that first report. */
    approver?: boolean;
    /** What happens once nothing is queued any more. `sweeps` is the server looking for tasks without a next step, that many times. */
    then?: (task: { db: ReturnType<typeof createDb>; heartbeat: ReturnType<typeof heartbeatService>; companyId: string; issueId: string; agentId: string; owner: string;
      drain: () => Promise<void>; sweeps: (times: number) => Promise<void>; runs: () => Promise<(typeof heartbeatRuns.$inferSelect)[]> }) => Promise<void>;
    /** The database refuses the review card, with this text in its error. */
    cardRefused?: string };

  /** The database as a report finds it when the review card it asked for turns out to be someone else's. */
  async function withCardOf(db: ReturnType<typeof createDb>, whose: NonNullable<Task["cardOf"]>, companyId: string) {
    const id = randomUUID();
    if (whose === "another company") await db.insert(companies).values({ id, name: "Another", issuePrefix: `X${id.slice(0, 8).toUpperCase()}` });
    else await db.insert(issues).values({ id, companyId, title: "Another task", status: "todo", priority: "medium" });
    const transaction = async (...work: Parameters<typeof db.transaction>) => {
      const outcome = await db.transaction(...work) as { kind?: string; interactionId?: string } | undefined;
      if (outcome?.kind === "created") await db.update(issueThreadInteractions).set(whose === "another company" ? { companyId: id } : { issueId: id })
        .where(eq(issueThreadInteractions.id, outcome.interactionId!));
      return outcome;
    };
    return Object.create(db, { transaction: { value: transaction } }) as typeof db;
  }

  /** One task, run until nothing more is queued. */
  async function runTask(input: Task) {
    const { provider = "pi_rpc", workMode = "planning" } = input, codex = provider === "codex";
    const { companyId, runtimeRoot, temporary } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID();
    const root = join(runtimeRoot, issueId), proxy = join(root, "pi-proxy"), report = join(root, "reply.json"), turns = join(root, "turns");
    let turn = 0;
    await mkdir(root);
    await writeFile(turns, "");
    await writeFile(proxy, `#!${process.execPath}
const { spawn } = require('node:child_process');
const { appendFileSync } = require('node:fs');
const { createInterface } = require('node:readline');
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ['--state-file', ${JSON.stringify(join(root, "provider.json"))},
  '--terminal-result-file', ${JSON.stringify(report)}, '--durable-turn-ids'], { stdio: ['pipe', 'pipe', 'inherit'] });
const requests = new Map();
createInterface({input:child.stdout}).on('line', line => {
  const frame = JSON.parse(line), request = requests.get(frame.id);
  requests.delete(frame.id);
  if (frame.result && request && ${JSON.stringify(!codex)}) {
    if (request.method === 'initialize') frame.result = { user: { sessionId: 'pi' }, serverInfo: { name: 'pi', version: 'fixture' } };
    if (request.method === 'thread/start' || request.method === 'thread/resume') {
      const id = frame.result.thread.id;
      frame.result = { thread: { id, sessionId: id, cwd: request.params.cwd }, model: request.params.model };
    }
    if (request.method === 'turn/start') frame.result = { turn: { id: frame.result.turn.id, status: 'inProgress' } };
  }
  process.stdout.write(JSON.stringify(frame)+'\\n');
});
createInterface({input:process.stdin}).on('line', line => {
  const {id, method, params} = JSON.parse(line);
  if (id !== undefined) requests.set(id, {method, params});
  if (method === 'turn/start') appendFileSync(${JSON.stringify(turns)}, JSON.stringify(params.input)+'\\n');
  child.stdin.write(line+'\\n');
});
process.stdin.on('end', () => child.stdin.end());
child.on('exit', code => process.exit(code ?? 0));
`, { mode: 0o700 });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider, model: codex ? "gpt-5.5" : MODEL, lifecycleMode: "per_turn" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: input.title, status: "in_progress", priority: "medium",
      workMode, assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });

    const answers: string[] = [];
    /** What the first report was told, and how many cards the task had then. */
    let first: { answer: string; cards: number } | undefined;
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      const { runId } = execution.binding, contract = execution.completionContract.contract;
      const backend = (async () => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        const result = { schema: "paperclip.run_result.v1" as const,
          summary: "The plan is ready.", completionClaim: { contractRevision: contract.revision, objectiveSatisfied: !input.workLeft,
            criteria: contract.criteria.map(c => ({ criterionId: c.id, status: input.workLeft ? "not_satisfied" : "satisfied", evidenceRefs: [] })),
            remainingWork: input.workLeft ? [{ description: "The second step", blocksCompletion: true }] : [] },
          evidence: [], verification: [], attentionRequests: [], artifacts: [], ...input.report,
          ...(input.toolTimer && turn === 0 ? { reportedWorkDisposition: "yielded", continuation: { kind: "monitor", summary: "Look again later", idempotencyKey: "look-again" } } : {}) };
        turn += 1;
        if (input.ownTimer) {
          const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
          const now = new Date();
          const { monitor } = setTaskMonitorSchema.parse({
            idempotencyKey: "look-again",
            monitor: { nextCheckAt: new Date(now.getTime() + 50).toISOString(), notes: "Look again" },
          });
          await db.update(issues).set(prepareIssueMonitorUpdate(task!, monitor, { type: "agent", agentId }, now))
            .where(eq(issues.id, issueId));
        }
        if (input.toolTimer && turn === 1) await new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId }).execute({ tool: "set_task_monitor", callId: randomUUID(),
          arguments: { idempotencyKey: "look-again", monitor: { nextCheckAt: new Date(Date.now() + 15_000).toISOString(), notes: "Look again" } } });
        if (input.planChosenMeanwhile) await db.update(issues).set({ workMode: "planning" }).where(eq(issues.id, issueId));
        if (input.savedInTurn === turn) {
          await documentService(db).upsertIssueDocument({ issueId, key: "plan", title: "Plan", format: "markdown", body: PLAN,
            baseRevisionId: undefined, createdByAgentId: agentId, createdByRunId: runId });
          if (input.first) {
            if (input.approver) await db.update(issues).set({ executionState: { status: "pending", currentStageType: "approval",
              currentParticipant: { type: "agent", agentId } } }).where(eq(issues.id, issueId));
            const said = result as unknown as PrpStructuredRunResult;
            const answer = await nativeCompletionFeedback(db, runId, { ...said, ...input.first(said, agentId) }).catch((error: Error) => `Refused: ${error.message}`);
            first = { answer, cards: (await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId))).length };
            if (input.approver) await db.update(issues).set({ executionState: null }).where(eq(issues.id, issueId));
          }
          if (!input.unreported) answers.push(await nativeCompletionFeedback(input.cardOf ? await withCardOf(db, input.cardOf, companyId) : db,
            runId, result as unknown as PrpStructuredRunResult));
          if (input.cardOf) await db.update(issueThreadInteractions).set({ companyId, issueId }).where(eq(issueThreadInteractions.sourceRunId, runId));
        }
        await writeFile(report, JSON.stringify(result));
        return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, codexTransportFactory: recovery => {
          const bundle = createRunnerdCodexTransport({ ...(codex ? { provider } : { provider, piProxyPath: proxy, piRpcModel: MODEL }),
            runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: codex ? proxy : fakeCodexAppServer, codexArgs: [],
            stateDirectory: join(root, execution.session.normalizedSessionId!), lifecyclePolicy: execution.session.lifecyclePolicy,
            resumeProviderSession: recovery?.persistedSession, providerRecoveryPolicy: recovery?.providerRecoveryPolicy,
            prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: execution.binding.executionWorkspaceId!, runId,
              normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: `item-${runId}` },
            controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }) });
          transports.push(bundle);
          return bundle.transport;
        } });
      })();
      return { descriptor: async () => (await backend).descriptor(), openSession: async input => (await backend).openSession(input),
        recoverSession: async (session, options) => (await backend).recoverSession!(session, options) };
    } });
    if (input.cardRefused) {
      await db.execute(sql.raw(`create function refuse_review_card() returns trigger language plpgsql as $$ begin raise exception '${input.cardRefused}'; end $$`));
      await db.execute(sql`create trigger refuse_review_card before insert on ${issueThreadInteractions} for each row execute function refuse_review_card()`);
    }
    try {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      const drain = async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); };
      await drain();
      // The in-process fixture owns the deferred status pass normally run by the controller.
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
      await heartbeat.drainActiveRunExecutions();
      await input.then?.({ db, heartbeat, companyId, issueId, agentId, owner, drain,
        runs: () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt)),
        sweeps: async times => { for (let sweep = 0; sweep < times; sweep += 1) { await heartbeat.reconcileStrandedAssignedIssues();
          await heartbeat.dispatchPendingNativeStatusWakeups({ companyId }); await drain(); } } });
    } finally {
      for (const bundle of transports) await bundle.transport.close();
      if (input.cardRefused) await db.execute(sql`drop function refuse_review_card() cascade`);
    }

    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(asc(heartbeatRuns.createdAt));
    const decisions = await db.select({ reason: statusDecisions.reasonCode, effect: statusDecisionEffects.effectKind }).from(statusDecisions)
      .innerJoin(statusDecisionEffects, and(eq(statusDecisionEffects.decisionId, statusDecisions.id),
        ne(statusDecisionEffects.effectKind, "issue_status_projection")))
      .where(eq(statusDecisions.issueId, issueId)).orderBy(asc(statusDecisions.createdAt));
    const plans = await db.select({ body: documentRevisions.body }).from(issueDocuments)
      .innerJoin(documentRevisions, eq(documentRevisions.documentId, issueDocuments.documentId))
      .where(and(eq(issueDocuments.issueId, issueId), eq(issueDocuments.key, "plan")));
    const cards = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId));
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    const steps = await db.select({ owner: issueRecoveryActions.ownerType, cause: issueRecoveryActions.cause, next: issueRecoveryActions.nextAction })
      .from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.status, "active")));
    return { answers, first, status: task!.status, plans, runs, decisions, steps,
      ends: runs.map(run => ({ status: run.status, error: run.error })),
      modes: runs.map(run => (run.runnerProfileJson as { nativeExecutionInput?: { executionMode?: string } }).nativeExecutionInput?.executionMode),
      // The pass for saved wakes is the company's: it can also start what an earlier case left behind.
      turns: (await readFile(turns, "utf8")).split("\n").filter(turn => turn.includes(issueId)),
      cards: cards.map(card => ({ kind: card.kind, status: card.status, label: (card.payload as { acceptLabel?: string }).acceptLabel })) };
  }

  const SUCCEEDED = { status: "succeeded", error: null };
  const REVIEW = { kind: "request_confirmation", status: "pending", label: "Approve plan" };

  /** One Plan turn that ends with the plan saved and its review open. */
  async function planRun(input: Task) {
    const task = await runTask(input);
    expect(task.ends).toEqual([SUCCEEDED]);
    expect(task.runs[0]!.runnerProfileJson).toMatchObject({ nativeExecutionInput: { executionMode: "plan", provider: { kind: "pi_rpc" } } });
    expect(task.turns).toHaveLength(1);
    expect(task.plans).toEqual([{ body: PLAN }]);
    expect(task.cards).toEqual([REVIEW]);
    return task;
  }

  realProcessIt("runs its turn, saves the plan and asks for its review", async () => {
    // The final result carries the plan, the way a harness without a native plan mode can return one.
    await planRun({ title: "Plan April", report: { reportedWorkDisposition: "needs_review",
      artifacts: [{ kind: "native_provider_plan", ref: `<proposed_plan>\n${PLAN}\n</proposed_plan>` }] } });
  }, 120_000);

  for (const reportedWorkDisposition of ["done", "needs_review"]) {
    realProcessIt(`accepts ${reportedWorkDisposition} for a plan it saved with its document tool, though the file it plans isn't there yet`, async () => {
      const { answers, status } = await planRun({ title: "Create the file welcome.txt with one friendly line", savedInTurn: 1, report: { reportedWorkDisposition } });
      expect(answers).toEqual([expect.stringContaining("Paperclip asks the user to approve it")]);
      expect(status).toBe("in_review");
    }, 120_000);
  }

  const DONE = { reportedWorkDisposition: "done" };

  for (const cardOf of ["another company", "another task"] as const) {
    realProcessIt(`reads nothing of a review card that is ${cardOf}'s: the report gets the ordinary answer`, async () => {
      const { answers } = await planRun({ title: "Think about April", savedInTurn: 1, cardOf, report: DONE });
      expect(answers).toEqual([expect.stringMatching(/^Completion report accepted\. Task status will be committed/)]);
    }, 120_000);
  }

  const WAITS = { reportedWorkDisposition: "yielded", continuation: { kind: "response_wake", summary: "Waiting for the review", idempotencyKey: "review" } };
  const ORDINARY = "Refused: The done report includes unfinished work, failed verification, or an outstanding decision.";
  for (const [what, refusal, first] of [
    ["done with a check that failed", ORDINARY, () => ({ verification: [{ commandOrCheck: "Read the plan again", status: "failed" }] })],
    ["done with its objective not met", ORDINARY, result => ({ completionClaim: { ...result.completionClaim, objectiveSatisfied: false } })],
    ["done with a criterion not met", ORDINARY, result => ({ completionClaim: { ...result.completionClaim,
      criteria: result.completionClaim.criteria.map(criterion => ({ ...criterion, status: "not_satisfied" })) } })],
    ["done with work left that it needs", ORDINARY, result => ({ completionClaim: { ...result.completionClaim,
      remainingWork: [{ description: "The second step is not planned yet", blocksCompletion: true }] } })],
    ["a wait for a monitor", "Refused: A task in Plan mode can't wait for a monitor", () => ({ reportedWorkDisposition: "yielded",
      continuation: { kind: "monitor", summary: "Look again tomorrow", idempotencyKey: "tomorrow" } })],
    ["a review by itself", "Refused: Name a different agent to review this task.", (_result, agentId) => ({ reportedWorkDisposition: "needs_review",
      attentionRequests: [{ kind: "review", summary: "Review the plan", ownerClass: "agent", targetAgentId: agentId }] })],
    ["a review by an agent that isn't there", "Refused: The named reviewer is not available in this company.", () => ({ reportedWorkDisposition: "needs_review",
      attentionRequests: [{ kind: "review", summary: "Review the plan", ownerClass: "agent", targetAgentId: randomUUID() }] })],
  ] as [string, string, NonNullable<Task["first"]>][]) {
    realProcessIt(`refuses ${what}, also with the plan saved, and asks for no review by it; the corrected report is accepted`, async () => {
      const task = await planRun({ title: "Create the file welcome.txt with one friendly line", savedInTurn: 1, first, report: DONE });
      expect(task.first).toEqual({ answer: expect.stringContaining(refusal), cards: 0 });
      expect(task.answers).toEqual([expect.stringContaining("Paperclip asks the user to approve it")]);
      expect(task.status).toBe("in_review");
    }, 120_000);
  }

  realProcessIt("does not take a saved plan for the decision of the agent whose approval the task waits for", async () => {
    const task = await planRun({ title: "Think about April", savedInTurn: 1, approver: true, first: () => ({}), report: DONE });
    expect(task.first).toEqual({ answer: expect.stringContaining("Refused: You are the active approval participant on this task."), cards: 0 });
  }, 120_000);

  realProcessIt("accepts a wait for the answer to the review of the plan it saved", async () => {
    const { answers, status } = await planRun({ title: "Create the file welcome.txt with one friendly line", savedInTurn: 1, report: WAITS });
    expect(answers).toEqual([expect.stringContaining("Paperclip asks the user to approve it")]);
    expect(status).toBe("in_review");
  }, 120_000);


  // The report of the first row was always answered like this. The others were taken as the task's completion.
  for (const [name, provider, report] of [["waits for a review", "pi_rpc", WAITS], ["says it's done", "pi_rpc", DONE],
    ["says it's done (Codex)", "codex", DONE]] as const) {
    realProcessIt(`stays open when the agent saved no plan and ${name}: it runs once more, then a person decides`, async () => {
      const task = await runTask({ title: "Think about April", provider, report });
      expect(task.status).toBe("in_progress");
      expect(task.modes).toEqual(["plan", "plan"]);
      expect(task.ends).toEqual([SUCCEEDED, SUCCEEDED]);
      expect(task.turns).toHaveLength(2);
      expect(task.decisions).toEqual([{ reason: "plan_mode_plan_not_produced", effect: "enqueue_continuation" },
        { reason: "plan_mode_plan_not_produced", effect: "record_finalization_error" }]);
      expect([task.plans, task.cards]).toEqual([[], []]);
      expect(task.steps).toEqual([{ owner: "board", cause: "plan_mode_plan_not_produced", next: expect.stringContaining("Send it a message: ask for the plan") }]);
    }, 120_000);
  }

  // Each of the server's sweeps counted only its own runs in a row, and so did the reminder. In turn they started the agent without end.
  const REASONS = (runs: { contextSnapshot: unknown }[]) => runs.map(run => (run.contextSnapshot as { wakeReason?: string }).wakeReason);
  realProcessIt("waits for the person after that second run: no sweep starts the agent again", async () => {
    let check: unknown, afterCrash: unknown;
    const task = await runTask({ title: "Think about April", report: DONE, then: async t => {
      await t.sweeps(4);
      // The other sweep looks at a task only some time after its last run.
      const earlier = new Date(Date.now() - 20 * 60_000);
      await t.db.update(heartbeatRuns).set({ finishedAt: earlier }).where(eq(heartbeatRuns.agentId, t.agentId));
      await t.db.update(issues).set({ updatedAt: earlier }).where(eq(issues.id, t.issueId));
      check = await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
      await t.drain();
      // A newer run that fell over isn't what the person was asked about: the sweep looks after it as ever.
      await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, status: "failed", errorCode: "process_lost", responsibleUserId: t.owner, runnerProfileJson: {},
        startedAt: earlier, finishedAt: earlier, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "fell over" } });
      afterCrash = await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
      await t.drain();
    } });
    expect(REASONS(task.runs).slice(0, 3)).toEqual(["manual", "issue_status_changed", "fell over"]);
    expect(afterCrash).not.toMatchObject({ verdict: { clause: "waiting" } });
    expect(check).toMatchObject({ verdict: { kind: "ok", clause: "waiting" } });
    expect(task.status).toBe("in_progress");
  }, 240_000);

  realProcessIt("answers the person's next message, reminds once more and waits again", async () => {
    const task = await runTask({ title: "Think about April", report: DONE, then: async t => {
      await t.sweeps(2);
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: "Is it done?" }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: t.owner,
        payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      await t.drain();
      await t.sweeps(4);
    } });
    expect(REASONS(task.runs)).toEqual(["manual", "issue_status_changed", "issue_commented", "issue_status_changed"]);
    expect(task.turns[2]).toContain("Is it done?");
  }, 240_000);

  realProcessIt("the task's timer starts the agent once and it's reminded once: a timer that it sets itself each time starts it no more until a person writes", async () => {
    const counts: number[] = [];
    const task = await runTask({ title: "Think about April", ownTimer: true, report: DONE, then: async t => {
      const timers = async () => {
        for (let due = 0; due < 5; due += 1) { await t.heartbeat.tickIssueMonitors(); await t.drain(); await t.sweeps(1); }
        counts.push((await t.runs()).length);
      };
      await timers();
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: "Is it done?" }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: t.owner,
        payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      await t.drain();
      // As after the first start, dispatch the deferred reminder before advancing the task timer.
      await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId });
      await t.drain();
      expect(REASONS(await t.runs()).slice(4)).toEqual(["issue_commented", "issue_status_changed"]);
      await timers();
    } });
    expect(REASONS(task.runs)).toEqual(["manual", "issue_status_changed", "issue_monitor_due", "issue_status_changed",
      "issue_commented", "issue_status_changed", "issue_monitor_due", "issue_status_changed"]);
    expect(counts).toEqual([4, 8]);
    expect(task.status).toBe("in_progress");
  }, 240_000);

  realProcessIt("a timer that the agent set with its own tool still starts it, once, after a person has chosen Plan mode", async () => {
    const task = await runTask({ title: "Think about April", workMode: "standard", toolTimer: true, report: DONE, then: async t => {
      await t.db.update(issues).set({ workMode: "planning" }).where(eq(issues.id, t.issueId));
      expect((await t.runs()).length, "it waits for its timer").toBe(1);
      await vi.waitFor(async () => { await t.heartbeat.tickIssueMonitors(); await t.drain(); expect((await t.runs()).length).toBeGreaterThan(1); }, { timeout: 60_000, interval: 500 });
      for (let look = 0; look < 3; look += 1) { await t.heartbeat.tickIssueMonitors(); await t.drain(); await t.sweeps(1); }
    } });
    expect(REASONS(task.runs)).toEqual(["manual", "issue_monitor_due", "issue_status_changed"]);
    expect(task.modes.slice(1), "both later turns are in Plan mode").toEqual(["plan", "plan"]);
    expect(task.status).toBe("in_progress");
  }, 240_000);

  realProcessIt("goes on by itself when the person switches the task out of Plan mode", async () => {
    const task = await runTask({ title: "Think about April", report: DONE, then: async t => {
      await t.sweeps(2);
      expect(await t.runs()).toHaveLength(2);
      await t.db.update(issues).set({ workMode: "standard" }).where(eq(issues.id, t.issueId));
      await t.sweeps(2);
    } });
    expect(task.modes).toEqual(["plan", "plan", "default"]);
    expect(task.status).toBe("done");
  }, 240_000);

  realProcessIt("opens the review of the plan that the agent saves in that second run", async () => {
    const task = await runTask({ title: "Think about April", savedInTurn: 2, report: DONE });
    expect(task.status).toBe("in_review");
    expect(task.ends).toEqual([SUCCEEDED, SUCCEEDED]);
    expect(task.plans).toEqual([{ body: PLAN }]);
    expect(task.cards).toEqual([REVIEW]);
  }, 120_000);

  realProcessIt("opens the review of a saved plan also when the agent ended without its report tool", async () => {
    const { status } = await planRun({ title: "Think about April", savedInTurn: 1, unreported: true, report: DONE });
    expect(status).toBe("in_review");
  }, 120_000);

  realProcessIt("logs only the kind of the error when the review of a saved plan could not be opened", async () => {
    const warned = vi.spyOn(logger, "warn");
    try {
      const task = await runTask({ title: "Think about April", savedInTurn: 1, unreported: true, cardRefused: "text of the refused row", report: DONE });
      expect(task.cards).toEqual([]);
      const lines = warned.mock.calls.filter(([, text]) => String(text).startsWith("Plan review card could not be opened at settle"));
      expect(lines.length).toBeGreaterThan(0);
      for (const [fields] of lines) {
        expect(fields).toEqual({ runId: expect.any(String), issueId: expect.any(String), errorClass: expect.any(String), errorCode: "P0001" });
      }
    } finally { warned.mockRestore(); }
  }, 120_000);

  for (const planChosenMeanwhile of [false, true]) {
    realProcessIt(`control: an ordinary run that is done closes its task${planChosenMeanwhile ? ", also when a person chose Plan while it worked" : ""}`, async () => {
      const task = await runTask({ title: "Think about April", workMode: "standard", planChosenMeanwhile, report: DONE });
      expect(task.status).toBe("done");
      expect(task.modes).toEqual(["default"]);
      expect(task.cards).toEqual([]);
      expect(task.turns).toHaveLength(1);
    }, 120_000);
  }

  realProcessIt("control: a run in Ask mode that is done is one turn", async () => {
    const task = await runTask({ title: "How would you begin?", workMode: "ask", report: DONE });
    expect(task.ends).toEqual([SUCCEEDED]);
    expect(task.turns).toHaveLength(1);
    expect([task.plans, task.cards]).toEqual([[], []]);
  }, 120_000);

  realProcessIt("control: stalled work outside Plan mode is still started again", async () => {
    const task = await runTask({ title: "Think about April", workMode: "standard", workLeft: true, report: DONE, then: t => t.sweeps(4) });
    expect(task.turns.length).toBeGreaterThan(2);
  }, 120_000);
});
