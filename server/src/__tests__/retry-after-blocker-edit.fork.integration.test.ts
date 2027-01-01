// test-budget:allow-standalone-db: real PostgreSQL behind the real task routes, the Retry's own admission and the recovery passes.
// Fork: a failed run left its task Blocked, and the hold notes which version of the status it has set. An edit of the blockers raises
// that version, and then a person's Retry was accepted and nothing ever started. The measure in every case is the same Retry on the same
// hold without the edit. The failed run and its hold are written into the database here; retry-after-refused-save.fork.integration.test.ts
// has a save that is really refused.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships, createDb, executionWorkspaces, heartbeatRuns, issueApprovals,
  issueRecoveryActions, issueRelations, issues, issueThreadInteractions, nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { FRESH_CONTINUATION_SCHEMA, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createSystemRecovery, failSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure } from "../services/system-recovery-state.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { recoverRetainedWorkspace } from "../services/workspace-recovery.js";

const support = await getEmbeddedPostgresTestSupport();
const FAILED = "native_continuation_requires_reconciliation", PERSON = "board-person";
type Receipts = "both receipts" | "the save's receipt" | "the failure's receipt";

(support.supported ? describe : describe.skip)("a person's Retry after an edit of the blockers", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("retry-after-blocker-edit-");
    db = createDb(temporary.connectionString, { maxConnections: 6 });
    await db.insert(authUsers).values({ id: PERSON, name: "Board person", email: `${PERSON}@example.test`, createdAt: new Date(), updatedAt: new Date() });
  }, 90_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A task that waits for one finished and one cancelled task, and that its failed run has set to Blocked. */
  async function held(receipts: Receipts = "both receipts") {
    const companyId = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), id = randomUUID();
    const doneId = randomUUID(), cancelledId = randomUUID(), openId = randomUUID(), elsewhere = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000), scope = { companyId, runId, issueId };
    await db.insert(companies).values({ id: companyId, name: "Blocked hold", issuePrefix: `BH${companyId.slice(0, 6)}`,
      defaultResponsibleUserId: PERSON, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON, status: "active", membershipRole: "owner" });
    // The other agent is the first one's manager. No other agent may edit a held task.
    await db.insert(agents).values([otherAgentId, agentId].map((agent, n) => ({ id: agent, companyId, name: `Worker ${n}`, role: "engineer", status: "idle",
      reportsTo: n ? otherAgentId : null,
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} })));
    await db.insert(issues).values([
      { id: issueId, companyId, title: "Held task", status: "blocked", assigneeAgentId: agentId, responsibleUserId: PERSON, statusVersion: 2, blockedTransitionAt: finishedAt },
      { id: doneId, companyId, title: "Finished prerequisite", status: "done" }, { id: cancelledId, companyId, title: "Cancelled prerequisite", status: "cancelled" },
      { id: openId, companyId, title: "Open prerequisite", status: "in_progress" }, { id: elsewhere, companyId, title: "Other work", status: "in_progress" },
    ]);
    await db.insert(issueRelations).values([doneId, cancelledId].map(blocker => ({ companyId, issueId: blocker, relatedIssueId: issueId, type: "blocks" as const })));
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "failed",
      errorCode: FAILED, error: FAILED, createdAt: new Date(finishedAt.getTime() - 60_000), startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt,
      nativePhase: "terminal_failure", contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
    await db.insert(nativeRunFinalizations).values({ ...scope, phase: "terminal_failure", recoveryState: "blocked", failureCode: FAILED });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active", ownerType: "board",
      returnOwnerAgentId: agentId, cause: FAILED, fingerprint: `native-continuation:${runId}`, nextAction: "Retry, or your next message, tries the save once more.",
      createdAt: finishedAt, evidence: { runId, originalFailureCode: FAILED,
        ...(receipts === "the failure's receipt" ? {} : { workspaceFinalizationBlock: { schema: "paperclip.native-workspace-finalization-block.v1", ...scope, agentId,
          resultId: id, resultSha256: id, contractId: id, contractSha256: id, identityContextId: null, responsibleUserId: PERSON, statusVersion: 2, priorDecisionId: null } }),
        ...(receipts === "the save's receipt" ? {} : { nativeFailureBlock: { runId, statusVersion: 2 } }) } });
    // Each agent's only slot is taken, so a start stays in the queue. The agents edit the task from these runs.
    const working = await db.insert(heartbeatRuns).values([agentId, otherAgentId].map(agent => ({ companyId, agentId: agent, issueId: elsewhere, status: "running",
      responsibleUserId: PERSON, contextSnapshot: { issueId: elsewhere } }))).returning();
    const as = (actor: Record<string, unknown>) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = actor as never; next(); });
      app.use("/api", issueRoutes(db, {} as never));
      app.use(errorHandler);
      const send = async (method: "patch" | "post", path: string, body: object) => {
        const answer = await request(app)[method](`/api/issues/${path}`).send(body);
        expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300);
        return answer.body;
      };
      return { edit: (body: object, issue = issueId) => send("patch", issue, body), say: (body: string) => send("post", `${issueId}/comments`, { body }),
        retry: () => send("post", `${issueId}/retry`, { observedRunId: runId, idempotencyKey: randomUUID() }) };
    };
    const agent = (n: number) => as({ type: "agent", agentId: working[n]!.agentId, companyId, runId: working[n]!.id, source: "agent_jwt", onBehalfOfUserId: PERSON,
      onBehalfOfMemberships: [{ companyId, status: "active", membershipRole: "owner" }] });
    return { companyId, agentId, otherAgentId, issueId, runId, doneId, cancelledId, openId, ownAgent: agent(0), otherAgent: agent(1),
      person: as({ type: "board", userId: PERSON, companyIds: [companyId], isInstanceAdmin: true, source: "local_implicit" }) };
  }
  type Held = Awaited<ReturnType<typeof held>>;

  /** The server's own passes, now and at each hourly check that they plan. */
  async function passes(f: Held, hours = 2) {
    for (let hour = 0; hour <= hours; hour++) {
      resetBacklogContinuationPacingForTests(db);
      await settleUnrecoverableExecutions(db, new Date(Date.now() + hour * 61 * 60_000));
      await heartbeatService(db).resumeExecutionWaitComments({ companyId: f.companyId });
    }
  }
  /** What a person sees of it: where the task stands, its starts and what became of the request. */
  async function outcome(f: Held) {
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const starts = await db.select().from(heartbeatRuns).where(and(ne(heartbeatRuns.id, f.runId),
      sql`(${heartbeatRuns.issueId} = ${f.issueId} or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId})`));
    const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId), eq(issueRecoveryActions.cause, FAILED)));
    const requests = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.requestedByActorId, PERSON),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`, inArray(agentWakeupRequests.reason, ["task_retry", "issue_commented"])));
    return { status: task!.status, assignee: task!.assigneeAgentId === f.agentId, starts: starts.map(run => run.status), hold: hold!.outcome,
      goesOn: (hold!.evidence.freshContinuation as { delivery?: string } | undefined)?.delivery, requests: requests.map(wake => wake.status).sort() };
  }
  const GOES_ON = { status: "todo", assignee: true, starts: ["queued"], hold: "restored", goesOn: "saved_input" };
  const STAYS = { status: "blocked", starts: [], goesOn: undefined };

  /** The same Retry on the same hold, without any edit. */
  async function withoutEdit(ask: (f: Held) => Promise<unknown>, receipts?: Receipts, before?: (f: Held) => Promise<unknown>) {
    const f = await held(receipts);
    // Nothing is left of the cancelled task, so only the edit is missing.
    await db.delete(issueRelations).where(and(eq(issueRelations.relatedIssueId, f.issueId), eq(issueRelations.issueId, f.cancelledId)));
    await before?.(f);
    await ask(f);
    await passes(f);
    return outcome(f);
  }
  /** The edit before this took the last unfinished task off the list, and that asks for a start. It comes behind the route's answer, and the hold refuses it. */
  const editHeard = (f: Held) => expect.poll(async () => (await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.companyId, f.companyId))).map(wake => wake.status)).toEqual(["skipped"]);
  const retry = (f: Held) => f.person.retry(), edit = (f: Held) => f.person.edit({ blockedByIssueIds: [f.doneId] });
  const hour = (f: Held) => passes(f, 0);
  /** A Retry that the server saves by itself for that person, as after a restart. It waits like one that the person asked for. */
  const serverAsks = (f: Held) => requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: PERSON, actorSource: "local_implicit",
    idempotencyKey: randomUUID(), observedRunId: f.runId, initiatedBy: "restart_recovery" });
  /** A Retry whose start is in the queue already. */
  const started = async (f: Held) => {
    await f.person.retry();
    await passes(f);
    expect((await outcome(f)).starts).toEqual(["queued"]);
  };

  it.each(["both receipts", "the save's receipt", "the failure's receipt"] as const)("goes on as without the edit, by %s", async receipts => {
    const f = await held(receipts);
    expect(await f.person.edit({ blockedByIssueIds: [f.doneId] })).toMatchObject({ status: "blocked", statusVersion: 3 });
    expect(await f.person.retry()).toMatchObject({ accepted: true });
    await passes(f);
    const seen = await outcome(f);
    expect(seen).toMatchObject(GOES_ON);
    expect(seen).toEqual(await withoutEdit(retry, receipts));
  }, 90_000);

  it.each([
    ["the task's own agent", async f => { await f.ownAgent.edit({ blockedByIssueIds: [f.doneId] }); }],
    ["its manager", async f => { await f.otherAgent.edit({ blockedByIssueIds: [f.doneId] }); }],
    ["two edits in a row by different hands", async f => { await f.person.edit({ blockedByIssueIds: [] }); await f.otherAgent.edit({ blockedByIssueIds: [f.doneId] }); }],
    ["one task in place of another", async f => {
      const [next] = await db.insert(issues).values({ companyId: f.companyId, title: "Another finished prerequisite", status: "done" }).returning();
      await f.person.edit({ blockedByIssueIds: [next!.id] });
    }],
    ["an emptied list", async f => { await f.person.edit({ blockedByIssueIds: [] }); }],
    ["an edit that also renames the task", async f => { await f.person.edit({ blockedByIssueIds: [f.doneId], title: "Held task, renamed" }); }],
  ] satisfies [string, (f: Held) => Promise<void>][])("goes on after %s", async (_who, edit) => {
    const f = await held();
    await edit(f);
    await f.person.retry();
    await passes(f);
    expect(await outcome(f)).toMatchObject(GOES_ON);
  }, 90_000);

  it.each([["one task", (f: Held) => [f.doneId]], ["no task", () => []]])("goes on when the blockers are edited to %s after the Retry", async (_to, list) => {
    const f = await held();
    await f.person.retry();
    await f.person.edit({ blockedByIssueIds: list(f) });
    await passes(f);
    expect(await outcome(f)).toMatchObject(GOES_ON);
  }, 90_000);

  it("goes on with the person's next message too", async () => {
    const say = (f: Held) => f.person.say("Go on, please."), f = await held();
    await f.person.edit({ blockedByIssueIds: [f.doneId] });
    await say(f);
    await passes(f);
    const seen = await outcome(f);
    expect(seen.starts).toHaveLength(1);
    expect(seen).toEqual(await withoutEdit(say));
  }, 90_000);

  it.each([["before", true], ["after", false]])("waits for an open task that was added %s the Retry, and starts once when it is done", async (_when, first) => {
    const f = await held(), add = () => f.person.edit({ blockedByIssueIds: [f.doneId, f.openId] });
    if (first) await add();
    await f.person.retry();
    if (!first) await add();
    await passes(f);
    expect(await outcome(f)).toMatchObject(STAYS);
    await f.person.edit({ status: "done" }, f.openId);
    // The end of the open task is delivered behind the route's answer.
    await expect.poll(async () => { await passes(f, 0); return (await outcome(f)).starts; }, { timeout: 30_000 }).toEqual(["queued"]);
    await passes(f);
    expect((await outcome(f)).starts).toEqual(["queued"]);
  }, 90_000);

  it.each([
    ["Blocked is set on purpose", async f => { await f.person.edit({ status: "blocked" }); }],
    ["Blocked is set on purpose together with the blockers", async f => { await f.person.edit({ status: "blocked", blockedByIssueIds: [f.doneId] }); }],
    ["somebody says who unblocks it", async f => { await f.person.edit({ unblockDescriptor: { owner: "board", action: "Sign the made-up form" } }); }],
    ["it goes to the backlog and back", async f => { await editHeard(f); await f.person.edit({ status: "backlog" }); await f.person.edit({ status: "blocked", unblockDescriptor: { owner: "board", action: "Sign the made-up form" } }); }],
    ["a step is missing from the log", async f => {
      await f.person.edit({ blockedByIssueIds: [] });
      await db.delete(activityLog).where(and(eq(activityLog.entityId, f.issueId), eq(activityLog.action, "issue.updated"),
        sql`${activityLog.details}#>>'{changes,statusVersion,to}' = '4'`));
    }],
  ] satisfies [string, (f: Held) => Promise<void>][])("a real decision still ends it: %s", async (_what, decide) => {
    const f = await held();
    await f.person.edit({ blockedByIssueIds: [f.doneId] });
    await decide(f);
    await f.person.edit({ blockedByIssueIds: [f.doneId] });
    await f.person.retry();
    await passes(f);
    expect(await outcome(f)).toMatchObject(STAYS);
  }, 90_000);

  it("goes on when the recovery of the files comes before the Retry's own start", async () => {
    /** An earlier start left that folder behind. Only the hold of its files is still open, and no save can end it any more. */
    const givenUp = async (f: Held) => {
      const leaseId = randomUUID(), workspaceId = randomUUID(), remoteCwd = `/box/${workspaceId}`;
      const location = { environmentId: randomUUID(), leaseId, providerLeaseId: `box-${leaseId}`, remoteCwd };
      await db.insert(executionWorkspaces).values({ id: workspaceId, companyId: f.companyId, sourceIssueId: f.issueId, mode: "isolated_workspace", strategyType: "project_primary",
        name: "Task folder", status: "active", providerType: "cloud_sandbox", metadata: {
          remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 2, snapshotId: null, source: { kind: "empty" }, location: null, writerRunId: null, dirty: false },
          remoteWorkspaceAbandonedEpochs: [{ schema: "paperclip.remote-workspace-abandoned-epoch.v1", epoch: 1, runId: f.runId, snapshotId: null, location,
            providerRef: remoteCwd, abandonedAt: new Date().toISOString() }] } });
      await db.update(heartbeatRuns).set({ runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" }, remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1",
        workspaceId, leaseId, providerLeaseId: location.providerLeaseId, remoteCwd, epoch: 1, state: "prepared", snapshotId: null } } }).where(eq(heartbeatRuns.id, f.runId));
      const spent = failSystemRecovery(reserveSystemRecoveryAttempt(createSystemRecovery(f.runId))!, new SystemRecoveryFailure("source_binding_invalid", "service_required"));
      await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({ systemRecovery: spent })}::jsonb` })
        .where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
      await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog", status: "resolved", outcome: "restored",
        ownerType: "system", returnOwnerAgentId: f.agentId, cause: "fresh_continuation", fingerprint: `fresh-continuation:${f.runId}`, nextAction: "Continued.", resolvedAt: new Date(),
        evidence: { runId: f.runId, continuationDelivery: "delivered", freshContinuation: { schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: f.runId, isolation: "remote_epoch",
          recordedAt: new Date().toISOString() } } });
    };
    const seen = [];
    for (const edited of [true, false]) {
      const f = await held();
      await givenUp(f);
      if (edited) await f.person.edit({ blockedByIssueIds: [] });
      else await db.delete(issueRelations).where(eq(issueRelations.relatedIssueId, f.issueId));
      // The Retry is saved, and its server is gone before it can start it. The next one's recovery looks at the hold first.
      await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: PERSON, actorSource: "local_implicit", idempotencyKey: randomUUID(), observedRunId: f.runId });
      const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId), eq(issueRecoveryActions.cause, FAILED)));
      await recoverRetainedWorkspace({ db, companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: hold!.id, environmentRuntime: environmentRuntimeService(db) });
      expect(await outcome(f)).toMatchObject({ hold: "restored", starts: [] });
      await passes(f);
      seen.push(await outcome(f));
    }
    expect(seen[0]).toMatchObject({ status: "todo", starts: ["queued"], hold: "restored" });
    expect(seen[0]).toEqual(seen[1]);
  }, 90_000);

  it("another assignee still ends it", async () => {
    const f = await held();
    await f.person.edit({ blockedByIssueIds: [f.doneId] });
    await f.person.edit({ assigneeAgentId: f.otherAgentId });
    expect(await f.person.retry()).toMatchObject({ accepted: false, stale: true });
    await passes(f);
    expect(await outcome(f)).toMatchObject({ assignee: false, goesOn: undefined, requests: [] });
  }, 90_000);

  /** The Retry that each click of the person has joined. */
  const joined = async (f: Held) => (await db.select({ to: sql`${agentWakeupRequests.payload}#>>'{taskRetry,canonicalIntentId}'` }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.reason, "task_retry"), sql`${agentWakeupRequests.payload}#>'{taskRetry,initiatedBy}' is null`,
    sql`${agentWakeupRequests.payload} ? 'taskRetry'`))).map(click => click.to);

  it.each([
    ["the edit, the server's Retry, the click", [edit, serverAsks, retry]],
    ["the server's Retry, the edit, the click", [serverAsks, edit, retry]],
    ["the server's Retry, the click, the edit", [serverAsks, retry, edit]],
    ["the edit, the server's Retry, two clicks", [edit, serverAsks, retry, retry]],
    ["the edit, the server's Retry, its hourly check, the click", [edit, serverAsks, hour, retry]],
  ] satisfies [string, ((f: Held) => Promise<unknown>)[]][])("goes on once when the person joins a Retry of the server that still waits: %s", async (_order, steps) => {
    const f = await held();
    let waiting: unknown;
    for (const step of steps) { const answer = await step(f); if (step === serverAsks) waiting = (answer as { requestId: string }).requestId; }
    expect(await joined(f)).toEqual(steps.filter(step => step === retry).map(() => waiting));
    await passes(f);
    const seen = await outcome(f);
    expect(seen).toMatchObject(GOES_ON);
    expect(seen).toEqual(await withoutEdit(async g => { for (const step of steps) if (step === serverAsks || step === retry) await step(g); }));
  }, 90_000);

  it("waits for an open task also when the person joins a Retry of the server, and starts once when it is done", async () => {
    const f = await held();
    await f.person.edit({ blockedByIssueIds: [f.doneId, f.openId] });
    await serverAsks(f);
    await f.person.retry();
    await passes(f);
    expect(await outcome(f)).toMatchObject(STAYS);
    await f.person.edit({ status: "done" }, f.openId);
    await expect.poll(async () => { await passes(f, 0); return (await outcome(f)).starts; }, { timeout: 30_000 }).toEqual(["queued"]);
    await passes(f);
    expect((await outcome(f)).starts).toEqual(["queued"]);
  }, 90_000);

  it.each([
    ["nobody asks", async () => undefined],
    ["only the server asks", serverAsks],
    ["the Retry that the person joined has ended, and only the server asks again", async f => {
      await serverAsks(f);
      await f.person.retry();
      await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await serverAsks(f);
    }],
    ["the person's click is older than this failure", async f => {
      await serverAsks(f);
      await f.person.retry();
      await db.update(agentWakeupRequests).set({ requestedAt: new Date(Date.now() - 3_600_000),
        payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{taskRetry,sourceRunId}', ${JSON.stringify(randomUUID())}::jsonb)` })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "coalesced")));
    }],
  ] satisfies [string, (f: Held) => Promise<unknown>][])("nothing goes on when %s", async (_who, ask) => {
    const f = await held();
    await edit(f);
    await ask(f);
    await passes(f);
    expect(await outcome(f)).toMatchObject(STAYS);
  }, 90_000);

  it.each([
    ["a question", async f => { await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId, kind: "ask_user_questions", status: "pending",
      payload: { version: 1, questions: [{ id: "q", prompt: "Which month?", selectionMode: "single", options: [{ id: "a", label: "May" }] }] }, createdByAgentId: f.agentId }); }],
    ["an approval", async f => {
      const [approval] = await db.insert(approvals).values({ companyId: f.companyId, type: "request_board_approval", status: "pending", payload: { title: "Made-up approval" } }).returning();
      await db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.issueId, approvalId: approval!.id });
    }],
  ] satisfies [string, (f: Held) => Promise<void>][])("%s that is open, or comes behind the start, counts as without the edit", async (_what, open) => {
    for (const order of [[open, retry], [started, open]]) {
      const f = await held();
      await f.person.edit({ blockedByIssueIds: [f.doneId] });
      for (const step of order) await step(f);
      await passes(f);
      expect(await outcome(f)).toEqual(await withoutEdit(order[1]!, undefined, order[0]));
    }
  }, 90_000);
});
