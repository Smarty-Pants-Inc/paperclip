import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentTaskSessions, agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments,
  issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "./heartbeat.js";
import { NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE } from "./native-runtime/predecessor-retirement.js";

// A person's comment on a blocked task moves it to todo, cancels the recovery action as stale, and wakes the assignee with
// issue_reopened_via_comment. The cancelled action still holds execution (its automatic replay stays blocked), so the
// wake is admitted as the person's explicit continuation of the stopped run. When that run failed before any provider
// turn (it could not retire the previous Runner), the task's saved session is untouched and the message must resume it,
// as the automatic Retry and the system continuations do. A run that did start a turn, or failed for another reason,
// still starts the message in a fresh session.
describe("a person's message after a controller-only failure keeps the task's session", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("person-message-keeps-session-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function seed(input: { errorCode: string; providerTurn: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sourceRunId = randomUUID();
    const commentId = randomUUID(), sessionId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Person message", defaultResponsibleUserId: "board",
      issuePrefix: `P${companyId.replaceAll("-", "")}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Native", role: "engineer", adapterType: "paperclip_runner",
      status: "idle", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    // The state the comment route leaves: the person's comment moved the task blocked -> todo.
    await db.insert(issues).values({ id: issueId, companyId, title: "Deploy", status: "todo", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      driverKind: "pi_rpc", nativeSessionId: sessionId, status: "failed", errorCode: input.errorCode, processPid: 999999999,
      contextSnapshot: { issueId }, finishedAt: new Date("2026-09-11T10:00:00Z") });
    await db.insert(nativeRunFinalizations).values({ runId: sourceRunId, companyId, issueId, phase: "terminal_failure", attempt: 3,
      failureDetail: { replacementDenied: "uncertain_control_plane_action" } });
    if (input.providerTurn) await db.insert(heartbeatRunEvents).values({ companyId, runId: sourceRunId, agentId, seq: 1,
      eventType: "turn.accepted", payload: { prpEvent: { turnId: "turn-1" } } });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId }, sessionDisplayId: sessionId, lastRunId: sourceRunId });
    // Cancelled by the route's source revalidation, still an effective no-replay hold.
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "uncertain_control_plane_action", fingerprint: sourceRunId, status: "cancelled", outcome: "cancelled",
      nextAction: "Automatic recovery stopped.", resolutionNote: "Recovery action became stale because the source issue was manually moved from blocked to todo.",
      evidence: { runId: sourceRunId, automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: "board",
      body: "Please go on.", createdAt: new Date("2026-09-11T11:00:00Z") });
    // Occupy the agent's only slot so admission never starts a provider.
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running" });
    return { companyId, agentId, issueId, sourceRunId, commentId, sessionId };
  }

  async function personMessageWake(f: Awaited<ReturnType<typeof seed>>) {
    const wake = await heartbeatService(db).wakeup(f.agentId, {
      source: "automation", triggerDetail: "system", reason: "issue_reopened_via_comment",
      requestedByActorType: "user", requestedByActorId: "board",
      payload: { issueId: f.issueId, commentId: f.commentId, reopenedFrom: "blocked", mutation: "comment" },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: f.commentId, wakeCommentId: f.commentId,
        source: "issue.comment.reopen", wakeReason: "issue_reopened_via_comment", reopenedFrom: "blocked" },
    });
    expect(wake).not.toBeNull();
    return wake!;
  }

  it("resumes the saved session when the stopped run failed on an unproven predecessor retirement before any provider turn", async () => {
    const f = await seed({ errorCode: NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, providerTurn: false });
    const wake = await personMessageWake(f);
    // The person's message is still the explicit continuation of the stopped run and carries the comment.
    expect(wake.contextSnapshot).toMatchObject({ previousRunId: f.sourceRunId,
      explicitUserContinuation: { previousRunId: f.sourceRunId, commentId: f.commentId } });
    expect(wake.contextSnapshot).not.toHaveProperty("forceFreshSession");
    expect(wake.sessionIdBefore).toBe(f.sessionId);
  }, 60_000);

  it("resumes the saved session after a controller lease was lost before any provider turn", async () => {
    const f = await seed({ errorCode: "controller_lease_lost", providerTurn: false });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).not.toHaveProperty("forceFreshSession");
    expect(wake.sessionIdBefore).toBe(f.sessionId);
  }, 60_000);

  it("starts fresh when the stopped run had started a provider turn", async () => {
    const f = await seed({ errorCode: NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, providerTurn: true });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).toMatchObject({ forceFreshSession: true, previousRunId: f.sourceRunId });
    expect(wake.sessionIdBefore).toBeNull();
  }, 60_000);

  it("starts fresh when the stopped run failed for a reason that is not a controller-only failure", async () => {
    const f = await seed({ errorCode: "native_provider_failed", providerTurn: false });
    const wake = await personMessageWake(f);
    expect(wake.contextSnapshot).toMatchObject({ forceFreshSession: true, previousRunId: f.sourceRunId });
    expect(wake.sessionIdBefore).toBeNull();
  }, 60_000);
});
