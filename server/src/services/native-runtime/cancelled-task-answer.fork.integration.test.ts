import { randomUUID } from "node:crypto";
import { asc, eq } from "drizzle-orm";
import { agents, authUsers, companyMemberships, createDb, heartbeatRuns, issueComments, issueThreadInteractions, issues } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, PrpEvent } from "@paperclipai/paperclip-runner";
import { afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { getRecoveryPostgresSupport } from "../../__tests__/helpers/recovery-postgres-fixture.js";
import { nativeRestartFixture, waitForCondition } from "../../__tests__/helpers/native-restart-fixture.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../heartbeat.js";
import { instanceSettingsService } from "../instance-settings.js";
import { closeIdleWarmNativeSessionsForRestart } from "./native-session-executor.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

/**
 * A task is cancelled while its agent is at work, and the turn ends with "yielded". Nothing waits on that task any more, so the answer
 * is saved as a comment; the task stays cancelled and no second run starts. Everything here is the server's own path: the wake, the run,
 * its completion and the database. Only the model is scripted, through the session it would speak in.
 */
const ANSWER = "**Yes to your order for January 13.** All the work goes on the first card, the bug list on the second.";
const SUMMARY = "The order for January 13 is agreed.", NOTE = "I've started on this.";
const deferred = () => { let resolve!: (value: string) => void; const promise = new Promise<string>(done => { resolve = done; }); return { promise, resolve }; };

type Turn = {
  by?: "a person";
  card?: "earlier" | "own";
  posted?: string;
  /** The closing message, or null for a turn whose answer stands only in its summary. */
  closing?: null;
  /** The control: the task goes on. */
  live?: boolean;
};
type Left = { onTask: string[]; comment: string };
const cases: Array<[string, Turn, Left]> = [
  ["the closing message", {}, { onTask: [ANSWER], comment: "satisfied" }],
  ["the closing message, after a person's message", { by: "a person" }, { onTask: [ANSWER], comment: "satisfied" }],
  ["the closing message, beside a card from before", { card: "earlier" }, { onTask: [ANSWER], comment: "satisfied" }],
  ["the closing message, after a short note", { posted: NOTE }, { onTask: [NOTE, ANSWER], comment: "satisfied" }],
  ["an answer that stands only in the summary", { closing: null }, { onTask: [SUMMARY], comment: "satisfied" }],
  ["an answer that stands only in the summary, after a short note", { closing: null, posted: NOTE }, { onTask: [NOTE, SUMMARY], comment: "satisfied" }],
  // A progress report doesn't count as the run's comment, but the agent isn't started again to write one.
  ["an answer that was already posted", { posted: ANSWER }, { onTask: [ANSWER], comment: "not_applicable" }],
  // The card that the turn put up itself is its answer, on a cancelled task and on a live one.
  ["nothing beside the turn's own card", { card: "own" }, { onTask: [], comment: "not_applicable" }],
  ["nothing beside the turn's own card, live task", { card: "own", live: true }, { onTask: [], comment: "not_applicable" }],
];

const support = await getRecoveryPostgresSupport({});
describe.skipIf(!support.supported)("a waiting answer on a cancelled task", () => {
  const fixture = nativeRestartFixture({});
  const userId = randomUUID(), peerId = randomUUID();
  let number = 9000;
  let db: ReturnType<typeof createDb>, heartbeat: ReturnType<typeof heartbeatService>;
  let turn: Turn, during: (identity: NativeRunIdentity) => Promise<void>;

  /** The model's side of one turn: it works (`during`), writes its closing message and says how it ended. */
  const model: NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> = execution => {
    const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
    const contract = execution.completionContract.contract;
    let identity: NativeRunIdentity, endedTurnId = "", source = "", turnId: string | null = null, started = deferred();
    const result = { ...CONTROL_PLANE_CONFORMANCE_RESULT, summary: SUMMARY, reportedWorkDisposition: "yielded" as const,
      completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: contract.revision, objectiveSatisfied: false,
        criteria: contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "not_satisfied" as const, evidenceRefs: ["event:2"] })) },
      continuation: { kind: "response_wake" as const, idempotencyKey: randomUUID(), summary: "Goes on later." } };
    const session = {
      identity: () => identity, capabilities: async () => capabilities, attachRun: async (input: { identity: NativeRunIdentity }) => { identity = input.identity; },
      startTurn: async () => { const id = randomUUID(); turnId = endedTurnId = id; started.resolve(id); return { turnId: id }; },
      async *events() {
        const id = await started.promise;
        const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({ schema: "paperclip.prp.event.v1", sourceKind: "runner",
          sourceInstanceId: source, sourceEventId: `${source}:${identity.runId}:${sourceSeq}`, sourceSeq, runId: identity.runId, normalizedSessionId: identity.sessionId,
          turnId: id, schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), eventType, payload });
        yield event(1, "turn.started", {});
        await during(identity);
        const closing = turn.closing === undefined ? ANSWER : turn.closing;
        if (closing) yield event(2, "item.completed", { kind: "agentMessage", channel: "final", text: closing });
        started = deferred();
        turnId = null;
        yield event(closing ? 3 : 2, "turn.completed", { status: "completed" });
      },
      cancel: () => ({ cleanup: Promise.resolve() }), interrupt: async () => {}, revokeTurnPublication: () => {},
      result: async () => ({ result, terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "yielded" }, turnId: endedTurnId }),
      snapshot: async () => ({ backendKind: "mock", sessionId: "s", identity, providerSessionId: "p", cursor: null, activeTurnId: turnId, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => {},
    } as unknown as NativeSession;
    return {
      descriptor: async () => {
        source = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, execution.binding.runId)))[0]!.runnerInstanceId!;
        return { kind: "mock", name: "cancelled-task", version: "1", capabilities, runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
      },
      openSession: async input => { identity = input.identity; return session; },
      recoverSession: async snapshot => { identity = snapshot.identity; return { recovered: true, session }; },
    };
  };

  beforeAll(async () => {
    const { companyId, agentId, temporary } = fixture.current, seed = createDb(temporary.connectionString, { maxConnections: 1 });
    await seed.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await seed.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    const [agent] = await seed.update(agents).set({ status: "idle", adapterConfig: { provider: "pi_rpc", model: "openai/gpt-6.3-astra", lifecycleMode: "warm", idleTimeoutMs: 60_000 } })
      .where(eq(agents.id, agentId)).returning();
    await seed.insert(agents).values({ ...agent!, id: peerId, name: "Another agent" });
    await instanceSettingsService(seed).updateExperimental({ enableNativeRunner: true });
    await seed.$client.end();
  });
  // The fixture closes every client after each case.
  beforeEach(() => {
    db = createDb(fixture.current.temporary.connectionString, { maxConnections: 4 });
    heartbeat = heartbeatService(db, { nativeSessionBackendFactory: model });
  });
  afterEach(async () => {
    await heartbeat.drainActiveRunExecutions();
    await closeIdleWarmNativeSessionsForRestart();
  });

  it.each(cases)("%s", async (name, given, left) => {
    turn = given;
    const { companyId, agentId } = fixture.current;
    const [issue] = await db.insert(issues).values({ companyId, title: name, identifier: `NRR-${++number}`, status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId }).returning();
    const issueId = issue!.id;
    const card = (sourceRunId: string | null) => db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId, createdByAgentId: agentId, addresseeUserId: userId,
      kind: "request_confirmation", status: "pending", effectiveResolverPolicy: "human_only", continuationPolicy: "wake_assignee", title: "Shall it go in?",
      payload: { version: 1, prompt: "Shall it go in?", supersedeOnUserComment: true } });
    if (given.card === "earlier") await card(null);
    during = async ({ runId }) => {
      const tools = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
      try {
        if (given.posted) expect(await tools.execute({ tool: "report_progress", callId: randomUUID(), arguments: { body: given.posted, idempotencyKey: randomUUID() } }))
          .toMatchObject({ commentId: expect.any(String) });
      } finally { tools.close(); }
      if (given.card === "own") await card(runId);
      if (!given.live) await db.update(issues).set({ status: "cancelled", cancelledAt: new Date() }).where(eq(issues.id, issueId));
    };
    const person = given.by === "a person";
    const [message] = !person ? [] : await db.insert(issueComments).values({ companyId, issueId, body: "Is the order right?",
      authorType: "user", authorUserId: userId }).returning();
    const run = await heartbeat.wakeup(agentId, { source: person ? "automation" : "assignment", triggerDetail: "system", reason: person ? "issue_commented" : "issue_assigned",
      requestedByActorType: person ? "user" : "agent", requestedByActorId: person ? userId : peerId, payload: { issueId, ...(message ? { commentId: message.id } : { mutation: "create" }) },
      contextSnapshot: { issueId, taskKey: issueId, wakeReason: person ? "issue_commented" : "issue_assigned", ...(message ? { wakeCommentId: message.id } : {}) } });
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)).orderBy(asc(heartbeatRuns.createdAt));
    await waitForCondition(`the run of "${name}" to be settled`, async () => (await runs()).some(row => row.id === run?.id && row.finishedAt && row.issueCommentStatus)
      && (await heartbeat.getTaskDrainStatus()).quiescent, 60_000);

    const texts = (await db.select().from(issueComments).where(eq(issueComments.issueId, issueId)).orderBy(asc(issueComments.createdAt))).filter(row => row.id !== message?.id).map(row => row.body);
    expect({ texts, runs: (await runs()).map(row => [row.status, row.issueCommentStatus]) }).toEqual({ texts: left.onTask, runs: [["succeeded", left.comment]] });
    if (!given.live) expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.status).toBe("cancelled");
    if (given.card) {
      expect((await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId))).map(row => row.status)).toEqual(["pending"]);
    }
  }, 90_000);
});
