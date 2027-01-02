import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, createDb, type Db, heartbeatRuns, issueComments, issueRelations, issueThreadInteractions, issues } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, PrpEvent } from "@paperclipai/paperclip-runner";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getRecoveryPostgresSupport } from "../../__tests__/helpers/recovery-postgres-fixture.js";
import { nativeRestartFixture, waitForCondition } from "../../__tests__/helpers/native-restart-fixture.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { createAgentLifecycle } from "../agent-lifecycle.js";
import { attentionService } from "../attention.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../heartbeat.js";
import { instanceSettingsService } from "../instance-settings.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { issueService } from "../issues.js";
import { closeIdleWarmNativeSessionsForRestart } from "./native-session-executor.js";
import { nativeCompletionFeedback } from "./native-completion-feedback.js";
import { recoverCommittedNativeChatResponse } from "./native-run-finalizer.js";
import { readCurrentWakeComments, resolveCurrentWakeCommentsBinding } from "./current-wake-comments.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

// The routes start runs with a service of their own. It speaks to the same scripted model.
const stand = vi.hoisted(() => ({ model: null as unknown }));
vi.mock("../heartbeat.js", async load => {
  const real = await load<typeof import("../heartbeat.js")>();
  return { ...real, heartbeatService: (db: Db, options: HeartbeatServiceOptions = {}) => real.heartbeatService(db, { ...options,
    nativeSessionBackendFactory: (...input) => (stand.model as NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]>)(...input) }) };
});

/**
 * A task's turn that ends waiting (for a card, a message or another task) leaves its agent's closing message on the task: once, whole,
 * and without a second run. Everything here is the server's own path: the wake, the run, its completion, the database and the Inbox
 * query. Only the model is scripted, through the session it would speak in.
 */
const ANSWER = "**Yes to your order for January 13.** All the work goes on the first card, the bug list on the second.";
const SUMMARY = "The order for January 13 is agreed.", NOTE = "I've started on this.";
const around = (text: string) => `For the lead:\n\n${text}\n\nMore on the page.`;
const link = (host: string) => `**The order is agreed.** The page is ${host}/NRR/issues/NRR-1 and the list comes next.`;
const deferred = () => { let resolve!: (value: string) => void; const promise = new Promise<string>(done => { resolve = done; }); return { promise, resolve }; };
const saved = "**The order is agreed.** The page is [/NRR/issues/NRR-1](/NRR/issues/NRR-1) and the list comes next.";

type Turn = {
  by?: "a person" | "an assignment" | "a yes to a card" | "an answer to a question";
  /** Another turn of the task was at work when the person wrote or answered, so this one had to wait for it. */
  behind?: boolean;
  /** What the turn says it waits for. It has ended for good without it. */
  waits?: "a message" | "a check" | "a task";
  /** "answered": its own card, and the person said yes while the turn was still ending. The answer then starts a second turn. */
  card?: "earlier" | "own" | "answered";
  /** With a card of its own that is still open the server writes the turn's report itself: "Waiting for ...". The person answers once that
   * report is saved: before the task's state is saved, or after it and before anything is posted. The answer then starts a second turn. */
  serverWaits?: "answered before the state" | "answered after the state";
  question?: boolean;
  posted?: string;
  /** A comment the agent wrote by itself: no progress note. */
  wrote?: string;
  /** The closing message, or null for a turn without one. */
  closing?: string | null;
  summary?: string;
  /** How often the database refuses the closing message. */
  refused?: number;
  review?: boolean;
  another?: string;
  extraEvents?: boolean;
  channel?: "unknown";
  pausedBeforeItEnds?: boolean;
};
/** What stands on the task, in order. `afterRestart`: the same, if the server stops before it posts and then takes the posting up again. */
type Left = { onTask: string[]; comment: string; afterRestart?: string[]; restartAfterDays?: number };
let cardId: string;
const cases: Array<[string, Turn, Left]> = [
  // A direct user comment still started the turn if its response_wake also requests review.
  // The card can predate that comment, still be open, or have been answered before the result commits.
  ["a person's comment, earlier card, asks for review as well", { waits: "a message", card: "earlier", by: "a person", review: true }, { onTask: [], comment: "not_applicable" }],
  ["a person's comment, no card, asks for review as well", { waits: "a message", by: "a person", review: true }, { onTask: [], comment: "not_applicable" }],
  ["a person's comment, own card, asks for review as well", { waits: "a message", card: "own", by: "a person", review: true }, { onTask: [], comment: "not_applicable" }],
  ["a person's comment, own card answered early, asks for review as well", { waits: "a message", card: "answered", by: "a person", review: true }, { onTask: [SUMMARY], comment: "not_applicable" }],
  ["same shorter link in a longer report with a later note after it", { waits: "a message", by: "an assignment", closing: link("http://localhost:3100"), posted: around(link("http://localhost:3100")), another: NOTE }, { onTask: [around(saved), NOTE], comment: "not_applicable" }],
  ["only the last final stands, not progress, unknown or summary", { waits: "a message", by: "an assignment", extraEvents: true }, { onTask: [ANSWER], comment: "satisfied" }],
  ["unknown channel alone does not count", { waits: "a message", by: "an assignment", channel: "unknown" }, { onTask: [], comment: "not_applicable" }],
  ["server result JSON on final does not count", { waits: "a message", by: "an assignment", closing: '{"schema":"paperclip.run_result.v1","summary":"Try again"}' }, { onTask: [], comment: "not_applicable" }],
  ["response before the end, refused comment must not start a third run", { waits: "a message", by: "an assignment", card: "answered", refused: 1 }, { onTask: [SUMMARY], comment: "not_applicable", afterRestart: [SUMMARY, ANSWER] }],
  // The closing message was lost in each of these.
  ["waits for a message, beside a card from before", { waits: "a message", card: "earlier" }, { onTask: [ANSWER], comment: "satisfied" }],
  ["waits for a message, no card", { waits: "a message", by: "an assignment" }, { onTask: [ANSWER], comment: "satisfied" }],
  ["waits for a message, no card, and the server comes back after two days", { waits: "a message", by: "an assignment" },
    { onTask: [ANSWER], comment: "satisfied", afterRestart: [], restartAfterDays: 2 }],
  ["waits for another task, after a short note", { waits: "a task", by: "an assignment", posted: NOTE }, { onTask: [NOTE, ANSWER], comment: "satisfied" }],
  ["waits for another task, a person's message started it", { waits: "a task", by: "a person" }, { onTask: [ANSWER], comment: "satisfied" }],
  ["has booked a check, beside a card from before", { waits: "a check", card: "earlier", by: "an assignment" }, { onTask: [ANSWER], comment: "satisfied" }],
  ["puts up a card of its own", { waits: "a message", card: "own" }, { onTask: [ANSWER], comment: "satisfied" }],
  ["puts up a card of its own, and the yes comes before the turn has ended", { waits: "a message", card: "answered" }, { onTask: [ANSWER, SUMMARY], comment: "satisfied" }],
  // The message already stands on the task: it isn't posted twice, and the agent isn't started again to write one.
  ["had posted it inside a longer note", { waits: "a task", by: "an assignment", posted: around(ANSWER) }, { onTask: [around(ANSWER)], comment: "not_applicable" }],
  ["had posted exactly it, with a link that saving shortens", { waits: "a message", by: "an assignment", closing: link("https://paperclip.local"),
    posted: link("https://paperclip.local") }, { onTask: [saved], comment: "not_applicable" }],
  ["had posted it inside a longer note, with a link to localhost", { waits: "a message", by: "an assignment", closing: link("http://localhost:3100"),
    posted: around(link("http://localhost:3100")) }, { onTask: [around(saved)], comment: "not_applicable" }],
  // It can't be saved: the agent isn't started again either.
  ["the database refuses it once, no card", { waits: "a message", by: "an assignment", refused: 1 }, { onTask: [], comment: "not_applicable", afterRestart: [ANSWER] }],
  ["the database refuses it once, beside a card", { waits: "a check", card: "earlier", by: "an assignment", refused: 1 }, { onTask: [], comment: "not_applicable", afterRestart: [ANSWER] }],
  // As before.
  ["a card of its own answers a person's message", { waits: "a message", card: "own", by: "a person" }, { onTask: [], comment: "not_applicable" }],
  ["a card of its own answers a person's message, and the yes comes before the turn has ended", { waits: "a message", card: "answered", by: "a person" },
    { onTask: [ANSWER, SUMMARY], comment: "satisfied" }],
  // A person asked, and the card of the turn is answered by the time anything is posted. What the agent wrote to the person stands on the
  // task once. A word about waiting doesn't any more: nobody has to answer.
  ["a person asked, the yes comes early, the answer stands in a longer note", { waits: "a message", card: "answered", by: "a person", posted: around(ANSWER) },
    { onTask: [around(ANSWER), SUMMARY], comment: "not_applicable" }],
  ["a person asked, the yes comes early, the answer stands in a longer note with a later note after it", { waits: "a message", card: "answered", by: "a person",
    posted: around(link("http://localhost:3100")), closing: link("http://localhost:3100"), another: NOTE }, { onTask: [around(saved), NOTE, SUMMARY], comment: "not_applicable" }],
  ["a person asked, the yes comes early, the answer stands there by itself", { waits: "a message", card: "answered", by: "a person", posted: ANSWER },
    { onTask: [ANSWER, SUMMARY], comment: "not_applicable" }],
  ["a person asked, the yes comes early, the agent had written something else", { waits: "a message", card: "answered", by: "a person", wrote: NOTE },
    { onTask: [NOTE, ANSWER, SUMMARY], comment: "satisfied" }],
  ["a person asked, the yes comes early, the provider doesn't name the channel", { waits: "a message", card: "answered", by: "a person", channel: "unknown" },
    { onTask: [ANSWER, SUMMARY], comment: "satisfied" }],
  ["a person asked, the yes comes early, the database refuses the answer once", { waits: "a message", card: "answered", by: "a person", refused: 1 },
    { onTask: [SUMMARY], comment: "not_applicable", afterRestart: [SUMMARY, ANSWER] }],
  ["a person asked, the yes comes early, only a summary about waiting", { waits: "a message", card: "answered", by: "a person", closing: null, summary: "Waiting for your yes." },
    { onTask: [SUMMARY], comment: "not_applicable" }],
  ...([["a person", false], ["a person", true], ["another agent", false]] as const).flatMap(([by, question]) =>
    (["answered before the state", "answered after the state"] as const).flatMap((serverWaits): Array<[string, Turn, Left]> => {
      const given = { waits: "a message", serverWaits, question, ...(by === "a person" ? { by } : {}) } satisfies Turn;
      const name = `${by} asked, the server waits for the ${question ? "question" : "card"}, ${serverWaits}`;
      return [[`${name}: no word about waiting`, { ...given, closing: null }, { onTask: [SUMMARY], comment: "not_applicable" }],
        [`${name}: the answer stays`, given, { onTask: [ANSWER, SUMMARY], comment: "satisfied" }]];
    })),
  // The same where somebody still has to answer another card.
  ["a person asked, earlier card, the answer stands in a longer note", { waits: "a message", card: "earlier", by: "a person", posted: around(ANSWER) },
    { onTask: [around(ANSWER)], comment: "not_applicable" }],
  ["a person asked, no card", { waits: "a message", by: "a person" }, { onTask: [`${ANSWER}\n\n${SUMMARY}`], comment: "satisfied" }],
  ["a person asked, no card, the answer stands in a longer note", { waits: "a message", by: "a person", posted: around(ANSWER) },
    { onTask: [around(ANSWER), SUMMARY], comment: "satisfied" }],
  ["a person asked, no card, the answer stands there by itself, the summary in a note", { waits: "a message", by: "a person", posted: ANSWER, another: around(SUMMARY) },
    { onTask: [ANSWER, around(SUMMARY)], comment: "not_applicable" }],
  ["a person asked, no card, only a summary", { waits: "a message", by: "a person", closing: null }, { onTask: [SUMMARY], comment: "satisfied" }],
  // A person's yes to a card, or their answer to a question, starts a turn as a message does, but it is no message: nobody else posts this text.
  ...(["a yes to a card", "an answer to a question"] as const).flatMap(by => [false, true].flatMap((behind): Array<[string, Turn, Left]> => {
    const name = `${by} starts the turn${behind ? " after another one" : ""}`;
    return [[`${name}, beside a card from before`, { waits: "a message", card: "earlier", by, behind }, { onTask: [ANSWER], comment: "satisfied" }],
      [`${name}, beside a card from before, the answer stands in a longer note`, { waits: "a message", card: "earlier", by, behind, posted: around(ANSWER) },
        { onTask: [around(ANSWER)], comment: "not_applicable" }],
      [`${name}, no other card`, { waits: "a message", by, behind }, { onTask: [ANSWER], comment: "satisfied" }]];
  })),
  ["a person's message waits for another turn, beside a card from before", { waits: "a message", card: "earlier", by: "a person", behind: true }, { onTask: [ANSWER], comment: "satisfied" }],
  // On this version a turn that had to wait doesn't post its summary, as before.
  ["a person's message waits for another turn, no card, the answer stands in a longer note", { waits: "a message", by: "a person", behind: true, posted: around(ANSWER) },
    { onTask: [around(ANSWER)], comment: "not_applicable" }],
  ["only the summary, no closing message", { waits: "a message", card: "earlier", closing: null }, { onTask: [], comment: "not_applicable" }],
  ["a finished turn", { by: "an assignment" }, { onTask: [ANSWER], comment: "satisfied" }],
  ["a finished turn beside a card, refused once, still counts as missing its comment", { card: "earlier", by: "an assignment", refused: 1 },
    { onTask: [], comment: "retry_exhausted", afterRestart: [ANSWER] }],
  // Last, because the agent stays paused.
  ["a person pauses the agent, only the server's word is left", { waits: "a message", closing: "Stopped.", pausedBeforeItEnds: true }, { onTask: [], comment: "not_applicable" }],
];

const support = await getRecoveryPostgresSupport({});
describe.skipIf(!support.supported)("the closing message of a turn that ends waiting", () => {
  const fixture = nativeRestartFixture({});
  const userId = randomUUID(), peerId = randomUUID();
  let number = 9000;
  let db: ReturnType<typeof createDb>, heartbeat: ReturnType<typeof heartbeatService>;
  /** A turn that waits for the one at work (`busy`). */
  let next: { busy?: string; turn: Turn } | null = null;
  let turn: Turn, during: (identity: NativeRunIdentity) => Promise<void>;

  /** The model's side of one turn: it works (`during`), writes its closing message and says how it ended. */
  const model: NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> = execution => {
    if (next?.busy && next.busy !== execution.binding.runId) { turn = next.turn; next = null; }
    const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
    const contract = execution.completionContract.contract, waits = Boolean(turn.waits), summary = turn.summary ?? SUMMARY, silent = Boolean(turn.serverWaits);
    let identity: NativeRunIdentity, endedTurnId = "", source = "", turnId: string | null = null, started = deferred();
    const result = { ...CONTROL_PLANE_CONFORMANCE_RESULT, summary, reportedWorkDisposition: waits ? "yielded" as const : "done" as const,
      completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: contract.revision, objectiveSatisfied: !waits,
        ...(turn.waits === "a task" ? { remainingWork: [{ description: "The other task.", blocksCompletion: true }] } : {}),
        criteria: contract.criteria.map(criterion => ({ criterionId: criterion.id, status: waits ? "not_satisfied" as const : "satisfied" as const, evidenceRefs: ["event:2"] })) },
      ...(turn.review ? { attentionRequests: [{ kind: "review" as const, summary: "Please look at the order.", ownerClass: "human" as const }] } : {}),
      ...(waits ? { continuation: { kind: turn.waits === "a check" ? "monitor" as const : "response_wake" as const, idempotencyKey: turn.card === "answered" ? `interaction-response:${cardId}` : randomUUID(), summary: "Goes on later." } } : {}) };
    const session = {
      identity: () => identity, capabilities: async () => capabilities, attachRun: async (input: { identity: NativeRunIdentity }) => { identity = input.identity; },
      startTurn: async () => { const id = randomUUID(); turnId = endedTurnId = id; started.resolve(id); return { turnId: id }; },
      async *events() {
        const id = await started.promise;
        const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({ schema: "paperclip.prp.event.v1", sourceKind: "runner",
          sourceInstanceId: source, sourceEventId: `${source}:${identity.runId}:${sourceSeq}`, sourceSeq, runId: identity.runId, normalizedSessionId: identity.sessionId,
          turnId: id, schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), eventType, payload });
        yield event(1, "turn.started", {});
        const checkReport = turn.review;
        await during(identity);
        if (checkReport) {
          const binding = await resolveCurrentWakeCommentsBinding(db, { companyId: fixture.current.companyId, issueId: execution.binding.issueId, runId: identity.runId, agentId: fixture.current.agentId });
          if (binding) await readCurrentWakeComments(db, binding, {});
          const feedback = await nativeCompletionFeedback(db, identity.runId, result as Parameters<typeof nativeCompletionFeedback>[2]);
          expect(feedback).toContain("Completion report accepted");
        }
        const closing = turn.closing === undefined ? ANSWER : turn.closing;
        let seq = 2;
        if (turn.extraEvents) yield event(seq++, "item.completed", { kind: "agentMessage", channel: "final", text: NOTE });
        if (closing) yield event(seq++, "item.completed", { kind: "agentMessage", channel: turn.channel ?? "final", text: closing });
        if (turn.extraEvents) {
          yield event(seq++, "item.completed", { kind: "agentMessage", channel: "unknown", text: "Not the answer." });
          yield event(seq++, "item.completed", { kind: "agentMessage", channel: "progress", text: "Still not the answer." });
        }
        started = deferred();
        turnId = null;
        yield event(seq, "turn.completed", { status: "completed" });
      },
      cancel: () => ({ cleanup: Promise.resolve() }), interrupt: async () => {}, revokeTurnPublication: () => {},
      result: async () => turn.pausedBeforeItEnds || silent ? null : ({ result, terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: waits ? "yielded" : "done" }, turnId: endedTurnId }),
      snapshot: async () => ({ backendKind: "mock", sessionId: "s", identity, providerSessionId: "p", cursor: null, activeTurnId: turnId, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => {},
    } as unknown as NativeSession;
    return {
      descriptor: async () => {
        source = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, execution.binding.runId)))[0]!.runnerInstanceId!;
        return { kind: "mock", name: "waiting-turn", version: "1", capabilities, runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } };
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
    stand.model = model;
    heartbeat = heartbeatService(db);
  });
  afterEach(async () => {
    await heartbeat.drainActiveRunExecutions();
    await closeIdleWarmNativeSessionsForRestart();
  });

  it.each(cases)("%s", async (name, given, left) => {
    cardId = randomUUID();
    turn = given;
    const answeredEarly = given.card === "answered" || Boolean(given.serverWaits);
    const { companyId, agentId } = fixture.current;
    const [issue] = await db.insert(issues).values({ companyId, title: name, identifier: `NRR-${++number}`, status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId }).returning();
    const issueId = issue!.id;
    const card = (sourceRunId: string | null) => db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId, createdByAgentId: agentId, addresseeUserId: userId,
      kind: "request_confirmation", status: "pending", effectiveResolverPolicy: "human_only", continuationPolicy: "wake_assignee", title: "Shall it go in?",
      payload: { version: 1, prompt: "Shall it go in?", supersedeOnUserComment: !given.review } });
    const inInbox = async () => (await attentionService(db).list(companyId, { userId, view: "mine" } as never)).items.filter(item => JSON.stringify(item).includes(issueId)).length;
    const question = { version: 1 as const, questions: [{ id: "format", prompt: "Which format?", selectionMode: "single" as const, required: true, options: [{ id: "pdf", label: "PDF" }] }] };
    if (given.card === "earlier") {
      await card(null);
      // A newer card takes the place of an older one of its kind, so a question is what still waits beside a card.
      if (given.by === "a yes to a card") await db.update(issueThreadInteractions).set({ kind: "ask_user_questions", effectiveResolverPolicy: "anyone", payload: question })
        .where(eq(issueThreadInteractions.issueId, issueId));
      expect(await inInbox()).toBe(1);
    }
    await db.execute(sql.raw(`drop trigger if exists refuse_answer on issue_comments; drop sequence if exists refuse_answer_count;
      create sequence refuse_answer_count; create or replace function refuse_answer() returns trigger language plpgsql as $f$ begin
        if new.created_by_run_id is not null and new.body like '**Yes to your order%' and nextval('refuse_answer_count') <= ${given.refused ?? 0} then raise exception 'refused by the test'; end if;
        return new; end $f$; create trigger refuse_answer before insert on issue_comments for each row execute function refuse_answer();`));
    await db.execute(sql.raw("drop trigger if exists answer_card on native_run_results; drop trigger if exists answer_card on native_run_finalizations;"));
    let pause: Promise<unknown> | undefined;
    let first: string | undefined, busy: string | undefined;
    const working = deferred(), released = deferred();
    during = async ({ runId }) => {
      if (given.behind && !busy) {
        busy = runId; if (next) next.busy = runId;
        working.resolve(runId); await released.promise;
        return;
      }
      // The turn that the yes starts: it finishes the task and says so in its summary alone.
      if (first) { turn = { closing: null }; return; }
      first = runId;
      const tools = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
      try {
        if (given.posted) expect(await tools.execute({ tool: "report_progress", callId: randomUUID(), arguments: { body: given.posted, idempotencyKey: randomUUID() } }))
          .toMatchObject({ commentId: expect.any(String) });
        if (given.another) expect(await tools.execute({ tool: "report_progress", callId: randomUUID(), arguments: { body: given.another, idempotencyKey: randomUUID() } }))
          .toMatchObject({ commentId: expect.any(String) });
        if (given.wrote) await issueService(db).addComment(issueId, given.wrote, { agentId, runId });
        if (given.waits === "a check") await tools.execute({ tool: "set_task_monitor", callId: randomUUID(),
          arguments: { monitor: { nextCheckAt: new Date(Date.now() + 3_600_000).toISOString(), notes: "Look again." }, idempotencyKey: randomUUID() } });
      } finally { tools.close(); }
      if (given.waits === "a task") {
        const [other] = await db.insert(issues).values({ companyId, title: "The other task", status: "in_progress", assigneeAgentId: peerId }).returning();
        await db.insert(issueRelations).values({ companyId, issueId: other!.id, relatedIssueId: issueId, type: "blocks" });
      }
      if (given.card === "own") await card(runId);
      const kind = given.question ? "ask_user_questions" : "request_confirmation", status = given.question ? "answered" : "accepted";
      const answer = { issueId, mutation: "interaction", interactionId: cardId, interactionKind: kind, interactionStatus: status, sourceRunId: runId };
      const answerWake = { ...answer, _paperclipWakeContext: { ...answer, taskId: issueId, wakeReason: "issue_commented", source: "issue.interaction.accept" } };
      if (given.serverWaits) {
        await db.insert(issueThreadInteractions).values({ id: cardId, companyId, issueId, sourceRunId: runId, createdByAgentId: agentId, addresseeUserId: userId, kind, status: "pending",
          effectiveResolverPolicy: given.question ? "anyone" : "human_only", continuationPolicy: "wake_assignee", title: "Report format", payload: given.question
            ? { version: 1, questions: [{ id: "format", prompt: "Which format?", selectionMode: "single", required: true, options: [{ id: "pdf", label: "PDF" }] }] }
            : { version: 1, prompt: "Shall it go in?" } });
        // The person's answer, saved by the database itself at exactly that moment.
        const result = given.question ? { version: 1, answers: [{ questionId: "format", optionIds: ["pdf"] }] } : { version: 1, outcome: "accepted" };
        await db.execute(sql.raw(`create or replace function answer_card() returns trigger language plpgsql as $f$ begin
            update issue_thread_interactions set status = '${status}', resolved_at = now(), resolved_by_user_id = '${userId}', result = '${JSON.stringify(result)}'
              where id = '${cardId}' and status = 'pending';
            if found then insert into agent_wakeup_requests (company_id, agent_id, source, reason, status, requested_by_actor_type, requested_by_actor_id, payload)
              values ('${companyId}', '${agentId}', 'automation', 'issue_execution_deferred', 'deferred_issue_execution', 'user', '${userId}', '${JSON.stringify(answerWake)}'); end if;
            return new; end $f$;
          create trigger answer_card after ${given.serverWaits === "answered before the state" ? "insert on native_run_results for each row when ("
            : "update on native_run_finalizations for each row when (new.phase = 'committed' and old.phase <> 'committed' and "}new.run_id = '${runId}') execute function answer_card();`));
        turn = { ...given, waits: undefined, serverWaits: undefined };
      }
      if (given.card === "answered") {
        await db.insert(issueThreadInteractions).values({ id: cardId, companyId, issueId, sourceRunId: runId, createdByAgentId: agentId, addresseeUserId: userId,
          kind: "request_confirmation", status: "accepted", resolvedAt: new Date(), resolvedByUserId: userId, effectiveResolverPolicy: "human_only", continuationPolicy: "wake_assignee",
          title: "Shall it go in?", payload: { version: 1, prompt: "Shall it go in?" }, result: { version: 1, outcome: "accepted" } });
        await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", reason: "issue_execution_deferred", status: "deferred_issue_execution",
          requestedByActorType: "user", requestedByActorId: userId, payload: answerWake });
        turn = { ...given, waits: undefined, summary: undefined, review: false };
      }
      if (given.pausedBeforeItEnds) {
        // As the Pause button does it. The stop is answered by the turn's end, so it isn't waited for here.
        await createAgentLifecycle(db, { cancelWorkForScope: scope => heartbeat.cancelBudgetScopeWork(scope) }).pauseAgent(agentId);
        pause = heartbeat.cancelActiveForAgent(agentId);
        await waitForCondition("the stop to reach the turn", async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.resultJson?.pauseTurnStop !== undefined);
      }
    };
    const assigned = given.by === "an assignment", person = given.by === "a person", resolves = given.by === "a yes to a card" || given.by === "an answer to a question";
    if (given.behind) {
      turn = { waits: "a message", closing: null }; next = { turn: given };
      await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", requestedByActorType: "agent", requestedByActorId: peerId,
        payload: { issueId, mutation: "create" }, contextSnapshot: { issueId, taskKey: issueId, wakeReason: "issue_assigned" } });
      await working.promise;
    }
    const [message] = assigned || resolves ? [] : await db.insert(issueComments).values({ companyId, issueId, body: "Is the order right?",
      ...(person ? { authorType: "user" as const, authorUserId: userId } : { authorType: "agent" as const, authorAgentId: peerId }) }).returning();
    // The agent's card, and the person's answer to it through the page's own route.
    if (resolves) {
      const answers = given.by === "an answer to a question";
      const asked = await issueThreadInteractionService(db).create(issue!, (answers
        ? { kind: "ask_user_questions", continuationPolicy: "wake_assignee", payload: question }
        : { kind: "request_confirmation", continuationPolicy: "wake_assignee", payload: { version: 1, prompt: "Shall the old list go?" } }) as never, { agentId });
      const page = express().use(express.json(), (req, _res, next) => {
        Object.assign(req, { actor: { type: "board", userId, companyIds: [companyId], source: "local_implicit", isInstanceAdmin: true } }); next();
      }).use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(tmpdir()))), errorHandler);
      const answered = await request(page).post(`/api/issues/${issueId}/interactions/${asked.id}/${answers ? "respond" : "accept"}`)
        .send(answers ? { answers: [{ questionId: "format", optionIds: ["pdf"] }] } : {});
      expect(answered.status, JSON.stringify(answered.body)).toBe(200);
    } else await heartbeat.wakeup(agentId, { source: assigned ? "assignment" : "automation", triggerDetail: "system", reason: assigned ? "issue_assigned" : "issue_commented",
      requestedByActorType: person ? "user" : "agent", requestedByActorId: person ? userId : peerId, payload: { issueId, ...(message ? { commentId: message.id, ...(given.review ? { mutation: "comment" } : {}) } : { mutation: "create" }) },
      contextSnapshot: { issueId, taskKey: issueId, wakeReason: assigned ? "issue_assigned" : "issue_commented", ...(message ? { wakeCommentId: message.id, ...(given.review ? { source: "issue.comment" } : {}) } : {}) } });
    released.resolve("");
    const runs = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)).orderBy(asc(heartbeatRuns.createdAt))).filter(row => row.id !== busy);
    await waitForCondition(`the run of "${name}" to be settled`, async () => (await runs()).filter(row => row.finishedAt && row.issueCommentStatus).length === (answeredEarly ? 2 : 1)
      && (await heartbeat.getTaskDrainStatus()).quiescent, 60_000);

    await pause;
    const texts = async () => (await db.select().from(issueComments).where(eq(issueComments.issueId, issueId)).orderBy(asc(issueComments.createdAt)))
      .filter(row => row.id !== message?.id).map(row => row.body);
    if (given.review) {
      const settled = await runs();
      if (given.card) expect(settled[0]!.resultJson?.finalizationReasonCode).toBe(given.card === "answered"
        ? "governance_response_continuation_queued" : "governed_response_waiting");
      // With a still-open card of its own the server substitutes its own wait result (zero requests).
      const accepted = settled[0]!.resultJson?.nativeResult as { attentionRequests: unknown[] };
      expect(accepted.attentionRequests).toHaveLength(given.card === "own" ? 0 : 1);
    }
    expect({ texts: await texts(), runs: (await runs()).map(row => [row.status, row.issueCommentStatus]) }).toEqual({ texts: left.onTask,
      runs: [["succeeded", left.comment], ...(answeredEarly ? [["succeeded", "satisfied"]] : [])] });
    if (given.serverWaits) expect((await runs())[0]!.resultJson).toMatchObject({ nativeResult: { summary: "Waiting for Report format." },
      finalizationReasonCode: given.serverWaits === "answered before the state" ? "governance_response_continuation_queued" : "governed_response_waiting" });
    if (given.card && given.card !== "answered") {
      expect(await inInbox()).toBe(1);
      expect((await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId))).map(row => row.status).sort())
        .toEqual([...(resolves ? [given.by === "a yes to a card" ? "accepted" : "answered"] : []), "pending"]);
    }
    // The server stops after it has saved the task's state and before it posts, and two servers then take the posting up again. The same
    // texts stand there as without the stop, each once.
    const decided = (await runs())[0]!.resultJson?.presentationDecision as { commentAction?: string; commentId?: string | null } | undefined;
    if (decided?.commentAction === "create" && decided.commentId) await db.delete(issueComments).where(eq(issueComments.id, decided.commentId));
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} - 'presentationDecision' - 'presentationHeldFinal'`,
      finishedAt: sql`${heartbeatRuns.finishedAt} - make_interval(days => ${left.restartAfterDays ?? 0})` }).where(eq(heartbeatRuns.id, first!));
    const again = () => recoverCommittedNativeChatResponse(db, { companyId, issueId, runId: first! });
    await Promise.all([again(), again()]);
    await again();
    expect((await texts()).sort(), "after a restart").toEqual([...(left.afterRestart ?? left.onTask)].sort());
  }, 90_000);
});
