import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import * as schema from "@paperclipai/db";
import { freshContinuationNote } from "../services/fresh-continuation-fallback.js";
import { createNativeSessionHandoffLoader, startOverReason } from "../services/native-runtime/native-session-handoff.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The start-over line: when a kept conversation starts over, the new session's FIRST input says so and why, names the
// previous session by its Pi id with the task, and tells the agent to read the end of it with read_previous_session.
// Real Postgres. The loader is the one heartbeat session preparation builds; the native runtime calls it only when it
// starts a fresh provider session (it did not recover one) and puts its text before the task prompt.

describe("the start-over line", () => {
  let db: schema.Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let companyId: string;
  let agentId: string;
  const at = (minute: number) => new Date(Date.UTC(2026, 11, 17, 6, minute));
  const native = { scopeKind: "company" as const, runtimeMode: "native", driverKind: "pi_rpc" };

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("start-over-line-");
    db = schema.createDb(database.connectionString);
    const [company] = await db.insert(schema.companies).values({ name: "LineCo", issuePrefix: "LIN" }).returning();
    companyId = company!.id;
    const [agent] = await db.insert(schema.agents).values({ companyId, name: "Builder", adapterType: "paperclip_runner" }).returning();
    agentId = agent!.id;
    // read_previous_session is offered to this company; the line never names a tool the agent lacks.
    vi.stubEnv("PAPERCLIP_PREVIOUS_SESSION_URL", "http://127.0.0.1:9");
    vi.stubEnv("PAPERCLIP_PREVIOUS_SESSION_KEY", "ab".repeat(32));
    vi.stubEnv("PAPERCLIP_PREVIOUS_SESSION_COMPANY_IDS", companyId);
  });

  afterAll(async () => {
    vi.unstubAllEnvs();
    await db?.$client.end();
    await database?.cleanup();
  });

  /** A task with one person's request, assigned to the agent; `earlier` adds the agent's earlier run on it. */
  async function task(number: number, earlier?: { status: string; piSession: string; nativeSession: string }) {
    const [issue] = await db.insert(schema.issues).values({ companyId, title: "Fix the release build", status: "in_progress",
      assigneeAgentId: agentId, identifier: `LIN-${number}`, issueNumber: number }).returning();
    await db.insert(schema.issueComments).values({ companyId, issueId: issue!.id, body: "Please fix the release build.",
      createdAt: at(1), updatedAt: at(1) });
    if (earlier) {
      await db.insert(schema.heartbeatRuns).values({ ...native, companyId, agentId, issueId: issue!.id, nativeIssueId: issue!.id,
        status: earlier.status, nativeSessionId: earlier.nativeSession, sessionIdAfter: earlier.piSession, createdAt: at(2), finishedAt: at(9) });
    }
    return issue!;
  }
  async function currentRun(issueId: string, nativeSession = randomUUID(), runnerProfileJson?: Record<string, unknown>) {
    const [run] = await db.insert(schema.heartbeatRuns).values({ ...native, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "running", nativeSessionId: nativeSession, createdAt: at(20), ...(runnerProfileJson ? { runnerProfileJson } : {}) }).returning();
    return run!;
  }
  const handoff = (issueId: string, runId: string, reason: string) => createNativeSessionHandoffLoader({
    db, companyId, issueId, agentId, before: at(20), runId, startOverReason: reason })();

  const LINE = /^## You started over\nYou started over at 2026-12-17T06:20:00\.000Z because (.+)\. Your previous session ([0-9a-f-]{36}) on task (LIN-\d+) is kept whole\. Before continuing, read the task's record and the end of that session with read_previous_session \(start from its end, not the whole session\), then pick up where it left off\. If it cannot be read, continue from the task's record\.\n/;

  it("1. a fallback continuation after a cut run gets the line FIRST, with the old Pi id", async () => {
    const piSession = randomUUID();
    const issue = await task(1, { status: "failed", piSession, nativeSession: randomUUID() });
    const run = await currentRun(issue.id);
    const reason = startOverReason({ resetTaskSession: true, sessionResetReason: "forceFreshSession was requested",
      context: { forceFreshSession: true, previousRunId: randomUUID() }, hasTaskSession: true });
    const text = await handoff(issue.id, run.id, reason);
    const match = LINE.exec(text ?? "");
    expect(match?.slice(1)).toEqual(["the previous run was cut off", piSession, "LIN-1"]);
    expect(text).toContain("## Fresh session handoff");
    expect(text!.indexOf("## You started over")).toBe(0);
    // And the continuation's own note sends the agent to that session instead of saying nothing needs restoring.
    const note = freshContinuationNote({ runId: randomUUID(), unverified: [], workspace: "kept", previousSessionId: piSession });
    expect(note).toContain("Read the end of your previous session (named above) before continuing.");
    expect(note).not.toContain("Nothing about the previous attempt needs to be restored before you continue.");
    expect(freshContinuationNote({ runId: randomUUID(), unverified: [], workspace: "kept" }))
      .toContain("Nothing about the previous attempt needs to be restored before you continue.");
  });

  it("2. a refused resume (checkpoint_rejected) gets the line", async () => {
    const piSession = randomUUID();
    const issue = await task(2, { status: "succeeded", piSession, nativeSession: randomUUID() });
    const run = await currentRun(issue.id);
    const reason = startOverReason({ resetTaskSession: false, sessionResetReason: null, context: {}, hasTaskSession: true });
    expect(LINE.exec(await handoff(issue.id, run.id, reason) ?? "")?.slice(1))
      .toEqual(["its saved conversation could not be resumed", piSession, "LIN-2"]);
    // Where the tool is not offered, the line is not given.
    vi.stubEnv("PAPERCLIP_PREVIOUS_SESSION_COMPANY_IDS", randomUUID());
    try { expect(await handoff(issue.id, run.id, reason)).not.toContain("You started over"); }
    finally { vi.stubEnv("PAPERCLIP_PREVIOUS_SESSION_COMPANY_IDS", companyId); }
  });

  it("3. a reset by rule (Reset session) gets the line, with the reason 'its session was reset'", async () => {
    const piSession = randomUUID();
    const issue = await task(3, { status: "succeeded", piSession, nativeSession: randomUUID() });
    const run = await currentRun(issue.id);
    // Reset session removes the agent's task session pointer; the earlier run stays.
    const reason = startOverReason({ resetTaskSession: false, sessionResetReason: null, context: {}, hasTaskSession: false });
    expect(LINE.exec(await handoff(issue.id, run.id, reason) ?? "")?.slice(1)).toEqual(["its session was reset", piSession, "LIN-3"]);
  });

  it("4. a brand-new task gets no line", async () => {
    const issue = await task(4);
    const run = await currentRun(issue.id);
    const reason = startOverReason({ resetTaskSession: false, sessionResetReason: null, context: {}, hasTaskSession: false });
    const text = await handoff(issue.id, run.id, reason);
    expect(text).toContain("## Fresh session handoff");
    expect(text).not.toContain("You started over");
    expect(text).not.toContain("read_previous_session");
  });

  it("5. a kept session that resumes gets no line", async () => {
    const nativeSession = randomUUID(), piSession = randomUUID();
    const issue = await task(5, { status: "succeeded", piSession, nativeSession });
    // This run resumed the same Pi session as the earlier run: nothing started over.
    const run = await currentRun(issue.id, nativeSession, { sessionCheckpoint: { providerSessionId: piSession } });
    const reason = startOverReason({ resetTaskSession: false, sessionResetReason: null, context: {}, hasTaskSession: true });
    const text = await handoff(issue.id, run.id, reason);
    expect(text).not.toContain("You started over");
  });

  it("6. a run that keeps its native session id but starts on a fresh box without the backup gets the line, with its recorded reason", async () => {
    const nativeSession = randomUUID(), piSession = randomUUID();
    const issue = await task(6, { status: "failed", piSession, nativeSession });
    // The same Paperclip native session, a NEW Pi session on the fresh box, and the start-over recorded at lease time.
    const run = await currentRun(issue.id, nativeSession, {
      sessionCheckpoint: { providerSessionId: randomUUID() },
      sessionContinuity: { freshWithPriorConversation: true, reason: "the previous box could not be resumed",
        previousNativeSessionId: nativeSession, previousProviderSessionId: piSession } });
    const reason = startOverReason({ resetTaskSession: false, sessionResetReason: null, context: {}, hasTaskSession: true });
    expect(LINE.exec(await handoff(issue.id, run.id, reason) ?? "")?.slice(1))
      .toEqual(["the previous box could not be resumed", piSession, "LIN-6"]);
  });

  it("7. the same fresh-box run before its new Pi session exists still gets the line", async () => {
    const nativeSession = randomUUID(), piSession = randomUUID();
    const issue = await task(7, { status: "failed", piSession, nativeSession });
    const run = await currentRun(issue.id, nativeSession);
    const reason = startOverReason({ resetTaskSession: false, sessionResetReason: null, context: {}, hasTaskSession: true });
    expect(LINE.exec(await handoff(issue.id, run.id, reason) ?? "")?.slice(1))
      .toEqual(["its saved conversation could not be resumed", piSession, "LIN-7"]);
  });
});
