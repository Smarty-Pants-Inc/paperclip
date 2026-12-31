import { randomUUID } from "node:crypto";
import { createServer, type AddressInfo } from "node:net";
import { userInfo } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agentWakeupRequests, documentRevisions, heartbeatRuns, issueComments, issueDocuments, issues } from "@paperclipai/db";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { documentService } from "../documents.js";
import { instanceSettingsService } from "../instance-settings.js";
import { issueService } from "../issues.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

// An earlier run's call_api write whose answer was lost, and what a later retry on the same task may still write.
// Real database, real app, routes and middleware over real HTTP; the test stands in only for the runner process that
// calls the server's tool authority. "Old" receipts are real ones, cut back to what the server kept before it wrote
// down a call's target and its arrival.

const COMMENT = "POST /api/issues/{id}/comments";
const DOCUMENT = "PUT /api/issues/{id}/documents/{key}";
const DAY = 24 * 60 * 60 * 1000;

type Server = Awaited<ReturnType<typeof startRunnerApiTestServer>>;
type Fixture = Awaited<ReturnType<Server["fixture"]>>;
type Result = Record<string, any>;
const refused = (priorRunId: string) => expect.objectContaining({ ok: false, status: null, error: "api_outcome_unknown", outcome: "unknown", priorRunId });
const done = (status: number) => expect.objectContaining({ ok: true, status });

describe("what an earlier run's call without an answer holds back", () => {
  let server: Server;
  let nowhere: string;
  const names = ["PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_SECRETS_MASTER_KEY_FILE", "PAPERCLIP_RUNNER_API_TOOLS_ENABLED",
    "PAPERCLIP_RUNNER_API_TOOLS_COMPANY_IDS"] as const;
  const saved = Object.fromEntries(names.map(name => [name, process.env[name]]));
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    delete process.env.PAPERCLIP_RUNNER_API_TOOLS_ENABLED;
    delete process.env.PAPERCLIP_RUNNER_API_TOOLS_COMPANY_IDS;
    server = await startRunnerApiTestServer({ humanSessions: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = join(server.root, "master.key");
    // A loopback port nobody listens on: the listener is really closed before it is used.
    const probe = createServer();
    await new Promise<void>(resolve => probe.listen(0, "127.0.0.1", resolve));
    nowhere = `http://127.0.0.1:${(probe.address() as AddressInfo).port}`;
    await new Promise<void>(resolve => probe.close(() => resolve()));
  }, 60_000);
  afterAll(async () => {
    try { await server?.close(); }
    finally { for (const name of names) { if (saved[name] === undefined) delete process.env[name]; else process.env[name] = saved[name]; } }
  });

  const runAuthority = (fixture: Fixture, runId: string, apiUrl = fixture.apiUrl) =>
    new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, runId, apiUrl });
  const call = (authority: PaperclipRunnerToolAuthority, operationId: string, pathParams: Record<string, string>, body?: unknown) =>
    authority.execute({ tool: "call_api", callId: randomUUID(), arguments: { operationId, pathParams, ...(body === undefined ? {} : { body }) } }) as Promise<Result>;
  const comment = (authority: PaperclipRunnerToolAuthority, id: string, body: string) => call(authority, COMMENT, { id }, { body });
  const save = (authority: PaperclipRunnerToolAuthority, id: string, key: string, body: string, baseRevisionId?: string) =>
    call(authority, DOCUMENT, { id, key }, { format: "markdown", body, ...(baseRevisionId ? { baseRevisionId } : {}) });
  /** Read back through the real routes. */
  const commentsOn = async (authority: PaperclipRunnerToolAuthority, id: string) =>
    ((await call(authority, "GET /api/issues/{id}/comments", { id })).data as Array<{ body: string }>).map(entry => entry.body).sort();
  const documentAt = async (authority: PaperclipRunnerToolAuthority, id: string, key: string) =>
    (await call(authority, "GET /api/issues/{id}/documents/{key}", { id, key })).data as { body: string; latestRevisionId: string };

  /** The route commits its write and then cannot answer: the database refuses that run's activity row, which the route
   * writes after the commit, with the error a full disk gives. The route answers 500; what it wrote stays. */
  async function withoutAnswer(runId: string, write: () => Promise<Result>, /** The route can't write there either: nothing stands. */ nothingIn?: "issue_comments" | "document_revisions") {
    await server.db.execute(sql.raw(`create or replace function refuse_activity() returns trigger language plpgsql as $$
      begin raise exception 'could not extend file' using errcode = '53100'; end $$`));
    await server.db.execute(sql.raw(`create trigger refuse_activity before insert on ${nothingIn ?? "activity_log"} for each row
      when (${nothingIn ? `new.created_by_run_id = '${runId}'` : `new.action in ('issue.comment_added', 'issue.document_created') and new.run_id = '${runId}'`}) execute function refuse_activity()`));
    try { expect(await write()).toMatchObject({ ok: false, status: 500, outcome: "unknown" }); }
    finally { await server.db.execute(sql.raw("drop trigger refuse_activity on " + (nothingIn ?? "activity_log"))); }
  }
  /** Ends a run, at a time in the past, and cuts the receipts of its calls without an answer back to what was kept before a
   * call's target, its arrival and its words were. "cut off": the server also stopped before it wrote down that the call had
   * ended. "all": a run of today, whose receipts are whole. */
  async function endOldRun(runId: string, endedAgo: number, kept: "recorded" | "cut off" | "all" = "cut off") {
    const [run] = await server.db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const receipts = Object.fromEntries(Object.entries((run!.resultJson as Result).apiToolReceipts as Record<string, Result>).map(([key, receipt]) => {
      if (kept === "all") return [key, receipt];
      const { targetDigest: _target, arrival: _arrival, wordsDigest: _words, ...old } = receipt;
      return [key, kept === "cut off" && old.result.outcome === "unknown" ? { digest: old.digest, operationId: old.operationId, state: "pending" } : old];
    }));
    const endedAt = Date.now() - endedAgo;
    await server.db.update(heartbeatRuns).set({ status: "failed", createdAt: new Date(endedAt - DAY), finishedAt: new Date(endedAt),
      resultJson: { ...run!.resultJson, apiToolReceipts: receipts } }).where(eq(heartbeatRuns.id, runId));
    if (kept !== "all") await server.db.delete(activityLog).where(and(eq(activityLog.runId, runId), sql`(${activityLog.action} in ('runner.api_received', 'runner.api_completed')
      or (${kept === "cut off"} and ${activityLog.action} = 'runner.api_called' and ${activityLog.details}->>'outcome' = 'unknown'))`));
  }
  /** A later run on the task: a retry of `retryOf`, or one of its own. */
  async function laterRun(fixture: Fixture, retryOf: string | null) {
    const id = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id, companyId: fixture.companyId, agentId: fixture.agentId, status: "running",
      runtimeMode: "native", nativeIssueId: fixture.issueId, retryOfRunId: retryOf, invocationSource: retryOf ? "automation" : "assignment",
      contextSnapshot: { issueId: fixture.issueId } });
    await server.db.update(issues).set({ executionRunId: id }).where(eq(issues.id, fixture.issueId));
    return { id, authority: runAuthority(fixture, id) };
  }
  const end = (runId: string) => server.db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
  /** The retry that is held back: of the run whose call has no answer, or of a later run that has nothing to do with it. */
  async function retryFrom(fixture: Fixture, chain: "own" | "another") {
    if (chain === "own") return (await laterRun(fixture, fixture.runId)).authority;
    const other = await laterRun(fixture, null);
    await end(other.id);
    return (await laterRun(fixture, other.id)).authority;
  }

  it.each(["own", "another"] as const)("lets a retry in %s chain write where a run that ended long ago wrote nothing", async chain => {
    const fixture = await server.fixture();
    const source = runAuthority(fixture, fixture.runId, nowhere);
    expect(await comment(source, fixture.issueId, "Half done.")).toMatchObject({ status: null, outcome: "unknown" });
    expect(await save(source, fixture.issueId, "report", "Half a report.")).toMatchObject({ status: null, outcome: "unknown" });
    await endOldRun(fixture.runId, 2 * DAY);
    const retry = await retryFrom(fixture, chain);
    expect({
      sameTask: await comment(retry, fixture.issueId, "All done."),
      otherTask: await comment(retry, fixture.blockerId, "You can go on."),
      document: await save(retry, fixture.issueId, "report", "The report."),
    }).toEqual({ sameTask: done(201), otherTask: done(201), document: done(201) });
    expect(await commentsOn(retry, fixture.issueId)).toEqual(["All done."]);
    expect(await commentsOn(retry, fixture.blockerId)).toEqual(["You can go on."]);
    expect((await documentAt(retry, fixture.issueId, "report")).body).toBe("The report.");
  });

  it.each(["own", "another"] as const)("holds back only the same target when the earlier run in %s chain has just ended", async chain => {
    const fixture = await server.fixture();
    await withoutAnswer(fixture.runId, () => comment(fixture.authority, fixture.blockerId, "The gate is open."));
    await withoutAnswer(fixture.runId, () => save(fixture.authority, fixture.issueId, "report", "The report."));
    // The receipts name no target; the run's own record of each call still does.
    await endOldRun(fixture.runId, 1_000, "recorded");
    const retry = await retryFrom(fixture, chain);
    expect({
      sameTarget: await comment(retry, fixture.blockerId, "The gate is open now."),
      sameDocument: await save(retry, fixture.issueId, " Report ", "The report, again."),
      otherTask: await comment(retry, fixture.issueId, "All done."),
      otherDocument: await save(retry, fixture.issueId, "summary", "The summary."),
    }).toEqual({ sameTarget: refused(fixture.runId), sameDocument: refused(fixture.runId), otherTask: done(201), otherDocument: done(201) });
    expect(await commentsOn(retry, fixture.blockerId)).toEqual(["The gate is open."]);
    expect((await documentAt(retry, fixture.issueId, "report")).body).toBe("The report.");
  });

  it("counts a document's key in the target that a receipt keeps", async () => {
    const fixture = await server.fixture();
    await withoutAnswer(fixture.runId, () => save(fixture.authority, fixture.issueId, "report", "The report."));
    // A server that stopped before it wrote down the call's end: only the receipt can name the target.
    await server.db.delete(activityLog).where(and(eq(activityLog.runId, fixture.runId), eq(activityLog.action, "runner.api_called")));
    await end(fixture.runId);
    const retry = await retryFrom(fixture, "own");
    expect({ same: await save(retry, fixture.issueId, "REPORT", "The report, again."), other: await save(retry, fixture.issueId, "summary", "The summary.") })
      .toEqual({ same: refused(fixture.runId), other: done(201) });
    expect((await documentAt(retry, fixture.issueId, "report")).body).toBe("The report.");
  });

  it.each(["own", "another"] as const)("holds a target back while a call of a run in %s chain that cannot say its target may be under way", async chain => {
    const fixture = await server.fixture();
    expect(await comment(runAuthority(fixture, fixture.runId, nowhere), fixture.issueId, "Half done.")).toMatchObject({ outcome: "unknown" });
    await endOldRun(fixture.runId, DAY - 60 * 60 * 1000);
    const retry = await retryFrom(fixture, chain);
    const refusal = await comment(retry, fixture.issueId, "All done.");
    expect({ refusal, comments: await commentsOn(retry, fixture.issueId) }).toEqual({ refusal: refused(fixture.runId), comments: [] });
    // The refusal says what is unknown, what lifts it and what to do meanwhile.
    expect(refusal.guidance).toContain("it may already have applied. This call was not sent.");
    expect(refusal.guidance).toContain("a day after that run ended if nothing it wrote stands on the target");
    expect(refusal.guidance).toContain("Read the target first. If what you meant to write stands there, do not write it again.");
    expect(refusal.guidance).toContain("write it anew once this lifts");
  });

  it.each([["own", "as written"], ["another", "as written"], ["another", "deleted"], ["another", "edited"]] as const)(
    "writes no second comment, by a retry in %s chain, where one of an old run stands %s", async (chain, now) => {
      const fixture = await server.fixture();
      // One comment that the run had its answer for, and the lost one.
      expect(await comment(fixture.authority, fixture.blockerId, "I look at the gate.")).toEqual(done(201));
      await withoutAnswer(fixture.runId, () => comment(fixture.authority, fixture.blockerId, "The gate is open."));
      await endOldRun(fixture.runId, 2 * DAY);
      const ids = async () => (await server.db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, fixture.blockerId))
        .orderBy(issueComments.createdAt)).map(row => row.id);
      const before = await ids();
      const lost = before[1]!;
      if (now === "deleted") {
        const later = await laterRun(fixture, null);
        expect(await call(later.authority, "DELETE /api/issues/{id}/comments/{commentId}", { id: fixture.blockerId, commentId: lost })).toMatchObject({ ok: true });
        await end(later.id);
      }
      if (now === "edited") await server.db.update(issueComments).set({ body: "Edited.", updatedAt: new Date() }).where(eq(issueComments.id, lost));
      const retry = await retryFrom(fixture, chain);
      expect({ same: await comment(retry, fixture.blockerId, "The gate is open now."), other: await comment(retry, fixture.issueId, "All done.") })
        .toEqual({ same: refused(fixture.runId), other: done(201) });
      expect(await ids()).toEqual(before);
    });

  it.each([["own", "as written"], ["another", "as written"], ["another", "revised by another run"], ["another", "deleted by a person"]] as const)(
    "saves no document again, by a retry in %s chain, that an old run left %s", async (chain, now) => {
      const fixture = await server.fixture({ connectionScenario: "fresh" });
      await withoutAnswer(fixture.runId, () => save(fixture.authority, fixture.issueId, "report", "The report."));
      await endOldRun(fixture.runId, 2 * DAY);
      if (now === "revised by another run") {
        const later = await laterRun(fixture, null);
        const { latestRevisionId } = await documentAt(later.authority, fixture.issueId, "report");
        expect(await save(later.authority, fixture.issueId, "report", "A newer report.", latestRevisionId)).toMatchObject({ ok: true, status: 200 });
        await end(later.id);
      }
      if (now === "deleted by a person") {
        const response = await fetch(`${server.apiUrl}/api/issues/${fixture.issueId}/documents/report`, { method: "DELETE",
          headers: { cookie: await server.humanSession(fixture.userId!), origin: server.apiUrl } });
        expect(response.status).toBe(200);
      }
      const retry = await retryFrom(fixture, chain);
      const before = await documentAt(retry, fixture.issueId, "report");
      const again = await save(retry, fixture.issueId, "report", "The report, again.", before.latestRevisionId);
      expect({ again, document: await documentAt(retry, fixture.issueId, "report") }).toEqual({ again: refused(fixture.runId), document: before });
      expect(before.body).toBe(now === "deleted by a person" ? undefined : now === "as written" ? "The report." : "A newer report.");
      if (now !== "deleted by a person") expect(await save(retry, fixture.issueId, "summary", "The summary.")).toEqual(done(201));
    });

  it("finds what an old run saved beside a locked document", async () => {
    const fixture = await server.fixture({ connectionScenario: "fresh" });
    // The fixture writes its document in the run's name; here somebody else wrote it, and a person locks it.
    await server.db.update(documentRevisions).set({ createdByRunId: null }).where(eq(documentRevisions.companyId, fixture.companyId));
    const locked = await fetch(`${server.apiUrl}/api/issues/${fixture.issueId}/documents/notes/lock`, { method: "POST",
      headers: { "content-type": "application/json", cookie: await server.humanSession(fixture.userId!), origin: server.apiUrl }, body: "{}" });
    expect(locked.status).toBe(200);
    await withoutAnswer(fixture.runId, () => save(fixture.authority, fixture.issueId, "notes", "My notes."));
    await endOldRun(fixture.runId, 2 * DAY);
    const retry = await retryFrom(fixture, "another");
    const again = await save(retry, fixture.issueId, "notes", "My notes, again.");
    const keys = await server.db.select({ key: issueDocuments.key }).from(issueDocuments).where(eq(issueDocuments.issueId, fixture.issueId));
    expect({ again, keys: keys.map(row => row.key).sort() }).toEqual({ again: refused(fixture.runId), keys: ["notes", "notes-2"] });
  });

  // The server answers the repeated words with the row that is there already. So the run holds an answer that names the lost comment.
  it.each([["the same words", "all"], ["the same words", "recorded"], ["the same words with a change of the task", "all"], ["the same words with a change of the task", "recorded"],
    ["the same words, their line break written out", "all"], ["the words as they were stored, with a link that the server had rewritten", "all"],
    ["the words as they were stored, with the server's user name masked", "all"]] as const)("writes no second comment after a run that had sent the lost one again itself: %s (receipts: %s)", async (how, kept) => {
    const fixture = await server.fixture(), masked = how.endsWith("masked");
    const [task] = await server.db.select({ identifier: issues.identifier }).from(issues).where(eq(issues.id, fixture.issueId));
    await instanceSettingsService(server.db).updateGeneral({ censorUsernameInLogs: masked });
    const sent = `The gate is open.\n${how.includes("a link") ? `See https://paperclip.local/${task!.identifier!.split("-")[0]}/issues/${task!.identifier}.`
      : masked ? `See /home/${userInfo().username}/gate.` : "Go on."}`;
    await withoutAnswer(fixture.runId, () => comment(fixture.authority, fixture.issueId, sent));
    const [words] = await commentsOn(fixture.authority, fixture.issueId) as [string];
    expect(words !== sent).toBe(how.startsWith("the words as they were stored"));
    const again = how === "the same words with a change of the task" ? await call(fixture.authority, "PATCH /api/issues/{id}", { id: fixture.issueId }, { priority: "high", comment: words })
      : await comment(fixture.authority, fixture.issueId, how.endsWith("written out") ? words.replace("\n", "\\n") : words);
    expect(again).toMatchObject({ ok: true });
    expect(await commentsOn(fixture.authority, fixture.issueId)).toEqual([words]);
    await endOldRun(fixture.runId, 2 * DAY, kept);
    const retry = await retryFrom(fixture, "own");
    expect(await comment(retry, fixture.issueId, `${words} Both of you.`)).toEqual(refused(fixture.runId));
    expect(await commentsOn(retry, fixture.issueId)).toEqual([words]);
  });

  it("does not take a save the old run knows of for the lost one", async () => {
    const fixture = await server.fixture({ connectionScenario: "fresh" });
    expect(await save(fixture.authority, fixture.issueId, "report", "The report.")).toEqual(done(201));
    const { latestRevisionId } = await documentAt(fixture.authority, fixture.issueId, "report");
    await withoutAnswer(fixture.runId, () => save(fixture.authority, fixture.issueId, "report", "A better report.", latestRevisionId), "document_revisions");
    await endOldRun(fixture.runId, 2 * DAY);
    const retry = await retryFrom(fixture, "own");
    expect(await save(retry, fixture.issueId, "report", "The best report.", latestRevisionId)).toEqual(done(200));
    expect((await documentAt(retry, fixture.issueId, "report")).body).toBe("The best report.");
  });

  it.each([["all", "goes on"], ["cut off", "holds the retry back"]] as const)("tells a comment the old run knows of, and its final answer, from the lost one by their words (receipts: %s): %s", async (kept, what) => {
    const fixture = await server.fixture();
    expect(await comment(fixture.authority, fixture.issueId, "I have begun.")).toEqual(done(201));
    await withoutAnswer(fixture.runId, () => comment(fixture.authority, fixture.issueId, "Half done."), "issue_comments");
    // The server posts a run's final answer itself.
    await issueService(server.db).addComment(fixture.issueId, "My answer.", { agentId: fixture.agentId, runId: fixture.runId },
      { authorizationReason: "allow_chat_run_presentation", completionReply: true });
    expect(await call(fixture.authority, "PATCH /api/issues/{id}", { id: fixture.issueId }, { priority: "high", comment: "This is urgent." })).toMatchObject({ ok: true });
    await endOldRun(fixture.runId, 2 * DAY, kept);
    const retry = await retryFrom(fixture, "another"), goesOn = what === "goes on";
    expect(await comment(retry, fixture.issueId, "All done.")).toEqual(goesOn ? done(201) : refused(fixture.runId));
    expect(await commentsOn(retry, fixture.issueId)).toEqual([...(goesOn ? ["All done."] : []), "I have begun.", "My answer.", "This is urgent."]);
  });

  it.each(["with an explanation", "without an explanation"])("does not count a DELETE %s as an answer to the lost comment", async how => {
    const fixture = await server.fixture();
    const { authority, issueId: id, runId } = fixture;
    await withoutAnswer(runId, () => comment(authority, id, "The gate is open."));
    const [row] = await server.db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.createdByRunId, runId));
    const removed = await call(authority, "DELETE /api/issues/{id}/comments/{commentId}", { id, commentId: row!.id },
      how === "with an explanation" ? { comment: "This belongs on the other task." } : undefined);
    expect(removed).toMatchObject({ ok: true, data: { id: row!.id } });
    await endOldRun(runId, 2 * DAY, "all");
    const retry = await retryFrom(fixture, "own");
    expect(await comment(retry, id, "The gate is open.")).toEqual(refused(runId));
  });

  /** The write and its activity committed. Leave the one call as it stood when the server stopped before recording the answer. */
  async function loseAnswer({ companyId, runId, issueId }: Fixture, action: string) {
    const scope = and(eq(activityLog.companyId, companyId), eq(activityLog.runId, runId));
    const [entry] = await server.db.select({ id: activityLog.id }).from(activityLog).where(and(scope,
      eq(activityLog.entityId, issueId), eq(activityLog.action, action)));
    expect(entry).toBeDefined();
    const where = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
    const [run] = await server.db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(where);
    const receipts = Object.entries(run!.result!.apiToolReceipts as Record<string, Result>);
    expect(receipts).toHaveLength(1);
    const [key, { result: _answer, encryptedResult: _encrypted, ...receipt }] = receipts[0]!;
    await server.db.update(heartbeatRuns).set({ resultJson: { ...run!.result, apiToolReceipts: { [key]: { ...receipt, state: "pending" } } } }).where(where);
    await server.db.delete(activityLog).where(and(scope, sql`${activityLog.action} in ('runner.api_called', 'runner.api_completed')`));
  }

  it.each(["report", "notes"])("keeps the hold when the save of %s is in the task history but the document and the deletion entry are absent", async key => {
    const fixture = await server.fixture({ connectionScenario: "fresh" });
    const { authority, issueId: id, runId } = fixture;
    const revision = key === "notes" ? (await documentAt(authority, id, key)).latestRevisionId : undefined;
    expect(await save(authority, id, key, "The report.", revision)).toEqual(done(revision ? 200 : 201));
    await loseAnswer(fixture, revision ? "issue.document_updated" : "issue.document_created");
    // The delete route commits through the service first. Stop there, before it records the deletion in the task history.
    expect(await documentService(server.db).deleteIssueDocument(id, key)).toMatchObject({ key });
    expect(await server.db.select().from(issueDocuments).where(and(eq(issueDocuments.issueId, id), eq(issueDocuments.key, key)))).toHaveLength(0);
    expect(await server.db.select().from(activityLog).where(and(eq(activityLog.entityId, id), eq(activityLog.action, "issue.document_deleted")))).toHaveLength(0);
    await endOldRun(runId, 2 * DAY, "all");
    const retry = await retryFrom(fixture, "own");
    expect(await save(retry, id, key, "The report.")).toEqual(refused(runId));
  });

  it("keeps the hold when the comment is in the task history but was removed from the queue", async () => {
    const fixture = await server.fixture();
    const { companyId, agentId, authority, issueId: id, runId } = fixture;
    const posted = await comment(authority, id, "The gate is open.");
    expect(posted).toEqual(done(201));
    const commentId = posted.data.id as string;
    await loseAnswer(fixture, "issue.comment_added");
    await server.db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", reason: "issue_execution_deferred",
      status: "deferred_issue_execution", payload: { issueId: id, commentId, _paperclipWakeContext: { wakeCommentIds: [commentId] } } });
    expect(await call(authority, "DELETE /api/issues/{id}/comments/{commentId}", { id, commentId })).toMatchObject({ ok: true });
    expect(await server.db.select().from(issueComments).where(eq(issueComments.id, commentId))).toHaveLength(0);
    await endOldRun(runId, 2 * DAY, "all");
    const retry = await retryFrom(fixture, "own");
    expect(await comment(retry, id, "The gate is open.")).toEqual(refused(runId));
  });

  it("counts a lost comment that the run's final answer repeats word for word", async () => {
    const fixture = await server.fixture();
    await withoutAnswer(fixture.runId, () => comment(fixture.authority, fixture.issueId, "All done."));
    await issueService(server.db).addComment(fixture.issueId, "All done.", { agentId: fixture.agentId, runId: fixture.runId },
      { authorizationReason: "allow_chat_run_presentation", completionReply: true });
    await endOldRun(fixture.runId, 2 * DAY);
    const retry = await retryFrom(fixture, "another");
    expect(await comment(retry, fixture.issueId, "All done.")).toEqual(refused(fixture.runId));
    expect(await commentsOn(retry, fixture.issueId)).toEqual(["All done."]);
  });
});
