import { and, asc, eq, sql } from "drizzle-orm";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { chatActions, chatGitHubReviews, heartbeatRuns } from "@paperclipai/db";
// Opt-in private physical candidate; normal CI uses the staged pinned package.
vi.mock("@chat-adapter/telegram", async (importOriginal) => {
  const candidate = process.env.PAPERCLIP_TELEGRAM_STOP_ADAPTER_MODULE;
  return candidate ? import(/* @vite-ignore */ candidate) : importOriginal();
});
import { githubResponseCommentService } from "../../services/chat-github-response-comments.js";
import { type TestDb, describeEmbeddedPostgres, makeThread, makeMessage } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// How a GitHub request's response settles when a status notice, a newer
// request, a later run of the same request and a check-only review meet.
describeEmbeddedPostgres("chat channels: github review status settlement", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);
  const { chatWakeContext, deliverMessage } = h;
  const { toolReplyFixture, publicationRetryFixture } = rev;
  const noReply = { status: "succeeded" as const, nativePhase: "committed", resultJson: {
    presentationDecision: { schema: "paperclip.run_presentation_decision.v1", chosenSource: "none", commentAction: "none" } } };
  const ENDED = "ended without publishing a final response";
  const STOPPED = "stopped before completing";
  const HANDLED = "This request has been handled. See the Paperclip Review check";
  const responseRows = (endpointId: string) => db.select().from(chatActions).where(and(eq(chatActions.endpointId, endpointId),
    eq(chatActions.kind, "github_response_comment"))).orderBy(asc(chatActions.createdAt));

  it("settles an older request once when a later run of it ends after a newer request arrived", async () => {
    const f = await toolReplyFixture("github:paperclipai/paperclip:418");
    const thread = makeThread({ channelId: "paperclipai/paperclip", id: f.conversation.externalThreadId }).thread;
    const responses = githubResponseCommentService(db, f.providerFetch);
    await responses.processPending();
    // A newer request arrives on the same pull request while the first one's run works.
    await deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github", thread,
      trigger: "mention", message: makeMessage({ id: "41802", text: "Review again", userId: "42", userName: "octocat", mentioned: true }) });
    await responses.processPending();
    // The first request's run ends without a reply: its response settles.
    await db.update(heartbeatRuns).set(noReply).where(eq(heartbeatRuns.id, f.run.id));
    await responses.processPending();
    const [first] = await responseRows(f.endpoint.id);
    expect(first.result).toMatchObject({ final: true });
    // A later run of the same request also ends without a reply.
    const [later] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
      status: "running", runtimeMode: "native", contextSnapshot: await chatWakeContext({
        endpointId: f.endpoint.id, issueId: f.conversation.issueId, provider: "github", providerMessageId: "41801",
      }) }).returning();
    await db.update(heartbeatRuns).set(noReply).where(eq(heartbeatRuns.id, later.id));
    const writes = f.responseWrites.length;
    const selected: number[] = [];
    for (let sweep = 0; sweep < 4; sweep++) selected.push(await responses.processTerminalResponses());
    const [after] = await responseRows(f.endpoint.id);
    // Settled or parked once: the sweep may revisit the request for the later
    // run, but never again, and it writes nothing to GitHub on the way.
    expect({ selected, writes: f.responseWrites.length, result: after.result }).toMatchObject({
      selected: [expect.any(Number), 0, 0, 0], writes, result: { final: true } });
    expect(selected[0]).toBeLessThanOrEqual(1);
    expect([...f.responseComments.values()].map(comment => comment.body).join("\n")).not.toContain(ENDED);
  });

  it("settles an already-final status notice once when a later run of its request ends after a newer request arrived", async () => {
    const f = await toolReplyFixture("github:paperclipai/paperclip:418");
    const responses = githubResponseCommentService(db, f.providerFetch);
    await responses.processPending();
    // The first request's run stops and its response becomes a final status notice.
    await db.update(heartbeatRuns).set({ status: "failed", updatedAt: new Date(Date.now() - 60_000) })
      .where(eq(heartbeatRuns.id, f.run.id));
    await responses.failRun({ companyId: f.companyId, endpointId: f.endpoint.id, issueId: f.conversation.issueId!,
      runId: f.run.id, body: "This turn stopped before completing. See the Paperclip task for details." });
    const [notice] = await responseRows(f.endpoint.id);
    expect(notice.result).toMatchObject({ final: true });
    expect(notice.result?.statusNotice).not.toBe(false);
    // A newer request arrives on the same pull request.
    const thread = makeThread({ channelId: "paperclipai/paperclip", id: f.conversation.externalThreadId }).thread;
    await deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github", thread,
      trigger: "mention", message: makeMessage({ id: "41802", text: "Review again", userId: "42", userName: "octocat", mentioned: true }) });
    await responses.processPending();
    // A later run of the first request, started after the notice's version, ends without a reply.
    const startedAt = new Date(Math.max(Date.now(), Date.parse(String(notice.result?.versionAt)) + 1));
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
      createdAt: startedAt, updatedAt: new Date(startedAt.getTime() + 200), status: "failed", runtimeMode: "native",
      contextSnapshot: await chatWakeContext({ endpointId: f.endpoint.id, issueId: f.conversation.issueId,
        provider: "github", providerMessageId: "41801" }) });
    const writes = f.responseWrites.length;
    const selected: number[] = [];
    for (let sweep = 0; sweep < 4; sweep++) selected.push(await responses.processTerminalResponses());
    const after = (await responseRows(f.endpoint.id)).find(row => row.id === notice.id)!;
    expect({ selected, writes: f.responseWrites.length, result: after.result }).toMatchObject({
      selected: [expect.any(Number), 0, 0, 0], writes,
      result: { final: true, code: "status_superseded", statusNotice: false } });
    expect(selected[0]).toBeLessThanOrEqual(1);
  });

  async function checkOnlyFixture() {
    const f = await publicationRetryFixture();
    // Summary and inline findings are off: the review publishes only its check.
    const config = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, { expectedRevision: config.revision, configuration: {
      ...config.configuration, defaults: { ...config.configuration.defaults, publishSummary: false, publishInline: false } } },
      "owner-user");
    const [review] = await db.update(chatGitHubReviews).set({
      policySnapshot: sql`${chatGitHubReviews.policySnapshot} || '{"publishSummary":false,"publishInline":false}'::jsonb`,
    }).where(eq(chatGitHubReviews.endpointId, f.endpoint.id)).returning();
    expect(review.policySnapshot).toMatchObject({ publishSummary: false, publishInline: false });
    await f.service.execute(f.session, "submit_review", f.assessment, "check-only");
    expect(f.writes.filter(write => write.path.includes("/check-runs")).length).toBeGreaterThan(0);
    expect(f.writes.filter(write => write.path.endsWith("/pulls/418/comments"))).toEqual([]);
    expect([...f.responseComments.values()].map(comment => comment.body).join("\n")).not.toContain("Advisory review");
    expect((await f.action())?.result).toMatchObject({ checkUrl: expect.any(String) });
    await db.update(heartbeatRuns).set(noReply).where(eq(heartbeatRuns.id, f.run.id));
    const failure = { companyId: f.companyId, endpointId: f.endpoint.id, issueId: f.conversation.issueId!, runId: f.run.id,
      body: "This turn ended without publishing a final response. See the Paperclip task for details." };
    return { ...f, failure };
  }

  it.each(["failRun first", "terminal sweep first", "both at once"] as const)(
    "never turns a check-only review into a failure notice: %s", async order => {
    const f = await checkOnlyFixture();
    const sweep = githubResponseCommentService(db, f.providerFetch);
    const fail = githubResponseCommentService(db, f.providerFetch);
    const outcomes: string[] = [];
    const record = async (name: string, work: Promise<unknown>) => {
      try { await work; outcomes.push(`${name}:ok`); }
      catch (error) { outcomes.push(`${name}:${(error as { status?: number }).status ?? "error"} ${(error as Error).message}`); }
    };
    if (order === "failRun first") {
      await record("failRun", fail.failRun(f.failure));
      await record("sweep", sweep.processPending());
    } else if (order === "terminal sweep first") {
      await record("sweep", sweep.processPending());
      await record("failRun", fail.failRun(f.failure));
    } else {
      await Promise.all([record("failRun", fail.failRun(f.failure)), record("sweep", sweep.processPending())]);
    }
    for (let pass = 0; pass < 3; pass++) await sweep.processPending();
    const bodies = [...f.responseComments.values()].map(comment => comment.body);
    const [response] = await responseRows(f.endpoint.id);
    // Reported, not asserted to a count: whether deferral leaves zero or one
    // final "handled" comment for a check-only review.
    console.info(`[check-only ${order}] outcomes=${outcomes.join(",")} comments=${bodies.length} handled=${
      bodies.filter(body => body.includes(HANDLED)).length} result=${JSON.stringify({
      status: response.status, code: response.result?.code, final: response.result?.final, id: response.result?.id ?? null })} bodies=${
      JSON.stringify(bodies.map(body => body.slice(0, 160)))}`);
    expect(bodies.join("\n")).not.toContain(ENDED);
    expect(bodies.join("\n")).not.toContain(STOPPED);
    expect(bodies.filter(body => body.includes(HANDLED)).length).toBeLessThanOrEqual(1);
    expect(response.result).toMatchObject({ final: true });
    const writes = f.responseWrites.length;
    await sweep.processPending();
    expect(f.responseWrites).toHaveLength(writes);
  });
});
