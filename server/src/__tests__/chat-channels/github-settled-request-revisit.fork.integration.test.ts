import { and, eq, ne, sql } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { chatActions, heartbeatRuns, issues } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { githubResponseCommentService } from "../../services/chat-github-response-comments.js";
import { describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

type Coordinator = ReturnType<typeof createDeliveryWorkCoordinator>;
type Task = Parameters<Coordinator["register"]>[1];

describeEmbeddedPostgres("a settled GitHub request that a later run takes up again", () => {
  const h = createChatChannelHarness();
  const reviews = createGitHubReviewHarness(h, createGitHubHarness(h));

  /** One pull request whose first request a status notice settled. */
  async function settledRequest() {
    const db = h.db;
    const f = await reviews.toolReplyFixture("github:paperclipai/paperclip:418");
    const { companyId, assignedAgentId: agentId } = f;
    const issueId = f.conversation.issueId!, endpointId = f.endpoint.id;
    await db.update(heartbeatRuns).set({ status: "failed", updatedAt: new Date() }).where(eq(heartbeatRuns.id, f.run.id));
    const responses = githubResponseCommentService(db, f.providerFetch);
    const readAll = () => db.select().from(chatActions).where(and(eq(chatActions.endpointId, endpointId),
      eq(chatActions.kind, "github_response_comment"))).orderBy(chatActions.createdAt);
    const [staged] = await readAll();
    await responses.tryAcknowledge(staged!.deliveryId!);
    const read = async (id = staged!.id) => (await readAll()).find(row => row.id === id)!;
    const settled = await read();
    expect(settled).toMatchObject({ status: "processed", result: { final: true, statusNotice: true, versionAt: expect.any(String) } });

    // The worker reads every company's requests: leave it this pull request only.
    await db.update(chatActions).set({ status: "cancelled" }).where(ne(chatActions.endpointId, endpointId));
    // The registered worker, one pass at a time: the clock moves on by the
    // least time between two passes, and every pass reads the requests again.
    vi.useFakeTimers({ toFake: ["Date"] });
    let task!: Task;
    const worker = responses.registerTerminalResponseWork({ register: (_queue: string, value: Task) => {
      task = value;
      return { ready: Promise.resolve(), wake() {}, reschedule() {}, stop: async () => {} };
    } } as unknown as Coordinator, () => true);
    let leases = 0, statements = 0;
    db.$client.options.debug = (_connection, query) => {
      statements++;
      if (query.startsWith('insert into "chat_endpoint_leases"')) leases++;
    };
    onTestFinished(() => { vi.useRealTimers(); db.$client.options.debug = false; });
    /** What each pass cost, and the first request's row after it. */
    const passes = async (count: number) => {
      const seen: Array<{ leases: number; statements: number; row: typeof settled }> = [];
      for (let pass = 0; pass < count; pass++) {
        leases = statements = 0;
        vi.setSystemTime(Date.now() + 1_001);
        worker.invalidate(JSON.stringify({ companyId, endpointId }));
        await task.run(new AbortController().signal);
        const cost = { leases, statements };
        seen.push({ ...cost, row: await read() });
      }
      return seen;
    };
    /** A run that woke for the message, created `after` ms after the first request was settled. */
    const runFor = async (providerMessageId: string, after: number, status: "failed" | "queued" = "failed", createdAt?: string) => {
      const at = new Date(Date.parse(String(settled.result!.versionAt)) + after);
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status, runtimeMode: "native", createdAt: at, updatedAt: at,
        contextSnapshot: await h.chatWakeContext({ endpointId, issueId, provider: "github", providerMessageId }) }).returning();
      if (createdAt) await db.update(heartbeatRuns).set({ createdAt: sql`${createdAt}::timestamptz` }).where(eq(heartbeatRuns.id, run!.id));
      return run!;
    };
    /** A newer request on the same pull request, acknowledged as usual. */
    const newerRequest = async () => {
      const thread = makeThread({ channelId: "paperclipai/paperclip", id: f.conversation.externalThreadId }).thread;
      await h.deliverMessage({ callbacks: f.callbacks, endpointId, provider: "github", thread, trigger: "mention",
        message: makeMessage({ id: "41802", text: "Review again", userId: "42", userName: "octocat", mentioned: true }) });
      const newer = (await readAll()).find(row => row.id !== staged!.id)!;
      await responses.tryAcknowledge(newer.deliveryId!);
      return newer;
    };
    return { ...f, db, issueId, settled, read, passes, runFor, newerRequest, responses };
  }
  const leases = (seen: Array<{ leases: number }>) => seen.map(pass => pass.leases);

  it("is parked once when a newer request has overtaken it, and is due once more for a still later run", async () => {
    const f = await settledRequest();
    const later = await f.runFor("41801", 10);
    const newer = await f.newerRequest();
    const comments = structuredClone([...f.responseComments.values()]);
    const seen = await f.passes(5);
    console.info("statements a pass, overtaken request:", seen.map(pass => pass.statements).join(" "));
    expect.soft(leases(seen)).toEqual([1, 0, 0, 0, 0]);
    // Only the parked run is new on the row, and nothing is written on GitHub.
    expect(seen[0]!.row).toMatchObject({ status: "processed", result: { ...f.settled.result, revisitParkedAt: later.createdAt.toISOString() } });
    expect(seen[4]!.row).toEqual(seen[0]!.row);
    expect([...f.responseComments.values()]).toEqual(comments);

    await f.runFor("41801", 20);
    expect(leases(await f.passes(3))).toEqual([1, 0, 0]);

    // The newer request still gets its own answer.
    await f.runFor("41802", 60_000);
    expect(leases(await f.passes(3))).toEqual([1, 0, 0]);
    expect((await f.read(newer.id)).result).toMatchObject({ final: true, statusNotice: true });
  });

  it("is still settled as superseded when it was not final", async () => {
    const f = await settledRequest();
    await f.db.update(chatActions).set({ result: { code: "deferred_until_result", final: false, versionAt: f.settled.result!.versionAt } })
      .where(eq(chatActions.id, f.settled.id));
    await f.newerRequest();
    const seen = await f.passes(3);
    expect(leases(seen)).toEqual([1, 0, 0]);
    expect(seen[0]!.row).toMatchObject({ status: "processed", result: { final: true, code: "status_superseded" } });
  });

  it("is parked once when its later run has already replied and the request has no comment of its own", async () => {
    const f = await settledRequest();
    // No comment on GitHub carries this request's marker, and the row names none.
    f.responseComments.clear();
    const { id: _id, url: _url, ...withoutComment } = f.settled.result!;
    await f.db.update(chatActions).set({ result: withoutComment }).where(eq(chatActions.id, f.settled.id));
    const later = await f.runFor("41801", 10);
    await f.db.insert(chatActions).values({ companyId: f.companyId, endpointId: f.endpoint.id, conversationId: f.conversation.id,
      kind: "github_review_publication", providerActionId: `github_publication:${later.id}`, status: "processed",
      payload: { operation: "comment", session: { ...f.session, runId: later.id } },
      result: { id: "900001", url: "https://github.com/paperclipai/paperclip/pull/418#issuecomment-" + "900001" } });
    const writes = f.responseWrites.length;
    const seen = await f.passes(5);
    expect(leases(seen)).toEqual([1, 0, 0, 0, 0]);
    expect(seen[0]!.row.result).toEqual({ ...withoutComment, revisitParkedAt: later.createdAt.toISOString() });
    expect(f.responseWrites).toHaveLength(writes);
  });

  it("waits without a lease while its later run is queued on a blocked task", async () => {
    const f = await settledRequest();
    await f.db.update(issues).set({ status: "blocked" }).where(eq(issues.id, f.issueId));
    const later = await f.runFor("41801", 10, "queued");
    const seen = await f.passes(5);
    console.info("statements a pass, queued on a blocked task:", seen.map(pass => pass.statements).join(" "));
    expect.soft(leases(seen)).toEqual([0, 0, 0, 0, 0]);
    // The run's end is reported as before.
    await f.db.update(heartbeatRuns).set({ status: "failed", updatedAt: new Date() }).where(eq(heartbeatRuns.id, later.id));
    const ended = await f.passes(3);
    expect(leases(ended)).toEqual([1, 0, 0]);
    expect(Date.parse(String(ended[0]!.row.result!.versionAt))).toBeGreaterThan(Date.parse(String(f.settled.result!.versionAt)));
  });

  it.each(["replies", "ends without a reply"])("is settled anew, once, when its queued run works after the block and %s", async how => {
    const f = await settledRequest();
    await f.db.update(issues).set({ status: "blocked" }).where(eq(issues.id, f.issueId));
    const later = await f.runFor("41801", 10, "queued");
    const blocked = await f.passes(5);
    expect.soft(leases(blocked)).toEqual([0, 0, 0, 0, 0]);
    // Nothing is marked for a run that has not ended: its reply is still owed.
    expect(blocked[4]!.row).toEqual(f.settled);

    await f.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    await f.db.update(heartbeatRuns).set({ status: "running", updatedAt: new Date() }).where(eq(heartbeatRuns.id, later.id));
    expect(leases(await f.passes(2))).toEqual([0, 0]);
    if (how === "replies") await githubChatReviewService(f.db, f.providerFetch).execute({ ...f.session, runId: later.id },
      "comment", { body: "The build is fixed.", idempotencyKey: "later-reply" });
    const writes = f.responseWrites.length;
    await f.db.update(heartbeatRuns).set({ status: "succeeded", nativePhase: "committed", updatedAt: new Date(), resultJson: {
      presentationDecision: { schema: "paperclip.run_presentation_decision.v1", chosenSource: "none", commentAction: "none" } } })
      .where(eq(heartbeatRuns.id, later.id));
    const ended = await f.passes(5);
    const row = ended[4]!.row, comments = [...f.responseComments.values()];
    expect(comments).toHaveLength(1);
    expect(Date.parse(String(row.result!.versionAt))).toBeGreaterThan(Date.parse(String(f.settled.result!.versionAt)));
    if (how === "replies") {
      // The reply reached the request when it was published; the run's end adds nothing.
      expect(comments[0]!.body).toContain("The build is fixed.");
      expect(row.result).toMatchObject({ final: true, statusNotice: false });
      expect(f.responseWrites).toHaveLength(writes);
      expect(leases(ended)).toEqual([0, 0, 0, 0, 0]);
    } else {
      expect(comments[0]!.body).toContain("ended without publishing a final response");
      expect(f.responseWrites).toHaveLength(writes + 1);
      expect(leases(ended)).toEqual([1, 0, 0, 0, 0]);
    }
  });

  it("is not taken up for a run created within the millisecond of its settlement", async () => {
    const f = await settledRequest();
    const versionAt = String(f.settled.result!.versionAt);
    await f.runFor("41801", 0, "failed", versionAt.replace("Z", "456Z"));
    expect(leases(await f.passes(5))).toEqual([0, 0, 0, 0, 0]);
  });
});
