import { and, eq, sql } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import { chatActions, chatGitHubReviews, heartbeatRuns } from "@paperclipai/db";
import {
  GITHUB_REVIEW_WRITER_RETURN_KIND,
  readReturnOrder,
} from "../../services/chat-github-reviews.js";
import { type TestDb, describeEmbeddedPostgres, makeThread, makeMessage } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

// A PR's assessments are ordered by publication, not by submission.
// Real reviewer tool calls through the service, real Postgres, GitHub at its
// HTTP boundary.
//
// FIXTURE: the writer-return row is inserted directly, in the shape the return
// ledger stages it (one row per processed assessment, payload.reviewId,
// result.state), until the ledger stages real rows in the processed commit.
describeEmbeddedPostgres("chat channels: github review publication order", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const { publicationRetryFixture } = createGitHubReviewHarness(h, gh);
  type Fixture = Awaited<ReturnType<typeof publicationRetryFixture>>;
  type Session = Fixture["session"];

  async function fixture() {
    const f = await publicationRetryFixture();
    let checkOutage = false;
    let head = f.head;
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      if (url.endsWith("/pulls/418") && (init?.method ?? "GET") === "GET")
        return Response.json({ number: 418, state: "open", draft: false, head: { sha: head },
          base: { sha: "a".repeat(40), ref: "master" }, user: { id: 42, login: "octocat", type: "User" }, labels: [] });
      if (checkOutage && url.includes("/check-runs") && init?.method)
        return Response.json({ message: "check service unavailable" }, { status: 503 });
      return f.provider(input, init);
    });
    let message = 41810;
    return {
      ...f,
      setCheckOutage: (value: boolean) => { checkOutage = value; },
      setHead: (value: string) => { head = value; },
      // A later mention starts a later reviewer run on the same task and PR.
      async laterRun(): Promise<Session> {
        const id = String(message++);
        const thread = makeThread({ channelId: "paperclipai/paperclip", id: f.conversation.externalThreadId }).thread;
        await h.deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github", thread, trigger: "mention",
          message: makeMessage({ id, text: "Review again", userId: "42", userName: "octocat", mentioned: true }) });
        const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
          status: "running", runtimeMode: "native", contextSnapshot: await h.chatWakeContext({
            endpointId: f.endpoint.id, issueId: f.conversation.issueId, provider: "github", providerMessageId: id,
          }) }).returning();
        return { ...f.session, runId: run.id };
      },
      begin: (session: Session) => f.service.execute(session, "begin_review", { reviewedCommit: f.head }),
      submit: (session: Session, summary: string) => f.service.execute(session, "submit_review",
        { ...f.assessment, summary }, `submit-${session.runId}`),
    };
  }

  const reviewOf = async (runId: string) =>
    (await db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.runId, runId)))[0];
  const publicationOf = async (reviewId: string) =>
    (await db.select().from(chatActions).where(and(eq(chatActions.kind, "github_review_publication"),
      sql`${chatActions.payload}->>'reviewId' = ${reviewId}`)))[0];
  async function stageReturn(f: Fixture, runId: string) {
    const review = await reviewOf(runId);
    const publication = await publicationOf(review.id);
    const [row] = await db.insert(chatActions).values({ companyId: f.companyId, endpointId: f.endpoint.id,
      kind: GITHUB_REVIEW_WRITER_RETURN_KIND, providerActionId: `github_review_writer_return:${publication.id}`,
      payload: { reviewId: review.id, assessmentActionId: publication.id }, status: "received",
      result: { state: "received" } }).returning();
    return row.id;
  }
  const setReturnState = (returnId: string, state: string) =>
    db.update(chatActions).set({ result: { state } }).where(eq(chatActions.id, returnId));
  const order = (returnId: string) => db.transaction(tx => readReturnOrder(tx, returnId));
  // Stands in for the publication backoff elapsing; the retry itself is the product's.
  async function retryNow(f: Fixture, runId: string) {
    const publication = await publicationOf((await reviewOf(runId)).id);
    await db.update(chatActions).set({ result: sql`${chatActions.result} || ${JSON.stringify({ retryAt: new Date(0).toISOString() })}::jsonb` })
      .where(eq(chatActions.id, publication.id));
    await f.service.processPending();
  }

  // Cases with a check outage wait out the product's own inline publication
  // retries (GITHUB_INLINE_MAX_ATTEMPTS with backoff) inside submit_review.
  const outage = { timeout: 120_000 };

  describe("publication_sequence", () => {
    it("is stamped only when publication is processed, once, in publication order", outage, async () => {
      const f = await fixture();
      await f.begin(f.session);
      f.setCheckOutage(true);
      expect(await f.submit(f.session, "First assessment")).toMatchObject({ status: "failed" });
      const stored = await reviewOf(f.session.runId);
      expect(stored.assessment).not.toBeNull();
      expect(stored.publicationSequence).toBeNull();
      expect(await publicationOf(stored.id)).toMatchObject({ status: "failed", result: expect.objectContaining({ retryable: true }) });
      // An identical resubmit is the idempotent path and changes no order.
      await f.submit(f.session, "First assessment");
      expect((await reviewOf(f.session.runId)).publicationSequence).toBeNull();

      f.setCheckOutage(false);
      await retryNow(f, f.session.runId);
      expect(await publicationOf(stored.id)).toMatchObject({ status: "processed" });
      expect((await reviewOf(f.session.runId)).publicationSequence).toBe(1);
      await f.service.processPending();
      expect((await reviewOf(f.session.runId)).publicationSequence).toBe(1);

      const second = await f.laterRun();
      await f.begin(second);
      expect(await f.submit(second, "Second assessment")).toMatchObject({ status: "processed" });
      expect((await reviewOf(second.runId)).publicationSequence).toBe(2);
    });

    it("is never stamped for an assessment whose publication is cancelled", outage, async () => {
      const f = await fixture();
      await f.begin(f.session);
      f.setCheckOutage(true);
      expect(await f.submit(f.session, "Assessment of a head that moves")).toMatchObject({ status: "failed" });
      f.setCheckOutage(false);
      f.setHead("c".repeat(40));
      await retryNow(f, f.session.runId);
      const review = await reviewOf(f.session.runId);
      expect(await publicationOf(review.id)).toMatchObject({ status: "cancelled", result: expect.objectContaining({ code: "stale_head" }) });
      expect(review.publicationSequence).toBeNull();
    });
  });

  describe("readReturnOrder", () => {
    it("supersedes an undelivered return and retires a delivered one, from the higher sequence alone", async () => {
      const f = await fixture();
      await f.begin(f.session);
      await f.submit(f.session, "Older failure");
      const older = await stageReturn(f, f.session.runId);
      expect(await order(older)).toMatchObject({ decision: "current", sequence: 1 });

      const newer = await f.laterRun();
      await f.begin(newer);
      await f.submit(newer, "Newer failure");
      const newerReview = await reviewOf(newer.runId);
      expect(await order(older)).toMatchObject({ decision: "superseded", byReviewId: newerReview.id, bySequence: 2 });
      expect(await order(await stageReturn(f, newer.runId))).toMatchObject({ decision: "current", sequence: 2 });

      // A delivered row is terminal and has no later gate; retirement is read, not written.
      await setReturnState(older, "delivered_full");
      expect(await order(older)).toMatchObject({ decision: "retired_by", byReviewId: newerReview.id, bySequence: 2 });
      expect(await db.transaction(tx => readReturnOrder(tx, older, { lock: "none" })))
        .toMatchObject({ decision: "retired_by", byReviewId: newerReview.id });
    });

    it("an older run that submits last is cancelled by publication and never counts", async () => {
      const f = await fixture();
      await f.begin(f.session);
      const newer = await f.laterRun();
      await f.begin(newer);
      await f.submit(newer, "Published failure");
      const published = await stageReturn(f, newer.runId);

      expect(await f.submit(f.session, "Older run, submitted last")).toMatchObject({ status: "cancelled" });
      const older = await reviewOf(f.session.runId);
      expect(older.assessment).not.toBeNull();
      expect(older.publicationSequence).toBeNull();
      expect(await order(published)).toMatchObject({
        decision: "current", sequence: 1,
        peers: [{ reviewId: older.id, sequence: null, settlement: "void" }],
      });
    });

    it.each(["processed", "cancelled"] as const)("a newer stored assessment still unsettled holds the return, then ends %s", outage, async ending => {
      const f = await fixture();
      await f.begin(f.session);
      await f.submit(f.session, "Published failure");
      const held = await stageReturn(f, f.session.runId);

      const newer = await f.laterRun();
      await f.begin(newer);
      f.setCheckOutage(true);
      expect(await f.submit(newer, "Newer, not yet published")).toMatchObject({ status: "failed" });
      const pending = await reviewOf(newer.runId);
      expect(await order(held)).toMatchObject({ decision: "unsettled", pendingReviewIds: [pending.id] });

      f.setCheckOutage(false);
      if (ending === "cancelled") f.setHead("c".repeat(40));
      await retryNow(f, newer.runId);
      expect(await publicationOf(pending.id)).toMatchObject({ status: ending });
      expect(await order(held)).toMatchObject(ending === "processed"
        ? { decision: "superseded", byReviewId: pending.id, bySequence: 2 }
        : { decision: "current", peers: [{ reviewId: pending.id, settlement: "void" }] });
    });

    it("holds a concurrent submission on the PR until the reading transaction ends", async () => {
      const f = await fixture();
      await f.begin(f.session);
      await f.submit(f.session, "Published failure");
      const held = await stageReturn(f, f.session.runId);
      const newer = await f.laterRun();
      await f.begin(newer);

      let release!: () => void;
      const released = new Promise<void>(resolve => { release = resolve; });
      let readInGate!: () => void;
      const read = new Promise<void>(resolve => { readInGate = resolve; });
      const gate = db.transaction(async tx => {
        const result = await readReturnOrder(tx, held);
        readInGate();
        await released;
        return result;
      });
      await read;
      const submission = f.submit(newer, "Submitted during the gate");
      await expect.poll(async () => (await db.execute(sql`select count(*)::int as waiting from pg_locks
        where locktype = 'advisory' and not granted`))[0]?.waiting, { timeout: 10_000 }).toBe(1);
      // Upstream's correction flow (#24656) creates a correcting run's review row only with its staged
      // assessment, so while held there is either no row or a row with no assessment.
      expect((await reviewOf(newer.runId))?.assessment ?? null).toBeNull();
      release();
      expect(await gate).toMatchObject({ decision: "current" });
      expect(await submission).toMatchObject({ status: "processed" });
      expect(await order(held)).toMatchObject({ decision: "superseded", bySequence: 2 });
    });
  });
});
