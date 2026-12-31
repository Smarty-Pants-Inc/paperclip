import { and, asc, eq, sql } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import { chatActions, chatGitHubReviews, heartbeatRuns } from "@paperclipai/db";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { type TestDb, describeEmbeddedPostgres, makeThread, makeMessage } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

type CheckRun = {
  id: number;
  name: string;
  status: string;
  conclusion?: string;
  external_id: string;
  app: { id: number };
  html_url: string;
  output?: { title: string; summary: string };
};

describeEmbeddedPostgres("chat channels: a repeated review of the same head", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const { publicationRetryFixture } = createGitHubReviewHarness(h, createGitHubHarness(h));

  /**
   * The shared fixture's fake GitHub answers every check write with one run.
   * This one keeps each run, with its status, and lists them as GitHub does.
   */
  async function repeatFixture(unavailablePage?: number) {
    const f = await publicationRetryFixture();
    const checks: CheckRun[] = [];
    const reads: [string | null, number][] = [];
    const writes: string[] = [];
    const appId = Number(f.endpoint.botExternalId);
    const provider = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(String(input));
      if (!url.pathname.includes("/check-runs")) return f.provider(input, init);
      const method = init?.method ?? "GET";
      if (method === "GET") {
        const name = url.searchParams.get("check_name");
        const page = Number(url.searchParams.get("page") ?? 1);
        reads.push([name, page]);
        if (page === unavailablePage)
          return Response.json({ message: "outage" }, { status: 503, headers: { "retry-after": "3600" } });
        const named = checks.filter((check) => !name || check.name === name);
        // GitHub's default, filter=latest, returns only the newest run of each name.
        const listed = url.searchParams.get("filter") === "all" ? named
          : named.filter((check) => !named.some((other) => other.name === check.name && other.id > check.id));
        // GitHub answers one page at a time.
        const size = Number(url.searchParams.get("per_page") ?? 30);
        const start = (page - 1) * size;
        return Response.json({ total_count: listed.length, check_runs: listed.slice(start, start + size) });
      }
      writes.push(method);
      const body = JSON.parse(String(init!.body));
      if (method === "POST") {
        const id = 419 + checks.length;
        checks.push({ ...body, id, app: { id: appId }, html_url: `https://github.com/checks/${id}` });
        return Response.json(checks.at(-1));
      }
      const check = checks.find((item) => url.pathname.endsWith(`/check-runs/${item.id}`));
      if (!check) return Response.json({ message: "Not Found" }, { status: 404 });
      Object.assign(check, body);
      return Response.json(check);
    };
    f.setSupplementalProviderFetch(provider);
    function addCompleted(count: number, name: (id: number) => string) {
      for (let id = 1000; id < 1000 + count; id++)
        checks.push({ id, name: name(id), status: "completed", conclusion: "success", external_id: "",
          app: { id: 1 }, html_url: `https://github.com/checks/${id}` });
    }
    return { ...f, provider, checks, reads, writes, addCompleted };
  }

  /** The same head is assessed once more, by a later run that a new mention started. */
  async function assessAgain(f: Awaited<ReturnType<typeof repeatFixture>>) {
    await db.update(heartbeatRuns).set({ status: "succeeded" })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.run.id)));
    await h.deliverMessage({
      callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github",
      thread: makeThread({ channelId: "paperclipai/paperclip", id: "github:paperclipai/paperclip:418" }).thread,
      trigger: "mention",
      message: makeMessage({ id: "41805", text: `@${f.endpoint.botUsername} please review again`,
        userId: "42", userName: "octocat", mentioned: true }),
    });
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.assignedAgentId, status: "running", runtimeMode: "native",
      contextSnapshot: await h.chatWakeContext({ endpointId: f.endpoint.id, issueId: f.conversation.issueId,
        provider: "github", providerMessageId: "41805" }),
    }).returning();
    return { ...f.session, runId: run.id };
  }

  const publications = (f: Awaited<ReturnType<typeof repeatFixture>>) => db.select().from(chatActions).where(and(
    eq(chatActions.companyId, f.companyId), eq(chatActions.endpointId, f.endpoint.id),
    eq(chatActions.kind, "github_review_publication"))).orderBy(asc(chatActions.createdAt));

  /**
   * The next check write lands and its reply is lost. With `down`, GitHub then
   * stays away long enough that the submitting call ends with the retry owed.
   */
  function loseNextCheckReply(f: Awaited<ReturnType<typeof repeatFixture>>, method: "POST" | "PATCH", down: boolean) {
    const state = { lost: false, down };
    f.setSupplementalProviderFetch(async (input, init) => {
      if (state.lost && state.down)
        return Response.json({ message: "outage" }, { status: 503, headers: { "retry-after": "3600" } });
      const response = await f.provider(input, init);
      if (!state.lost && init?.method === method && String(input).includes("/check-runs")) {
        state.lost = true;
        throw new Error("Provider accepted the write but the response was lost");
      }
      return response;
    });
    return state;
  }

  /** Makes one owed publication due and lets a new service instance send it. */
  async function retryAfterRestart(f: Awaited<ReturnType<typeof repeatFixture>>,
    owed: typeof chatActions.$inferSelect) {
    await db.update(chatActions).set({ result: { ...owed.result, retryAt: new Date(0).toISOString() } })
      .where(and(eq(chatActions.companyId, f.companyId), eq(chatActions.id, owed.id)));
    await githubChatReviewService(db, f.providerFetch).processPending();
  }

  it("opens a new check run when the same head is assessed again with the same conclusion", async () => {
    const f = await repeatFixture();
    await f.service.execute(f.session, "submit_review", f.assessment, "first-assessment");
    expect(f.reads).toEqual([["Paperclip Review", 1], [null, 1]]);
    const first = structuredClone(f.checks[0]!);

    const result = await f.service.execute(await assessAgain(f), "submit_review", f.assessment, "second-assessment");

    expect(result).toMatchObject({ status: "processed", conclusion: "neutral",
      receipt: { checkUrl: "https://github.com/checks/420" } });
    expect(f.checks).toEqual([
      first,
      expect.objectContaining({ id: 420, name: first.name, external_id: first.external_id,
        status: "completed", conclusion: first.conclusion }),
    ]);
  });

  it.each(["the publication retries", "a restarted server retries"])(
    "finds the second assessment's own check after its reply is lost and %s", async (retry) => {
      const f = await repeatFixture();
      await f.service.execute(f.session, "submit_review", f.assessment, "first-assessment");
      const first = structuredClone(f.checks[0]!);
      const session = await assessAgain(f);
      const restart = retry === "a restarted server retries";
      const reply = loseNextCheckReply(f, "POST", restart);

      await f.service.execute(session, "submit_review", f.assessment, "second-assessment");
      if (restart) {
        const owed = (await publications(f)).at(-1)!;
        expect(owed.status).toBe("failed");
        reply.down = false;
        await retryAfterRestart(f, owed);
      }

      expect(reply.lost).toBe(true);
      expect((await publications(f)).map((action) => action.status)).toEqual(["processed", "processed"]);
      expect(f.checks).toEqual([first, expect.objectContaining({ id: 420, status: "completed" })]);
      expect(f.writes).toEqual(["POST", "POST", "PATCH"]);
    }, 25_000);

  it("sends no further write for an older assessment whose retry comes after a newer one", async () => {
    const f = await repeatFixture();
    const reply = loseNextCheckReply(f, "POST", true);
    await f.service.execute(f.session, "submit_review", f.assessment, "first-assessment");
    const owed = (await publications(f))[0]!;
    expect(owed.status).toBe("failed");
    reply.down = false;

    await f.service.execute(await assessAgain(f), "submit_review",
      { ...f.assessment, score: 4, summary: "Second review" }, "second-assessment");
    const both = structuredClone(f.checks);
    await retryAfterRestart(f, owed);

    expect((await publications(f)).map((action) => action.status)).toEqual(["cancelled", "processed"]);
    expect(f.writes).toEqual(["POST", "POST"]);
    expect(f.checks).toEqual(both);
    expect(both.map((check) => [check.id, check.output?.title])).toEqual([[419, "3/5"], [420, "4/5"]]);
  }, 25_000);

  it("adds no run when the reply to completing a check in progress is lost", async () => {
    const f = await repeatFixture();
    f.checks.push({ id: 419, name: "Paperclip Review", status: "in_progress",
      external_id: `${f.endpoint.id}:418:${f.head}`, app: { id: Number(f.endpoint.botExternalId) },
      html_url: "https://github.com/checks/419" });
    const reply = loseNextCheckReply(f, "PATCH", false);

    await f.service.execute(f.session, "submit_review", f.assessment, "complete-open-check");

    expect(reply.lost).toBe(true);
    expect((await publications(f)).map((action) => action.status)).toEqual(["processed"]);
    expect(f.writes).toEqual(["PATCH", "PATCH"]);
    expect(f.checks).toEqual([expect.objectContaining({ id: 419, status: "completed" })]);
  }, 25_000);

  it.each([["reruns of five checks", 5], ["a hundred different checks", 100]] as const)(
    "completes a renamed check in progress that is past the first page of %s", async (_runs, names) => {
      const f = await repeatFixture();
      await db.update(chatGitHubReviews).set({
        policySnapshot: sql`jsonb_set(${chatGitHubReviews.policySnapshot}, '{checkName}', '"Renamed Review"'::jsonb)`,
      }).where(and(eq(chatGitHubReviews.companyId, f.companyId), eq(chatGitHubReviews.endpointId, f.endpoint.id)));
      f.addCompleted(100, (id) => `CI ${id % names}`);
      f.checks.push({ id: 2000, name: "Original Review", status: "in_progress",
        external_id: `${f.endpoint.id}:418:${f.head}`, app: { id: Number(f.endpoint.botExternalId) },
        html_url: "https://github.com/checks/2000" });

      const result = await f.service.execute(f.session, "submit_review", f.assessment, "complete-renamed-check");

      expect(result).toMatchObject({ receipt: { checkUrl: "https://github.com/checks/2000" } });
      expect(f.writes).toEqual(["PATCH"]);
      expect(f.reads).toEqual([["Renamed Review", 1], [null, 1], [null, 2]]);
      expect(f.checks).toHaveLength(101);
      expect(f.checks.at(-1)).toMatchObject({ id: 2000, status: "completed" });
    }, 25_000);

  it("stops on the full second page when the named check is there", async () => {
    const f = await repeatFixture();
    f.addCompleted(199, () => "Paperclip Review");
    f.checks.push({ id: 2000, name: "Paperclip Review", status: "in_progress",
      external_id: `${f.endpoint.id}:418:${f.head}`, app: { id: Number(f.endpoint.botExternalId) },
      html_url: "https://github.com/checks/2000" });

    const result = await f.service.execute(f.session, "submit_review", f.assessment, "complete-named-check");

    expect(result).toMatchObject({ status: "processed", receipt: { checkUrl: "https://github.com/checks/2000" } });
    expect(f.reads).toEqual([["Paperclip Review", 1], ["Paperclip Review", 2]]);
    expect(f.writes).toEqual(["PATCH"]);
  }, 25_000);

  it.each([["page two fails", 2], ["ten pages are full", undefined]] as const)(
    "does not write a check when the all-names lookup is incomplete: %s", async (_reason, unavailablePage) => {
      const f = await repeatFixture(unavailablePage);
      f.addCompleted(1000, (id) => `CI ${id % 100}`);

      const result = await f.service.execute(f.session, "submit_review", f.assessment, "incomplete-lookup");

      expect(result).toMatchObject({ status: "failed", receipt: { code: "publication_failed",
        retryable: unavailablePage !== undefined } });
      expect(f.reads).toEqual([["Paperclip Review", 1],
        ...Array.from({ length: unavailablePage ?? 10 }, (_, i) => [null, i + 1])]);
      expect(f.writes).toEqual([]);
    }, 25_000);

  it("completes a check in progress by PATCH, beside an earlier completed one", async () => {
    const f = await repeatFixture();
    const earlier: CheckRun = { id: 419, name: "Paperclip Review", status: "completed", conclusion: "neutral",
      external_id: `${f.endpoint.id}:418:${f.head}`, app: { id: Number(f.endpoint.botExternalId) },
      html_url: "https://github.com/checks/419" };
    f.checks.push(earlier, { ...earlier, id: 420, status: "in_progress", html_url: "https://github.com/checks/420" });

    const result = await f.service.execute(f.session, "submit_review", f.assessment, "complete-open-check");

    expect(result).toMatchObject({ receipt: { checkUrl: "https://github.com/checks/420" } });
    expect(f.writes).toEqual(["PATCH"]);
    expect(f.reads).toEqual([["Paperclip Review", 1]]);
    expect(f.checks).toEqual([earlier, expect.objectContaining({ id: 420, status: "completed" })]);
  });
});
