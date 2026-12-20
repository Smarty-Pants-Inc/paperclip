import { chatGitHubReviews } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { chatHistoryActionBlocks } from "../helpers/chat-history-proof.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";
import { createChatChannelHarness } from "./harness.js";
import { describeEmbeddedPostgres } from "./providers.js";

describeEmbeddedPostgres("GitHub review checks on an unchanged head", () => {
  const h = createChatChannelHarness();
  const { reviewCheckWorkerFixture } = createGitHubReviewHarness(h, createGitHubHarness(h));

  async function dispatch(pull: "open" | "closed" | "merged" | "closing", existing = false) {
    const f = await reviewCheckWorkerFixture();
    if (!existing && pull !== "open") {
      // The check can run before the agent claims its review.
      await h.db.update(chatGitHubReviews).set({ runId: null }).where(eq(chatGitHubReviews.id, f.review.id));
    }
    let state = pull === "closed" || pull === "merged" ? "closed" : "open";
    const check = {
      id: 418,
      app: { id: Number(f.endpoint.botExternalId) },
      external_id: `${f.endpoint.id}:${f.event.pullNumber}:${f.event.headSha}`,
      html_url: "https://github.com/checks/418",
      status: "in_progress",
    };
    const runs = existing ? [check] : [];
    const writes: string[] = [];
    let reads = 0;
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = String(input);
      if (url.endsWith(`/pulls/${f.event.pullNumber}`)) {
        reads++;
        return Response.json({ state, merged: pull === "merged", head: { sha: f.event.headSha } });
      }
      if (url.includes("/check-runs?")) {
        if (pull === "closing") state = "closed";
        return Response.json({ check_runs: runs });
      }
      if (url.includes("/check-runs") && (init?.method === "POST" || init?.method === "PATCH")) {
        writes.push(init.method);
        const body = JSON.parse(String(init.body));
        if (init.method === "POST") runs.push({ ...check, ...body });
        else Object.assign(check, body);
        return Response.json({ ...check, ...body });
      }
      return undefined;
    });

    await f.enqueue();
    await f.checks.processPending();
    expect(reads).toBe(1);
    const [review] = await h.db.select().from(chatGitHubReviews).where(eq(chatGitHubReviews.id, f.review.id));
    return { writes, statuses: runs.map(run => run.status), action: await f.action(), review };
  }

  it.each(["closed", "merged"] as const)("does not create a check for a %s pull request", async pull => {
    const result = await dispatch(pull);
    expect(result.writes).toHaveLength(0);
    expect(result.statuses).toEqual([]);
    expect(result.action.status).toBe("cancelled");
    expect(await chatHistoryActionBlocks(h.db, result.action.id)).toBe(false);
    expect(result.review.state).not.toBe("superseded");
  });

  it("leaves the check in progress when the pull request closes during lookup", async () => {
    const result = await dispatch("closing", true);
    expect(result.writes).toHaveLength(0);
    expect(result.statuses).toEqual(["in_progress"]);
    expect(result.action.status).toBe("cancelled");
    expect(await chatHistoryActionBlocks(h.db, result.action.id)).toBe(false);
  });

  it.each([false, true])("publishes on an open pull request (existing check: %s)", async existing => {
    const result = await dispatch("open", existing);
    expect(result.writes).toEqual([existing ? "PATCH" : "POST"]);
    expect(result.statuses).toEqual(["completed"]);
    expect(result.action.status).toBe("processed");
  });
});
