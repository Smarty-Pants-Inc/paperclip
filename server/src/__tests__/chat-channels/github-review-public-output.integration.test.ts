import { createHash } from "node:crypto";
import { chatEndpoints, companies } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { githubReviewCheckService } from "../../services/chat-github-checks.js";
import { githubChatReviewService } from "../../services/chat-github-reviews.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";
import { createChatChannelHarness } from "./harness.js";
import { describeEmbeddedPostgres } from "./providers.js";

const setupGuide = "https://docs.paperclip.ing/connectors/github-review-bot-setup/";
const board = "https://board.example.invalid";

type CheckPayload = {
  name: string;
  head_sha: string;
  status: string;
  details_url?: string;
  external_id: string;
  output: { title: string; summary: string };
};

describeEmbeddedPostgres("chat channels: GitHub review public output", () => {
  const h = createChatChannelHarness();
  const { toolReplyFixture } = createGitHubReviewHarness(h, createGitHubHarness(h));

  it.each([
    ["public new check with summary", false, true, false],
    ["public same-head queued check without summary", false, false, true],
    ["confirmed private check with summary", true, true, false],
  ] as const)("publishes the expected output for a %s", async (_scenario, isPrivate, publishSummary, existing) => {
    vi.stubEnv("PAPERCLIP_PUBLIC_URL", board);
    vi.stubGlobal("fetch", async () => { throw new Error("Unexpected non-fixture fetch"); });
    onTestFinished(() => { vi.unstubAllGlobals(); vi.unstubAllEnvs(); });

    const db = h.db;
    const repository = "paperclipai/paperclip"; // The shared fixture's bound GitHub repository.
    const repositoryId = 97531;
    const pullNumber = 418;
    const f = await toolReplyFixture(`github:${repository}:${pullNumber}`, true);
    const appName = "Fixture Review App";
    await db.update(chatEndpoints).set({ botDisplayName: appName }).where(eq(chatEndpoints.id, f.endpoint.id));
    const config = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, {
      expectedRevision: config.revision,
      configuration: {
        ...config.configuration,
        defaults: { ...config.configuration.defaults, publishSummary },
      },
    }, "owner-user");
    const [company] = await db.select({ prefix: companies.issuePrefix }).from(companies).where(eq(companies.id, f.companyId));
    const companyBoard = `${board}/${encodeURIComponent(company.prefix)}`;
    const privateDetails = `${companyBoard}/issues/${f.conversation.issueId}`;
    const head = "b".repeat(40);
    const legacyId = `${f.endpoint.id}:${pullNumber}:${head}`;
    const opaqueId = createHash("sha256")
      .update(JSON.stringify(["paperclip.github.review-check.v1", String(repositoryId), f.endpoint.id, pullNumber, head]))
      .digest("hex");
    const remote = { id: 419, app: { id: Number(f.endpoint.botExternalId) }, html_url: "https://github.com/checks/419" };
    const checkPath = `/check-runs/${remote.id}`;
    let check = existing ? { ...remote, status: "queued", external_id: legacyId } : null;
    const writes: { method: string; path: string; body: CheckPayload }[] = [];
    f.setSupplementalProviderFetch(async (input, init) => {
      const url = new URL(String(input));
      const repoPath = `/repos/${repository}`;
      if (url.origin !== "https://api.github.com" || !url.pathname.startsWith(`${repoPath}/`)) return;
      const path = url.pathname.slice(repoPath.length);
      if (path === `/pulls/${pullNumber}`) return Response.json({
        number: pullNumber, title: "Fixture PR", state: "open", draft: false,
        head: { sha: head }, base: { sha: "a".repeat(40), ref: "master",
          repo: { id: repositoryId, private: isPrivate, visibility: isPrivate ? "private" : "public" } },
        user: { id: 42, login: "octocat", type: "User" }, labels: [],
      });
      if (path === `/pulls/${pullNumber}/files`) return Response.json([{ filename: "src/math.ts", status: "modified" }]);
      if (path === `/commits/${head}/check-runs`) return Response.json({ check_runs: check ? [check] : [] });
      if ((path === "/check-runs" || path === checkPath) && init?.method) {
        const body: CheckPayload = JSON.parse(String(init.body));
        writes.push({ method: init.method, path, body });
        check = { ...remote, status: body.status, external_id: body.external_id };
        return Response.json(check);
      }
      return undefined; // Let the existing provider fixture handle App, installation, and comment requests.
    });

    const service = githubChatReviewService(db, f.providerFetch);
    await expect(service.execute(f.session, "begin_review", { reviewedCommit: head })).resolves.toMatchObject({ state: "running" });
    await githubReviewCheckService(db, f.providerFetch).processPending();
    expect(writes.map(({ body }) => body.status)).toEqual(["in_progress"]);

    const summaryBody = "Advisory review.\n\n### Findings\n\nKeep this section.";
    const rationaleBody = "Reviewed the arithmetic.";
    const limitation = "Fixture covers one file.";
    const assessment = {
      reviewedCommit: head, score: 3, complete: true,
      summary: `## ${appName} — 2/5\n\n## Paperclip Review — 4/5\n\n${summaryBody}`,
      rationale: `## ${appName} — Incomplete\n\n${rationaleBody}`,
      coverage: { reviewedPaths: ["src/math.ts"], omittedPaths: [], limitations: [limitation] },
      findings: [],
    };
    const priorResponseWrites = f.responseWrites.length;
    const result = await service.execute(f.session, "submit_review", assessment, "public-output");
    expect(result).toMatchObject({ status: "processed", score: 3, conclusion: "neutral" });
    const [review] = await h.readChatGitHubReviewsByEndpointId(f.endpoint.id);
    expect(review).toMatchObject({ checkId: String(remote.id), checkUrl: remote.html_url, assessment });
    expect(Boolean(review.summaryId)).toBe(publishSummary);

    expect(writes.map(({ method, path, body }) => [method, path, body.status])).toEqual([
      [existing ? "PATCH" : "POST", existing ? checkPath : "/check-runs", "in_progress"],
      ["PATCH", checkPath, "completed"],
    ]);
    for (const { body } of writes) {
      expect(body).toMatchObject({ name: "Paperclip Review", head_sha: head });
      expect.soft(body.details_url, `${body.status} Details URL`).toBe(isPrivate ? privateDetails : setupGuide);
      expect.soft(body.external_id, `${body.status} check identity`).toBe(isPrivate ? legacyId : opaqueId);
    }
    const completed = writes[1].body;
    expect(completed).toMatchObject({ conclusion: "neutral", output: { title: "3/5" } });

    const summaryWrites = f.responseWrites.slice(priorResponseWrites);
    expect(summaryWrites).toHaveLength(publishSummary ? 1 : 0);
    const rendered = [
      ["completed check", completed.output.summary],
      ...summaryWrites.map(({ body }) => ["PR summary", body.split("\n\n<!-- paperclip-")[0]]),
    ];
    for (const [surface, text] of rendered) {
      const [core, footer] = text.split("\n\nTask: ");
      const [heading, ...body] = core.split("\n\n");
      expect.soft(heading, `${surface} first heading`).toBe(`## ${isPrivate ? appName : "Paperclip Review"} — 3/5`);
      expect(body.join("\n\n"), `${surface} body and no extra leading headings`).toBe(
        `${summaryBody}\n\n${rationaleBody}\n\nReviewed commit: \`${head}\`\n\nCoverage: 1 files.\n${limitation}`,
      );
      if (isPrivate) {
        expect(footer).toContain(`(${privateDetails})`);
        expect(footer).toContain(`[Run](${companyBoard}/agents/${f.assignedAgentId}/runs/${f.run.id})`);
        expect(footer).toContain(`[Review history](${companyBoard}/apps/chat/${f.endpoint.id}/reviews)`);
      } else {
        expect(footer).toBeUndefined();
      }
    }
  });
});
