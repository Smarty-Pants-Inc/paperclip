// test-budget:allow-standalone-db: fork-only begin_review result (saved review instructions digest); github-review-publications.integration.test.ts is an upstream file that fork cases may not extend
import { createHash } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, chatEndpointResources, chatEndpoints, issueComments, issues } from "@paperclipai/db";
import { applyChatTaskReviewContainment } from "../../services/chat-channels/inbound/task-trust.js";
import { resolveGitHubReviewInstructions } from "../../services/chat-channels/github/review-instructions.js";
import { resolveCoreTrustPreset } from "../../services/trust-preset-resolver.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

const sha256 = (text: string) => createHash("sha256").update(Buffer.from(text, "utf8")).digest("hex");
const digest = (block: string, text: string) => ({ block, sha256: sha256(text), byteLength: Buffer.byteLength(text, "utf8") });
// Multi-byte text: a block's length is told in UTF-8 bytes, not characters.
const OWN = "Repository rules — vérifier chaque ligne, saved after this request was admitted.\n";
const OTHER_REPOSITORY_ID = "1200";
const OTHER = "Other repository's rules, never told to this review.";
const GUIDANCE = "begin_review also returns savedReviewInstructions";

describeEmbeddedPostgres("chat channels: github review saved instructions", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const { publicationRetryFixture } = createGitHubReviewHarness(h, gh);

  // A review task quarantined as Paperclip quarantines one that a bot's pull request starts. Its own repository's
  // block is then saved (or not), with another repository's block beside it, after the request was admitted:
  // begin_review reads what is saved now.
  async function quarantinedReview(own: string | null) {
    const f = await publicationRetryFixture();
    const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.session.issueId!));
    await applyChatTaskReviewContainment(db, endpoint, issue);
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.session.agentId!));
    const [quarantined] = await db.select().from(issues).where(eq(issues.id, issue.id));
    expect(resolveCoreTrustPreset({ companyId: f.companyId, agent, issue: quarantined }).kind).toBe("low_trust_review");
    const [resource, ...more] = await db.select().from(chatEndpointResources).where(and(
      eq(chatEndpointResources.companyId, f.companyId), eq(chatEndpointResources.endpointId, f.endpoint.id)));
    expect(more).toHaveLength(0);
    const repositoryId = String(resource.metadata?.providerRepositoryId);
    expect(repositoryId).not.toBe(OTHER_REPOSITORY_ID);
    // A second repository of the same App installation, with review instructions of its own.
    await db.insert(chatEndpointResources).values({
      companyId: f.companyId, endpointId: f.endpoint.id, type: "repository", providerResourceId: OTHER_REPOSITORY_ID,
      label: "acme/other-repository", availability: "available", enabled: true,
      metadata: { providerRepositoryId: OTHER_REPOSITORY_ID },
    });
    const before = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, {
      expectedRevision: before.revision,
      configuration: {
        ...before.configuration,
        repositories: {
          ...before.configuration.repositories,
          [OTHER_REPOSITORY_ID]: { ...before.configuration.repositories[OTHER_REPOSITORY_ID], instructions: OTHER },
          [repositoryId]: { ...before.configuration.repositories[repositoryId], instructions: own ?? undefined },
        },
      },
    }, "owner-user");
    const saved = await f.management.configuration(f.endpoint.id, "owner-user");
    expect(saved.revision).toBe(before.revision + 1);
    expect(saved.configuration.repositories[OTHER_REPOSITORY_ID]?.instructions).toBe(OTHER);
    const defaults = saved.configuration.defaults.instructions;
    expect(typeof defaults).toBe("string");
    const blocks = [digest("defaults.instructions", defaults)];
    if (own !== null) blocks.push(digest(`repositories.${repositoryId}.instructions`, own));
    return { ...f, repositoryId, expected: { configurationRevision: saved.revision, blocks } };
  }

  function expectNoTextAndNoOtherBlock(begin: unknown) {
    const told = (begin as { savedReviewInstructions: { blocks: Array<Record<string, unknown>> } }).savedReviewInstructions;
    for (const block of told.blocks) expect(Object.keys(block).sort()).toEqual(["block", "byteLength", "sha256"]);
    const text = JSON.stringify(begin);
    for (const hidden of ["Repository rules", "vérifier", "Other repository", sha256(OTHER), `repositories.${OTHER_REPOSITORY_ID}.`])
      expect(text).not.toContain(hidden);
  }

  it("tells a quarantined review run the saved revision and the digests of its own blocks only, never the text", async () => {
    const f = await quarantinedReview(OWN);
    expect(Buffer.byteLength(OWN, "utf8")).toBeGreaterThan(OWN.length);
    const begin = await f.service.execute(f.session, "begin_review", { reviewedCommit: f.head });
    expect(begin).toMatchObject({ reviewedCommit: f.head });
    expect((begin as { savedReviewInstructions: unknown }).savedReviewInstructions).toEqual(f.expected);
    expectNoTextAndNoOtherBlock(begin);
  });

  it("gives the same digests when the run resumes a published assessment of the head", async () => {
    const f = await quarantinedReview(OWN);
    expect(await f.service.execute(f.session, "submit_review", f.assessment, "published"))
      .toMatchObject({ status: "processed" });
    const begin = await f.service.execute(f.session, "begin_review", { reviewedCommit: f.head });
    expect(begin).toMatchObject({ state: "completed" });
    expect((begin as { savedReviewInstructions: unknown }).savedReviewInstructions).toEqual(f.expected);
    expectNoTextAndNoOtherBlock(begin);
  });

  it("tells only the defaults block to a review of a repository with no instructions of its own", async () => {
    const f = await quarantinedReview(null);
    const begin = await f.service.execute(f.session, "begin_review", { reviewedCommit: f.head });
    const told = (begin as { savedReviewInstructions: { blocks: Array<{ block: string }> } }).savedReviewInstructions;
    expect(told).toEqual(f.expected);
    expect(told.blocks.map(block => block.block)).toEqual(["defaults.instructions"]);
    expectNoTextAndNoOtherBlock(begin);
  });

  it("tells a review run what the digests are, in the request it reads and in its review instructions", async () => {
    const f = await quarantinedReview(OWN);
    const comments = await db.select({ body: issueComments.body }).from(issueComments)
      .where(eq(issueComments.issueId, f.session.issueId!));
    expect(comments.some(comment => comment.body.includes(GUIDANCE))).toBe(true);
    const instructions = await resolveGitHubReviewInstructions({
      db, companyId: f.companyId, agentId: f.session.agentId!, issueId: f.session.issueId!, commentIds: [],
    });
    expect(instructions).toHaveLength(1);
    expect(instructions[0]!.instructions).toContain(GUIDANCE);
    expect(instructions[0]!.instructions).toContain("never its text");
  });
});
