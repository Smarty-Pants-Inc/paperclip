// test-budget:allow-standalone-db: fork-only begin_review result (saved review instructions digest); github-review-publications.integration.test.ts is an upstream file that fork cases may not extend
import { createHash } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, chatEndpointResources, chatEndpoints, issues } from "@paperclipai/db";
import { applyChatTaskReviewContainment } from "../../services/chat-channels/inbound/task-trust.js";
import { resolveCoreTrustPreset } from "../../services/trust-preset-resolver.js";
import { type TestDb, describeEmbeddedPostgres } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createGitHubReviewHarness } from "./github-review-harness.js";

const sha256 = (text: string) => createHash("sha256").update(Buffer.from(text, "utf8")).digest("hex");

describeEmbeddedPostgres("chat channels: github review saved instructions", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const { publicationRetryFixture } = createGitHubReviewHarness(h, gh);

  async function quarantinedReview() {
    const f = await publicationRetryFixture();
    const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, f.endpoint.id));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.session.issueId!));
    // As Paperclip quarantines a review task that a bot's pull request starts.
    await applyChatTaskReviewContainment(db, endpoint, issue);
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.session.agentId!));
    const [quarantined] = await db.select().from(issues).where(eq(issues.id, issue.id));
    expect(resolveCoreTrustPreset({ companyId: f.companyId, agent, issue: quarantined }).kind).toBe("low_trust_review");
    const [resource] = await db.select().from(chatEndpointResources).where(and(
      eq(chatEndpointResources.companyId, f.companyId), eq(chatEndpointResources.endpointId, f.endpoint.id)));
    const repositoryId = String(resource.metadata?.providerRepositoryId);
    // Saved after the request was admitted: begin_review reads what is saved now.
    const own = "Repository rules — saved after this request was admitted.\n";
    const before = await f.management.configuration(f.endpoint.id, "owner-user");
    await f.management.saveConfiguration(f.endpoint.id, {
      expectedRevision: before.revision,
      configuration: {
        ...before.configuration,
        repositories: {
          ...before.configuration.repositories,
          [repositoryId]: { ...before.configuration.repositories[repositoryId], instructions: own },
        },
      },
    }, "owner-user");
    const saved = await f.management.configuration(f.endpoint.id, "owner-user");
    expect(saved.revision).toBe(before.revision + 1);
    const defaults = saved.configuration.defaults.instructions;
    const expected = {
      configurationRevision: saved.revision,
      blocks: [
        { block: "defaults.instructions", thisRepository: false, sha256: sha256(defaults), byteLength: Buffer.byteLength(defaults, "utf8") },
        { block: `repositories.${repositoryId}.instructions`, thisRepository: true, sha256: sha256(own), byteLength: Buffer.byteLength(own, "utf8") },
      ],
    };
    return { ...f, own, expected };
  }

  it("tells a quarantined review run the saved revision and instruction digests, never the text", async () => {
    const f = await quarantinedReview();
    const begin = await f.service.execute(f.session, "begin_review", { reviewedCommit: f.head });
    expect(begin).toMatchObject({ reviewedCommit: f.head, savedReviewInstructions: f.expected });
    expect(JSON.stringify(begin)).not.toContain("Repository rules");
  });

  it("gives the same digests when the run resumes a published assessment of the head", async () => {
    const f = await quarantinedReview();
    expect(await f.service.execute(f.session, "submit_review", f.assessment, "published"))
      .toMatchObject({ status: "processed" });
    const begin = await f.service.execute(f.session, "begin_review", { reviewedCommit: f.head });
    expect(begin).toMatchObject({ state: "completed", savedReviewInstructions: f.expected });
    expect(JSON.stringify(begin)).not.toContain("Repository rules");
  });
});
